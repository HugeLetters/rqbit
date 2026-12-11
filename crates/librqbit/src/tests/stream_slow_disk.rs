use std::{
    path::Path,
    sync::{Arc, mpsc},
    time::Duration,
};

use anyhow::Context;
use parking_lot::RwLock;
use tokio::{io::AsyncReadExt, time::timeout};

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ManagedTorrentShared, Session,
    SessionOptions, TorrentMetadata, create_torrent,
    spawn_utils::BlockingSpawner,
    storage::{
        BoxStorageFactory, StorageFactory, StorageFactoryExt, TorrentStorage,
        filesystem::{FilesystemStorage, FilesystemStorageFactory},
    },
    tests::test_util::{create_new_file_with_random_content, setup_test_logging},
};

// Files on a disk that answers no read while `disk` is locked for writing.
#[derive(Clone)]
struct Slow {
    disk: Arc<RwLock<()>>,
}

struct SlowStorage<S> {
    slow: Slow,
    files: S,
}

impl StorageFactory for Slow {
    type Storage = SlowStorage<FilesystemStorage>;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        Ok(SlowStorage {
            slow: self.clone(),
            files: FilesystemStorageFactory::default().create(shared, metadata)?,
        })
    }

    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}

impl<S: TorrentStorage> TorrentStorage for SlowStorage<S> {
    fn init(
        &mut self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        self.files.init(shared, metadata)
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        let _answers = self.slow.disk.read();
        self.files.pread_exact(file_id, offset, buf)
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        self.files.pwrite_all(file_id, offset, buf)
    }

    fn remove_file(&self, file_id: usize, filename: &Path) -> anyhow::Result<()> {
        self.files.remove_file(file_id, filename)
    }

    fn remove_directory_if_empty(&self, path: &Path) -> anyhow::Result<()> {
        self.files.remove_directory_if_empty(path)
    }

    fn ensure_file_length(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        self.files.ensure_file_length(file_id, length)
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(SlowStorage {
            slow: self.slow.clone(),
            files: self.files.take()?,
        }))
    }
}

// A stream in the middle of a read from a disk that doesn't answer doesn't hold up a pause, which
// moves the files to another storage: the read goes on there.
#[tokio::test(flavor = "multi_thread")]
async fn test_stream_on_a_slow_disk_does_not_hold_up_a_pause() -> anyhow::Result<()> {
    timeout(Duration::from_secs(60), slow_disk())
        .await
        .context("test timed out")?
}

async fn slow_disk() -> anyhow::Result<()> {
    setup_test_logging();

    let dir = tempfile::TempDir::with_prefix("rqbit_slow_disk")?;
    create_new_file_with_random_content(&dir.path().join("a"), 64 * 1024);
    let content = std::fs::read(dir.path().join("a"))?;
    let torrent = create_torrent(
        dir.path(),
        CreateTorrentOptions::default(),
        &BlockingSpawner::new(1),
    )
    .await?;
    let session = Session::new_with_opts(
        dir.path().to_owned(),
        SessionOptions {
            dht: None,
            persistence: None,
            listen: None,
            disable_local_service_discovery: true,
            ..Default::default()
        },
    )
    .await?;
    let slow = Slow {
        disk: Default::default(),
    };
    let handle = session
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent.as_bytes()?),
            Some(AddTorrentOptions {
                overwrite: true,
                output_folder: Some(dir.path().to_str().unwrap().to_owned()),
                storage_factory: Some(slow.clone().boxed()),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("into_handle()")?;
    handle.wait_until_completed().await?;
    assert!(handle.live().is_some());

    let mut stream = handle.clone().stream(0).await?;
    let hangs = slow.disk.write();
    let read = std::thread::spawn({
        let runtime = tokio::runtime::Handle::current();
        move || {
            runtime.block_on(async move {
                let mut read = Vec::new();
                stream.read_to_end(&mut read).await.map(|_| read)
            })
        }
    });
    // The read is under way: it holds the disk's lock to be.
    std::thread::sleep(Duration::from_millis(200));
    assert!(!read.is_finished());

    let (tx, rx) = mpsc::channel();
    let pausing = std::thread::spawn({
        let handle = handle.clone();
        move || tx.send(handle.pause()).unwrap()
    });
    let paused = rx.recv_timeout(Duration::from_secs(5));
    assert!(!read.is_finished());
    drop(hangs);
    pausing.join().unwrap();
    paused.context("the pause waits for the disk")??;
    assert_eq!(read.join().unwrap()?, content);

    drop(handle);
    session.stop().await;
    Ok(())
}
