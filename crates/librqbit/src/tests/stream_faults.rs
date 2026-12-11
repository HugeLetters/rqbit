use std::{
    net::{Ipv4Addr, SocketAddr},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, bail};
use librqbit_core::lengths::ValidPieceIndex;
use parking_lot::{Condvar, Mutex};
use tokio::{io::AsyncReadExt, time::timeout};

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerOptions, ManagedTorrentShared,
    Session, SessionOptions, TorrentMetadata, create_torrent,
    spawn_utils::BlockingSpawner,
    storage::{
        BoxStorageFactory, StorageFactory, StorageFactoryExt, TorrentStorage,
        filesystem::{FilesystemStorage, FilesystemStorageFactory},
    },
    tests::test_util::{create_new_file_with_random_content, setup_test_logging, wait_until},
    torrent_state::ManagedTorrentHandle,
};

// What a test does to a torrent's files.
#[derive(Default)]
struct Faults {
    // The next read fails.
    read: AtomicBool,
    // A piece is had, and whoever got it is held before anything else comes of it.
    had: Mutex<Had>,
    changed: Condvar,
}

#[derive(Default)]
struct Had {
    hold: bool,
    holding: bool,
}

impl Faults {
    fn hold(&self, hold: bool) {
        self.had.lock().hold = hold;
        self.changed.notify_all();
    }

    fn piece_had(&self) {
        let mut had = self.had.lock();
        while had.hold {
            had.holding = true;
            self.changed.wait(&mut had);
        }
        had.holding = false;
    }
}

#[derive(Clone)]
struct Faulty(Arc<Faults>);

struct FaultyStorage<S> {
    faults: Arc<Faults>,
    files: S,
}

impl StorageFactory for Faulty {
    type Storage = FaultyStorage<FilesystemStorage>;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        Ok(FaultyStorage {
            faults: self.0.clone(),
            files: FilesystemStorageFactory::default().create(shared, metadata)?,
        })
    }

    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}

impl<S: TorrentStorage> TorrentStorage for FaultyStorage<S> {
    fn init(
        &mut self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        self.files.init(shared, metadata)
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        if self.faults.read.swap(false, Ordering::SeqCst) {
            bail!("a test's fault");
        }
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
        Ok(Box::new(FaultyStorage {
            faults: self.faults.clone(),
            files: self.files.take()?,
        }))
    }

    fn on_piece_completed(&self, _piece: ValidPieceIndex) -> anyhow::Result<()> {
        self.faults.piece_had();
        Ok(())
    }
}

async fn session(dir: &Path, listen: bool) -> anyhow::Result<Arc<Session>> {
    Session::new_with_opts(
        dir.to_owned(),
        SessionOptions {
            dht: None,
            persistence: None,
            listen: listen.then(|| ListenerOptions {
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            disable_local_service_discovery: true,
            ..Default::default()
        },
    )
    .await
}

struct Swarm {
    dir: tempfile::TempDir,
    content: Vec<u8>,
    torrent: bytes::Bytes,
    // Kept while they seed.
    _seeders: Vec<Arc<Session>>,
    peers: Vec<SocketAddr>,
}

// Seeders of one file of a few pieces.
async fn swarm(seeders: usize) -> anyhow::Result<Swarm> {
    let dir = tempfile::TempDir::with_prefix("rqbit_stream_faults")?;
    let seed = dir.path().join("seed");
    std::fs::create_dir(&seed)?;
    create_new_file_with_random_content(&seed.join("a"), 64 * 1024);
    let options = CreateTorrentOptions {
        piece_length: Some(16 * 1024),
        ..Default::default()
    };
    let torrent = create_torrent(&seed, options, &BlockingSpawner::new(1))
        .await?
        .as_bytes()?;
    let (mut sessions, mut peers) = (Vec::new(), Vec::new());
    for _ in 0..seeders {
        let seeder = session(&seed, true).await?;
        seeder
            .add_torrent(
                AddTorrent::TorrentFileBytes(torrent.clone()),
                Some(AddTorrentOptions {
                    overwrite: true,
                    output_folder: Some(seed.to_str().unwrap().to_owned()),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("into_handle()")?
            .wait_until_completed()
            .await?;
        peers.push(seeder.listen_addr().context("listen_addr")?);
        sessions.push(seeder);
    }
    Ok(Swarm {
        content: std::fs::read(seed.join("a"))?,
        dir,
        torrent,
        _seeders: sessions,
        peers,
    })
}

impl Swarm {
    // A torrent with none of it, stopped, whose files have `faults`.
    async fn leecher(
        &self,
        faults: &Arc<Faults>,
    ) -> anyhow::Result<(Arc<Session>, ManagedTorrentHandle)> {
        let to = self.dir.path().join("leech");
        let session = session(&to, false).await?;
        let handle = session
            .add_torrent(
                AddTorrent::TorrentFileBytes(self.torrent.clone()),
                Some(AddTorrentOptions {
                    paused: true,
                    storage_factory: Some(Faulty(faults.clone()).boxed()),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("into_handle()")?;
        handle.wait_until_initialized().await?;
        Ok((session, handle))
    }

    async fn start(
        &self,
        session: &Arc<Session>,
        handle: &ManagedTorrentHandle,
    ) -> anyhow::Result<()> {
        session.unpause(handle).await?;
        let live = handle.live().context("live")?;
        for peer in &self.peers {
            live.add_peer_if_not_seen(*peer)?;
        }
        Ok(())
    }
}

// A piece whose hash couldn't be checked, its file not read, is got again: here from another peer,
// as the one that sent it was let go of.
#[tokio::test(flavor = "multi_thread")]
async fn test_piece_that_could_not_be_read_is_downloaded_again() -> anyhow::Result<()> {
    setup_test_logging();
    timeout(Duration::from_secs(60), async {
        let swarm = swarm(2).await?;
        let faults = Arc::new(Faults::default());
        let (session, handle) = swarm.leecher(&faults).await?;
        faults.read.store(true, Ordering::SeqCst);
        swarm.start(&session, &handle).await?;
        handle.wait_until_completed().await?;
        assert!(!faults.read.load(Ordering::SeqCst), "a read failed");
        session.stop().await;
        Ok(())
    })
    .await
    .context("test timed out")?
}

// A stream that waits for a piece goes on once it's had, though the torrent was paused just then.
#[tokio::test(flavor = "multi_thread")]
async fn test_pause_as_a_piece_is_had_wakes_its_stream() -> anyhow::Result<()> {
    setup_test_logging();
    timeout(Duration::from_secs(60), async {
        let swarm = swarm(1).await?;
        let faults = Arc::new(Faults::default());
        let (session, handle) = swarm.leecher(&faults).await?;
        let mut stream = handle.clone().stream(0).await?;
        let mut first = vec![0; 16 * 1024];
        // It waits for the piece.
        assert!(futures::poll!(std::pin::pin!(stream.read(&mut first))).is_pending());

        let mut read = tokio::spawn(async move {
            stream.read_exact(&mut first).await?;
            Ok::<_, anyhow::Error>(first)
        });
        faults.hold(true);
        swarm.start(&session, &handle).await?;
        wait_until(
            || match faults.had.lock().holding {
                true => Ok(()),
                false => bail!("no piece had"),
            },
            Duration::from_secs(30),
        )
        .await?;
        handle.pause()?;
        faults.hold(false);
        let read = timeout(Duration::from_secs(20), &mut read)
            .await
            .context("not woken")???;
        assert!(read == swarm.content[..read.len()]);
        session.stop().await;
        Ok(())
    })
    .await
    .context("test timed out")?
}
