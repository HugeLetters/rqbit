use std::{
    fs::{File, OpenOptions},
    io::{ErrorKind, Read, Write},
    os::{fd::AsRawFd, unix::fs::OpenOptionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Context;
use nix::libc;
use tokio::time::timeout;

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ManagedTorrent, Session, SessionOptions,
    SessionPersistenceConfig, create_torrent,
    spawn_utils::BlockingSpawner,
    tests::test_util::{create_new_file_with_random_content, setup_test_logging, wait_until},
};

const PIECE: usize = 16 * 1024;

// A save of what a check found, held in its write: its temp file is a full FIFO.
struct HeldSave {
    tmp: PathBuf,
    fifo: File,
}

impl HeldSave {
    fn new(tmp: PathBuf) -> anyhow::Result<Self> {
        let path = std::ffi::CString::new(tmp.to_str().context("path")?)?;
        // SAFETY: a valid C string; mkfifo has no other preconditions.
        nix::errno::Errno::result(unsafe { libc::mkfifo(path.as_ptr(), 0o600) })?;
        let open = |options: &mut OpenOptions| options.custom_flags(libc::O_NONBLOCK).open(&tmp);
        let fifo = open(OpenOptions::new().read(true))?;
        let mut filling = open(OpenOptions::new().write(true))?;
        for chunk in [4096, 1] {
            while filling.write(&vec![0; chunk]).is_ok() {}
        }
        Ok(Self { tmp, fifo })
    }

    // Whether the save has it open.
    fn begun(&self) -> bool {
        let mut fd = libc::pollfd {
            fd: self.fifo.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one valid pollfd, and no wait.
        let polled = unsafe { libc::poll(&mut fd, 1, 0) };
        polled >= 0 && fd.revents & libc::POLLHUP == 0
    }

    // Lets the save go on: it renames the regular file put in the FIFO's place.
    fn release(mut self) -> anyhow::Result<()> {
        let written = self.tmp.with_extension("written");
        std::fs::write(&written, [0xf0])?;
        std::fs::rename(&written, &self.tmp)?;
        let mut buf = [0; 4096];
        loop {
            match self.fifo.read(&mut buf) {
                Ok(0) => return Ok(()),
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(1))
                }
                Err(e) => return Err(e.into()),
            }
        }
    }
}

// A session whose torrent's check is in the middle of its save.
async fn saving(dir: &Path) -> anyhow::Result<(Arc<Session>, Arc<ManagedTorrent>, HeldSave)> {
    setup_test_logging();
    let files = dir.join("files");
    let state = dir.join("state");
    std::fs::create_dir_all(&files)?;
    std::fs::create_dir_all(&state)?;
    create_new_file_with_random_content(&files.join("a"), 4 * PIECE);
    let torrent = create_torrent(
        &files,
        CreateTorrentOptions {
            piece_length: Some(PIECE as u32),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;
    let held = HeldSave::new(state.join(format!("{:?}.bitv.tmp", torrent.info_hash())))?;
    let session = Session::new_with_opts(
        files.clone(),
        SessionOptions {
            dht: None,
            listen: None,
            disable_local_service_discovery: true,
            fastresume: true,
            persistence: Some(SessionPersistenceConfig::Json {
                folder: Some(state),
            }),
            ..Default::default()
        },
    )
    .await?;
    let handle = session
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent.as_bytes()?),
            Some(AddTorrentOptions {
                overwrite: true,
                paused: true,
                output_folder: Some(files.to_str().context("path")?.to_owned()),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("into_handle()")?;
    wait_until(
        || match held.begun() {
            true => Ok(()),
            false => anyhow::bail!("the check hasn't begun its save"),
        },
        Duration::from_secs(20),
    )
    .await?;
    Ok((session, handle, held))
}

// A deleted torrent's check that is saving what it found is done with that once the delete returns:
// the torrent may be added again then, and is saved at the same path.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_delete_waits_for_the_save_of_the_check_under_way() -> anyhow::Result<()> {
    let dir = tempfile::TempDir::with_prefix("rqbit_check_save")?;
    let (session, handle, held) = saving(dir.path()).await?;
    let (tmp, bitv) = (held.tmp.clone(), held.tmp.with_extension(""));

    let mut deleting = Box::pin(session.delete(handle.id().into(), false));
    let waits = timeout(Duration::from_secs(1), &mut deleting)
        .await
        .is_err();
    // What the torrent added again would have saved.
    if !waits {
        std::fs::write(&bitv, b"the next one's")?;
    }
    tokio::task::spawn_blocking(|| held.release()).await??;
    if waits {
        timeout(Duration::from_secs(20), deleting)
            .await
            .context("the delete never ended")??;
        assert!(!bitv.exists(), "the save landed after the delete");
    }
    session.stop().await;
    assert!(
        waits,
        "the delete returned with the save under way, which then left {:?} saved",
        std::fs::read(&bitv)
    );
    assert!(!bitv.exists() && !tmp.exists());
    Ok(())
}

// Neither a pause nor a session's stop hangs on a save whose disk doesn't answer. The pause waits for
// nothing: the save is its own torrent's. The stop gives up after its 5 s.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_pause_and_a_stop_do_not_hang_on_the_save_of_the_check_under_way()
-> anyhow::Result<()> {
    let dir = tempfile::TempDir::with_prefix("rqbit_check_save_stuck")?;
    let (session, handle, held) = saving(dir.path()).await?;
    let (tell, told) = std::sync::mpsc::channel::<()>();
    // On a thread of its own, as a wait that blocks would hold up tokio's timers too.
    let letting_go = std::thread::spawn(move || {
        let _ = told.recv_timeout(Duration::from_secs(20));
        held.release()
    });

    let began = Instant::now();
    session.pause(&handle).await?;
    let paused = began.elapsed();
    session.stop().await;
    let stopped = began.elapsed();
    drop(tell);
    letting_go.join().unwrap()?;
    assert!(paused < Duration::from_secs(4), "paused after {paused:?}");
    assert!(
        stopped < Duration::from_secs(15),
        "stopped after {stopped:?}"
    );
    Ok(())
}
