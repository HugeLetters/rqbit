use std::{net::Ipv4Addr, time::Duration};

use anyhow::Context;
use tokio::time::timeout;

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerOptions, Session, SessionOptions,
    SessionPersistenceConfig, create_torrent,
    spawn_utils::BlockingSpawner,
    tests::test_util::{create_new_file_with_random_content, setup_test_logging, wait_until},
};

const PIECE: usize = 16 * 1024;

// A pause, or a session's stop, saves the pieces verified since the last save (every 16 MiB, or
// when the torrent finishes) before it returns: a restart doesn't download them again.
#[tokio::test(flavor = "multi_thread")]
async fn test_pause_and_stop_save_the_pieces_verified() -> anyhow::Result<()> {
    timeout(Duration::from_secs(60), async {
        pieces_saved_by(Ends::Pause).await?;
        pieces_saved_by(Ends::Stop).await?;
        pieces_saved_by(Ends::StuckPauseThenStop).await
    })
    .await
    .context("test timed out")?
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Ends {
    Pause,
    Stop,
    // A pause while the disk the pieces are saved on doesn't answer (every permit of the session's
    // blocking pool held) returns at once; the stop after it, once the disk answers, saves them.
    StuckPauseThenStop,
}

async fn pieces_saved_by(ends: Ends) -> anyhow::Result<()> {
    setup_test_logging();

    // Files a and b of 4 pieces each; the seeder has only a's, so the leecher never finishes.
    let seeded = tempfile::TempDir::with_prefix("rqbit_bitv_on_pause_seed")?;
    for name in ["a", "b"] {
        create_new_file_with_random_content(&seeded.path().join(name), 4 * PIECE);
    }
    let torrent = create_torrent(
        seeded.path(),
        CreateTorrentOptions {
            piece_length: Some(PIECE as u32),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;
    std::fs::remove_file(seeded.path().join("b"))?;
    create_new_file_with_random_content(&seeded.path().join("b"), 4 * PIECE);

    let offline = |listen: bool, persistence| SessionOptions {
        dht: None,
        persistence,
        fastresume: true,
        listen: listen.then(|| ListenerOptions {
            listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
            ..Default::default()
        }),
        disable_local_service_discovery: true,
        ..Default::default()
    };
    let seeder = Session::new_with_opts(seeded.path().to_owned(), offline(true, None)).await?;
    seeder
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent.as_bytes()?),
            Some(AddTorrentOptions {
                overwrite: true,
                output_folder: Some(seeded.path().to_str().context("path")?.to_owned()),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("into_handle()")?
        .wait_until_initialized()
        .await?;

    let out = tempfile::TempDir::with_prefix("rqbit_bitv_on_pause_out")?;
    let state = out.path().join("state");
    let leecher = Session::new_with_opts(
        out.path().join("download"),
        offline(
            false,
            Some(SessionPersistenceConfig::Json {
                folder: Some(state.clone()),
            }),
        ),
    )
    .await?;
    let handle = leecher
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent.as_bytes()?),
            Some(AddTorrentOptions {
                initial_peers: Some(vec![seeder.listen_addr().context("listen_addr")?]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("into_handle()")?;
    wait_until(
        || match handle.stats().progress_bytes {
            p if p == 4 * PIECE as u64 => Ok(()),
            p => anyhow::bail!("{p} bytes so far"),
        },
        Duration::from_secs(20),
    )
    .await?;

    match ends {
        Ends::Pause => leecher.pause(&handle).await?,
        Ends::Stop => leecher.stop().await,
        Ends::StuckPauseThenStop => {
            let semaphore = leecher.spawner().semaphore();
            let held = semaphore
                .clone()
                .acquire_many_owned(semaphore.available_permits() as u32)
                .await?;
            timeout(Duration::from_secs(1), leecher.pause(&handle))
                .await
                .context("the pause waits for a disk that doesn't answer")??;
            drop(held);
            leecher.stop().await;
        }
    }
    let saved = std::fs::read(state.join(format!("{:?}.bitv", torrent.info_hash())))?;
    let pieces: u32 = saved.iter().map(|b| b.count_ones()).sum();
    assert_eq!(pieces, 4, "the pieces of a are saved ({ends:?})");

    leecher.stop().await;
    seeder.stop().await;
    Ok(())
}
