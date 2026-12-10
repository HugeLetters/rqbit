use std::time::Duration;

use anyhow::{Context, bail};
use tokio::time::timeout;

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ManagedTorrentState, Session,
    SessionOptions, create_torrent,
    spawn_utils::BlockingSpawner,
    tests::test_util::{create_new_file_with_random_content, setup_test_logging, wait_until},
    torrent_state::ManagedTorrentHandle,
};

fn live_order(handle: &ManagedTorrentHandle) -> anyhow::Result<Vec<usize>> {
    handle.with_state(|s| match s {
        ManagedTorrentState::Live(l) => Ok(l.file_priorities()),
        ManagedTorrentState::Error(e) => bail!("error: {e:#}"),
        _ => bail!("not live yet"),
    })
}

// The order files download in can be set in any state, is kept over pause and resume, and leaves
// the files that are selected as they are.
#[tokio::test(flavor = "multi_thread")]
async fn test_file_order_is_kept() -> anyhow::Result<()> {
    timeout(Duration::from_secs(60), file_order_is_kept())
        .await
        .context("test timed out")?
}

async fn file_order_is_kept() -> anyhow::Result<()> {
    setup_test_logging();

    let dir = tempfile::TempDir::with_prefix("rqbit_file_order")?;
    for name in ["a", "b", "c"] {
        create_new_file_with_random_content(&dir.path().join(name), 64 * 1024);
    }
    let torrent = create_torrent(
        dir.path(),
        CreateTorrentOptions {
            piece_length: Some(16 * 1024),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;

    let out = tempfile::TempDir::with_prefix("rqbit_file_order_out")?;
    let session = Session::new_with_opts(
        out.path().to_owned(),
        SessionOptions {
            dht: None,
            persistence: None,
            listen: None,
            disable_local_service_discovery: true,
            ..Default::default()
        },
    )
    .await?;
    let handle = session
        .add_torrent(
            AddTorrent::TorrentFileBytes(torrent.as_bytes()?),
            Some(AddTorrentOptions {
                paused: true,
                only_files: Some(vec![0, 2]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("into_handle()")?;
    // Which file create_torrent put where; by name they're a, b, c.
    let names = handle.with_metadata(|m| {
        m.file_infos
            .iter()
            .map(|f| f.relative_filename.to_string_lossy().into_owned())
            .collect::<Vec<_>>()
    })?;
    let at = |order: &[&str]| -> Vec<usize> {
        order
            .iter()
            .map(|name| names.iter().position(|n| n == name).unwrap())
            .collect()
    };
    let wait_live = async |order: &[&str]| {
        wait_until(
            || match live_order(&handle)? == at(order) {
                true => Ok(()),
                false => bail!("another order"),
            },
            Duration::from_secs(20),
        )
        .await
    };
    assert_eq!(handle.file_order(), None);

    // As soon as it's added: maybe still checking.
    handle.set_file_order(at(&["c"]))?;
    handle.wait_until_initialized().await?;
    session.unpause(&handle).await?;
    wait_live(&["c", "a", "b"]).await?;

    // Live.
    handle.set_file_order(at(&["b", "c"]))?;
    wait_live(&["b", "c", "a"]).await?;
    session.pause(&handle).await?;
    session.unpause(&handle).await?;
    wait_live(&["b", "c", "a"]).await?;

    // Paused.
    session.pause(&handle).await?;
    handle.set_file_order(Vec::new())?;
    session.unpause(&handle).await?;
    wait_live(&["a", "b", "c"]).await?;

    // One that's wrong changes nothing.
    handle.set_file_order(at(&["c"]))?;
    assert!(handle.set_file_order(vec![3]).is_err());
    assert!(handle.set_file_order(vec![0, 0]).is_err());
    wait_live(&["c", "a", "b"]).await?;
    assert_eq!(handle.file_order(), Some(at(&["c"])));
    assert_eq!(handle.only_files(), Some(vec![0, 2]));

    drop(handle);
    session.stop().await;
    Ok(())
}
