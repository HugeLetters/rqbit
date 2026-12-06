use std::{
    net::Ipv4Addr,
    sync::atomic::Ordering,
    time::{Duration, Instant},
};

use anyhow::{Context, bail};
use tokio::time::timeout;
use tracing::error_span;

use crate::{
    AddTorrentOptions, ConnectionOptions, CreateTorrentOptions, ListenerMode, ListenerOptions,
    ManagedTorrentState, Session, SessionOptions, create_torrent,
    spawn_utils::BlockingSpawner,
    tests::test_util::{create_new_file_with_random_content, setup_test_logging, wait_until},
    torrent_state::{ManagedTorrentHandle, TorrentStateLive},
};

// A live torrent's speed sampler stops once both speed windows are still, and starts again
// when a counter moves: a seed with no peer stops sampling, and its upload to a peer that
// connects later shows as speed.
#[tokio::test(flavor = "multi_thread")]
async fn test_speed_sampler_stops_while_still_and_wakes_on_upload() -> anyhow::Result<()> {
    timeout(Duration::from_secs(60), speed_sampler_stops_and_wakes())
        .await
        .context("test timed out")?
}

fn live(handle: &ManagedTorrentHandle) -> anyhow::Result<std::sync::Arc<TorrentStateLive>> {
    handle.with_state(|s| match s {
        ManagedTorrentState::Live(l) => Ok(l.clone()),
        ManagedTorrentState::Error(e) => bail!("error: {e:#}"),
        _ => bail!("not live yet"),
    })
}

async fn speed_sampler_stops_and_wakes() -> anyhow::Result<()> {
    setup_test_logging();

    let seed_dir = tempfile::TempDir::with_prefix("rqbit_speed_sampler_seed")?;
    create_new_file_with_random_content(&seed_dir.path().join("data.bin"), 256 * 1024);
    let torrent = create_torrent(
        &seed_dir.path().join("data.bin"),
        CreateTorrentOptions {
            piece_length: Some(16 * 1024),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;
    let torrent_bytes = torrent.as_bytes()?;

    let seeder = Session::new_with_opts(
        seed_dir.path().to_owned(),
        SessionOptions {
            dht: None,
            persistence: None,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            disable_local_service_discovery: true,
            root_span: Some(error_span!(parent: None, "seeder")),
            ..Default::default()
        },
    )
    .await?;
    let seeder_handle = seeder
        .add_torrent(
            crate::AddTorrent::TorrentFileBytes(torrent_bytes.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                output_folder: Some(seed_dir.path().to_str().unwrap().to_owned()),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("into_handle()")?;

    // 1. No peer: once the windows are still, no more samples are taken.
    wait_until(
        || {
            let l = live(&seeder_handle)?;
            match l.down_speed_estimator().is_still() && l.up_speed_estimator().is_still() {
                true => Ok(()),
                false => bail!("still sampling"),
            }
        },
        Duration::from_secs(20),
    )
    .await?;
    let l = live(&seeder_handle)?;
    let samples = l.speed_samples.load(Ordering::Relaxed);
    // Ten periods of the sampler's: it would have sampled ten more times.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        l.speed_samples.load(Ordering::Relaxed),
        samples,
        "sampled while still"
    );
    assert_eq!(seeder_handle.stats().live.unwrap().upload_speed.mbps, 0.);
    drop(l);

    // 2. A peer downloads the torrent: the upload wakes the sampler, and shows as speed.
    let seeder_addr = seeder.listen_addr().context("listen_addr")?;
    let dl_dir = tempfile::TempDir::with_prefix("rqbit_speed_sampler_dl")?;
    let client = Session::new_with_opts(
        dl_dir.path().to_owned(),
        SessionOptions {
            dht: None,
            persistence: None,
            listen: None,
            connect: Some(ConnectionOptions::default()),
            disable_local_service_discovery: true,
            root_span: Some(error_span!(parent: None, "client")),
            ..Default::default()
        },
    )
    .await?;
    let client_handle = client
        .add_torrent(
            crate::AddTorrent::TorrentFileBytes(torrent_bytes),
            Some(AddTorrentOptions {
                initial_peers: Some(vec![seeder_addr]),
                output_folder: Some(dl_dir.path().to_str().unwrap().to_owned()),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("into_handle()")?;
    let started = Instant::now();
    let mut seen_upload = false;
    while started.elapsed() < Duration::from_secs(20) {
        let l = live(&seeder_handle)?;
        if l.up_speed_estimator().bps() > 0 {
            seen_upload = true;
            break;
        }
        drop(l);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(seen_upload, "the upload never showed as speed");
    assert!(
        live(&seeder_handle)?.speed_samples.load(Ordering::Relaxed) > samples,
        "didn't sample again"
    );
    timeout(
        Duration::from_secs(20),
        client_handle.wait_until_completed(),
    )
    .await
    .context("download timed out")??;

    drop(client_handle);
    drop(seeder_handle);
    client.stop().await;
    seeder.stop().await;
    Ok(())
}
