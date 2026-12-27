use std::{net::Ipv6Addr, time::Duration};

use tempfile::tempdir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::mpsc::unbounded_channel,
    time::timeout,
};

use crate::{ListenerOptions, ListenerSignal, Session, SessionOptions};

/// On macOS accepting each reset peer fails, for a listener on IPv6. Elsewhere it doesn't, and
/// this passes whatever an error does.
#[tokio::test]
async fn a_peer_behind_reset_ones_is_accepted_at_once() {
    let dir = tempdir().unwrap();
    let (signals, mut told) = unbounded_channel();
    let session = Session::new_with_opts(
        dir.path().to_owned(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            listen: Some(ListenerOptions {
                listen_addr: (Ipv6Addr::LOCALHOST, 0).into(),
                signals: Some(signals),
                max_pending_incoming_handshake_checks: 1,
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let addr = session.listen_addr().unwrap();

    // It takes the only place, so the next ones wait in the queue until it goes.
    let first = TcpStream::connect(addr).await.unwrap();
    let from = first.local_addr().unwrap();
    assert_eq!(told.recv().await, Some(ListenerSignal::Accepted(from)));
    for _ in 0..3 {
        let reset = TcpStream::connect(addr).await.unwrap();
        reset.set_zero_linger().unwrap();
    }
    let mut peer = TcpStream::connect(addr).await.unwrap();
    let from = peer.local_addr().unwrap();
    drop(first);

    let served = async {
        while told.recv().await.unwrap() != ListenerSignal::Accepted(from) {}
        // For a torrent the session doesn't have: it lets the peer go.
        let mut hello = b"\x13BitTorrent protocol".to_vec();
        hello.extend([7; 48]);
        peer.write_all(&hello).await.unwrap();
        assert_eq!(peer.read(&mut [0; 100]).await.unwrap(), 0);
    };
    // A pause after each error would take 30 s.
    timeout(Duration::from_secs(15), served).await.unwrap();
    session.stop().await;
}
