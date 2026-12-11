use std::{net::Ipv4Addr, time::Duration};

use tempfile::tempdir;
use tokio::{net::TcpStream, sync::mpsc::unbounded_channel, time::timeout};

use crate::{ListenerOptions, ListenerSignal, Session, SessionOptions};

#[tokio::test]
async fn an_incoming_connection_is_told_with_where_it_came_from() {
    let dir = tempdir().unwrap();
    let (signals, mut told) = unbounded_channel();
    let session = Session::new_with_opts(
        dir.path().to_owned(),
        SessionOptions {
            listen: Some(ListenerOptions {
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                signals: Some(signals),
                ..Default::default()
            }),
            disable_local_service_discovery: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let peer = TcpStream::connect(session.listen_addr().unwrap())
        .await
        .unwrap();
    let signal = timeout(Duration::from_secs(10), told.recv()).await.unwrap();
    let from = peer.local_addr().unwrap();
    assert_eq!(signal, Some(ListenerSignal::Accepted(from)));

    session.stop().await;
    let over = timeout(Duration::from_secs(10), told.recv()).await.unwrap();
    assert_eq!(over, None, "nothing after the session stops");
}
