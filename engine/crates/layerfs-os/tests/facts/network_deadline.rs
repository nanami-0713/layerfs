//! Real system resolver behavior and expired budget without DNS threads.
use layerfs_os::network::{resolve_all_within, resolve_within, tcp_peer_uid};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::time::{Duration, Instant};
#[test]
fn numeric_addresses_and_expired_budget() {
    let until = Instant::now() + Duration::from_secs(1);
    assert_eq!(
        resolve_within("127.0.0.1", 443, until).unwrap().to_string(),
        "127.0.0.1:443"
    );
    assert_eq!(resolve_all_within("::1", 5432, until).unwrap().len(), 1);
    assert_eq!(
        resolve_within("localhost", 5432, Instant::now())
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::TimedOut
    );
}
#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn localhost_uses_bounded_system_helper_and_preserves_port() {
    let addresses =
        resolve_all_within("localhost", 5432, Instant::now() + Duration::from_secs(5)).unwrap();
    assert!(!addresses.is_empty());
    assert!(addresses
        .iter()
        .all(|address| address.ip().is_loopback() && address.port() == 5432));
}
#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn loopback_tcp_peer_uid_matches_current_user() {
    let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).unwrap();
    let local = listener.local_addr().unwrap();
    let client = TcpStream::connect(local).unwrap();
    let (server, peer) = listener.accept().unwrap();
    let uid = tcp_peer_uid(peer, server.local_addr().unwrap())
        .unwrap()
        .expect("loopback peer uid");
    let expected: u32 = String::from_utf8(
        std::process::Command::new("id")
            .arg("-u")
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .parse()
    .unwrap();
    assert_eq!(uid, expected);
    drop(client);
    drop(server);
}
