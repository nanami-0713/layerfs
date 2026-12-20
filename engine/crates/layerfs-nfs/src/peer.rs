//! Loopback TCP peer socket ownership verification.
//!
//! Rejects accepted loopback connections whose owning local UID is not
//! authorized before spawning a connection thread. On Linux the default check
//! reads `/proc/net/tcp` (or `/proc/net/tcp6`) and `/proc/self/status` without
//! `unsafe` or third-party crates; callers with platform-specific socket
//! inspection (such as macOS `net.inet.tcp.pcblist_n`) supply a [`PeerCheck`].
use std::{fmt, net::SocketAddr, sync::Arc};

/// Decides whether an accepted TCP connection `(peer, local)` is allowed.
#[derive(Clone)]
pub struct PeerCheck(Arc<dyn Fn(SocketAddr, SocketAddr) -> bool + Send + Sync>);

impl PeerCheck {
    pub fn new(check: impl Fn(SocketAddr, SocketAddr) -> bool + Send + Sync + 'static) -> Self {
        Self(Arc::new(check))
    }
    pub(crate) fn allows(&self, peer: SocketAddr, local: SocketAddr) -> bool {
        (self.0)(peer, local)
    }
}

impl fmt::Debug for PeerCheck {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PeerCheck(..)")
    }
}

/// Default peer verification when [`crate::ExportConfig::peer_check`] is `None`.
pub(crate) fn default_allows(peer: SocketAddr, local: SocketAddr, export_uid: u32) -> bool {
    if local.ip().is_loopback() && !peer.ip().is_loopback() {
        return false;
    }
    #[cfg(target_os = "linux")]
    {
        let Some(peer_uid) = linux_tcp_peer_uid(peer, local) else {
            return false;
        };
        if peer_uid == 0 || peer_uid == export_uid {
            return true;
        }
        linux_effective_uid().is_some_and(|daemon_uid| peer_uid == daemon_uid)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = export_uid;
        peer.ip().is_loopback()
    }
}

#[cfg(target_os = "linux")]
fn linux_effective_uid() -> Option<u32> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("Uid:") {
            // Format: real, effective, saved, filesystem.
            return rest.split_whitespace().nth(1)?.parse::<u32>().ok();
        }
    }
    None
}

#[cfg(target_os = "linux")]
fn linux_tcp_peer_uid(peer: SocketAddr, local: SocketAddr) -> Option<u32> {
    use std::net::{Ipv4Addr, Ipv6Addr};
    let format_v4 =
        |ip: Ipv4Addr, port: u16| format!("{:08X}:{:04X}", u32::from_ne_bytes(ip.octets()), port);
    let format_v6 = |ip: Ipv6Addr, port: u16| {
        let o = ip.octets();
        let w0 = u32::from_ne_bytes([o[0], o[1], o[2], o[3]]);
        let w1 = u32::from_ne_bytes([o[4], o[5], o[6], o[7]]);
        let w2 = u32::from_ne_bytes([o[8], o[9], o[10], o[11]]);
        let w3 = u32::from_ne_bytes([o[12], o[13], o[14], o[15]]);
        format!("{w0:08X}{w1:08X}{w2:08X}{w3:08X}:{port:04X}")
    };
    let (path, want_local, want_remote) = match (peer, local) {
        (SocketAddr::V4(peer), SocketAddr::V4(local)) => (
            "/proc/net/tcp",
            format_v4(*peer.ip(), peer.port()),
            format_v4(*local.ip(), local.port()),
        ),
        (SocketAddr::V6(peer), SocketAddr::V6(local)) => (
            "/proc/net/tcp6",
            format_v6(*peer.ip(), peer.port()),
            format_v6(*local.ip(), local.port()),
        ),
        _ => return None,
    };
    let table = std::fs::read_to_string(path).ok()?;
    for line in table.lines().skip(1) {
        let mut columns = line.split_whitespace();
        let Some(_slot) = columns.next() else {
            continue;
        };
        let (Some(local_addr), Some(remote_addr), Some(state)) =
            (columns.next(), columns.next(), columns.next())
        else {
            continue;
        };
        if state == "0A" || state == "06" {
            continue;
        }
        if local_addr != want_local || remote_addr != want_remote {
            continue;
        }
        if let Some(uid) = columns.nth(3).and_then(|field| field.parse::<u32>().ok()) {
            return Some(uid);
        }
    }
    None
}
