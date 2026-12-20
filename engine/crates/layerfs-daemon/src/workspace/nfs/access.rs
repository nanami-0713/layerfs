//! Per-export mount path tokens and loopback peer verification for NFS exports.
use super::export::ExportServingConfig;
use layerfs_nfs::{ExportConfig, PeerCheck};
use nix::unistd::Uid;
use std::{
    fs::File,
    io::{self, Read},
    net::SocketAddr,
    path::PathBuf,
};

/// Generates a random per-export mount path token (`/layerfs-<32 hex chars>`)
/// from `/dev/urandom` so other local users cannot guess the mount path.
pub(super) fn export_path_token() -> io::Result<String> {
    let mut bytes = [0u8; 16];
    File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    let mut path = String::with_capacity("/layerfs-".len() + 32);
    path.push_str("/layerfs-");
    for byte in bytes {
        use std::fmt::Write;
        let _ = write!(&mut path, "{byte:02x}");
    }
    Ok(path)
}

/// Builds a [`PeerCheck`] allowing only loopback connections owned by root
/// (UID 0, for kernel NFS clients), the daemon's own effective UID, or
/// `command_uid`.
pub(super) fn peer_check(command_uid: u32) -> PeerCheck {
    let daemon_uid = Uid::effective().as_raw();
    PeerCheck::new(move |peer: SocketAddr, local: SocketAddr| {
        if local.ip().is_loopback() && !peer.ip().is_loopback() {
            return false;
        }
        match layerfs_os::network::tcp_peer_uid(peer, local) {
            Ok(Some(uid)) => uid == 0 || uid == daemon_uid || uid == command_uid,
            Ok(None) | Err(_) => false,
        }
    })
}

/// Builds the per-export [`ExportConfig`] with a fresh mount path token and
/// loopback peer verifier, returning `(export_path, config)`.
pub(super) fn export_config(
    config: &ExportServingConfig,
    companion_spill_dir: PathBuf,
) -> io::Result<(String, ExportConfig)> {
    let path = export_path_token()?;
    let export = ExportConfig {
        path: path.clone(),
        refuse_apple_double: config.refuse_apple_double,
        lookups_held: config.lookups_held,
        companion_spill_dir: Some(companion_spill_dir),
        peer_check: Some(peer_check(config.command_uid)),
        ..ExportConfig::writable(config.command_uid, config.command_gid)
    };
    Ok((path, export))
}
