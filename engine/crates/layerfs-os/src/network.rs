//! Bounded system-name resolution without a detached resolver thread.
use std::io::{self, Read};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// Returns the owning local UID of the client TCP socket connected from `peer`
/// to `local`, or `Ok(None)` when no matching active socket is present.
///
/// On Linux this reads `/proc/net/tcp` (or `/proc/net/tcp6` for IPv6); on macOS
/// it queries `net.inet.tcp.pcblist_n` via `sysctlbyname`.
pub fn tcp_peer_uid(peer: SocketAddr, local: SocketAddr) -> io::Result<Option<u32>> {
    #[cfg(target_os = "linux")]
    {
        linux_tcp_peer_uid(peer, local)
    }
    #[cfg(target_os = "macos")]
    {
        crate::process::darwin::tcp_peer_uid(peer, local)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (peer, local);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "TCP peer UID lookup is unavailable on this platform",
        ))
    }
}

#[cfg(target_os = "linux")]
fn linux_tcp_peer_uid(peer: SocketAddr, local: SocketAddr) -> io::Result<Option<u32>> {
    let (path, want_local, want_remote) = match (peer, local) {
        (SocketAddr::V4(peer), SocketAddr::V4(local)) => (
            "/proc/net/tcp",
            format_proc_v4(*peer.ip(), peer.port()),
            format_proc_v4(*local.ip(), local.port()),
        ),
        (SocketAddr::V6(peer), SocketAddr::V6(local)) => (
            "/proc/net/tcp6",
            format_proc_v6(*peer.ip(), peer.port()),
            format_proc_v6(*local.ip(), local.port()),
        ),
        _ => return Ok(None),
    };
    let table = std::fs::read_to_string(path)?;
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
        // Skip LISTEN (0A) and TIME_WAIT (06); match the peer's active socket.
        if state == "0A" || state == "06" {
            continue;
        }
        if local_addr != want_local || remote_addr != want_remote {
            continue;
        }
        // Columns 4..=6 are queues, timers, retransmits; column 7 is UID.
        let uid = columns.nth(3).and_then(|field| field.parse::<u32>().ok());
        if uid.is_some() {
            return Ok(uid);
        }
    }
    Ok(None)
}

#[cfg(target_os = "linux")]
fn format_proc_v4(ip: Ipv4Addr, port: u16) -> String {
    format!("{:08X}:{:04X}", u32::from_ne_bytes(ip.octets()), port)
}

#[cfg(target_os = "linux")]
fn format_proc_v6(ip: Ipv6Addr, port: u16) -> String {
    let octets = ip.octets();
    let w0 = u32::from_ne_bytes([octets[0], octets[1], octets[2], octets[3]]);
    let w1 = u32::from_ne_bytes([octets[4], octets[5], octets[6], octets[7]]);
    let w2 = u32::from_ne_bytes([octets[8], octets[9], octets[10], octets[11]]);
    let w3 = u32::from_ne_bytes([octets[12], octets[13], octets[14], octets[15]]);
    format!("{w0:08X}{w1:08X}{w2:08X}{w3:08X}:{port:04X}")
}

/// Resolves one address through the host's system resolver before `deadline`.
/// Numeric IPs need no helper. On macOS/Linux, a bounded system resolver child
/// is drained, killed and reaped on every exit. No shell or retry is used.
/// Under a Sandbox runtime layer (`runtime`) the resolver is the
/// bundle's `getent`, run by the bundle's loader.
/// The original hostname must still be used for TLS identity verification.
pub fn resolve_within(host: &str, port: u16, deadline: Instant) -> io::Result<SocketAddr> {
    resolve_all_within(host, port, deadline)?
        .into_iter()
        .next()
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                "system resolver returned no usable address",
            )
        })
}

/// Resolves all system-returned addresses, in order and without duplicates.
/// Each caller decides its own one-attempt or multi-address connection policy.
pub fn resolve_all_within(host: &str, port: u16, deadline: Instant) -> io::Result<Vec<SocketAddr>> {
    if Instant::now() >= deadline {
        return Err(timeout());
    }
    if let Ok(address) = host.parse::<IpAddr>() {
        return Ok(vec![SocketAddr::new(address, port)]);
    }
    resolve_name(host, port, deadline)
}

#[cfg(unix)]
fn resolve_name(host: &str, port: u16, deadline: Instant) -> io::Result<Vec<SocketAddr>> {
    use nix::fcntl::{fcntl, FcntlArg, OFlag};
    let mut command = if cfg!(target_os = "macos") {
        let mut command = Command::new("/usr/bin/dscacheutil");
        command.args(["-q", "host", "-a", "name", host]);
        command
    } else if cfg!(target_os = "linux") {
        // a daemon in a namespaces Sandbox runs the bundle's `getent` through
        // the bundle's loader: the image may have neither (alpine, distroless)
        let runtime = crate::runtime::from_environment();
        let mut command = runtime
            .and_then(|runtime| {
                let getent = runtime.join("bin").join("getent");
                crate::runtime::command(&runtime, getent)
            })
            .unwrap_or_else(|| Command::new("/usr/bin/getent"));
        command.args(["ahosts", host]);
        command
    } else {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "bounded system resolver unavailable on this platform",
        ));
    };
    let mut child = Resolver(
        command
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()?,
    );
    let mut output = child
        .0
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("resolver stdout unavailable"))?;
    fcntl(&output, FcntlArg::F_SETFL(OFlag::O_NONBLOCK)).map_err(io::Error::from)?;
    let mut bytes = Vec::new();
    let mut buffer = [0; 4096];
    loop {
        if Instant::now() >= deadline {
            return Err(timeout());
        }
        drain(&mut output, &mut bytes, &mut buffer)?;
        if let Some(status) = child.0.try_wait()? {
            drain(&mut output, &mut bytes, &mut buffer)?;
            if !status.success() {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "system resolver found no address",
                ));
            }
            let text = std::str::from_utf8(&bytes)
                .map_err(|_| io::Error::other("invalid resolver output"))?;
            let mut addresses = Vec::new();
            for address in text.lines().filter_map(|line| {
                let word = if cfg!(target_os = "macos") {
                    line.strip_prefix("ip_address:")
                        .or_else(|| line.strip_prefix("ipv6_address:"))?
                        .trim()
                } else {
                    line.split_whitespace().next()?
                };
                word.parse::<IpAddr>().ok()
            }) {
                let socket = SocketAddr::new(address, port);
                if !addresses.contains(&socket) {
                    addresses.push(socket);
                }
            }
            if addresses.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "system resolver returned no usable address",
                ));
            }
            return Ok(addresses);
        }
        std::thread::sleep(
            Duration::from_millis(2).min(deadline.saturating_duration_since(Instant::now())),
        );
    }
}

#[cfg(not(unix))]
fn resolve_name(_host: &str, _port: u16, _deadline: Instant) -> io::Result<Vec<SocketAddr>> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "bounded system resolver unavailable on this platform",
    ))
}

fn timeout() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "DNS resolution deadline exceeded")
}
struct Resolver(Child);
impl Drop for Resolver {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[cfg(unix)]
fn drain(output: &mut impl Read, bytes: &mut Vec<u8>, buffer: &mut [u8]) -> io::Result<()> {
    loop {
        match output.read(buffer) {
            Ok(0) => return Ok(()),
            Ok(count) => {
                if bytes.len() + count > 65536 {
                    return Err(io::Error::other("resolver output limit exceeded"));
                }
                bytes.extend_from_slice(&buffer[..count]);
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
}
