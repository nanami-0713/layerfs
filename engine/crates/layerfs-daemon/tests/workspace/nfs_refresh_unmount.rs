//! Regression test: `Service::installed_export` must track its
//! `layerfs-nfs-refresh` thread on `Exported`, cancel and wait for it before
//! `detach_helper` runs in `unmount_export` and `force_export`, keep the
//! coordinator open across a reversible busy unmount, and leave no refresh
//! thread running after teardown.
use layerfs_daemon::{
    bootstrap,
    workspace::{ExportServing, ExportServingConfig, Failure, Helper, Mounter, Service},
    Owner, OwnerConfig,
};
use layerfs_history::{
    BranchId, ForkRequest, ForkSource, HistoryCatalogConfig, HistoryName, LayerStackId, WorkspaceId,
};
use layerfs_nfs::protocol::{
    rpc::{write_record, Records},
    xdr::{Reader, Writer},
};
use layerfs_persistence::{PersistenceConfig, SqlitePersistenceProfile};
use layerfs_project::store::{InitRequest, ProjectApi};
use layerfs_protocol::daemon::{
    CommitControl, ControlCode, DetachDisposition, MountPhase, ReadyMount, Reply, Request,
    UnmountControl, WorkspaceToken,
};
use layerfs_storage::StoragePolicy;
use layerfs_telemetry::timer::Timing;
use std::{
    fs,
    net::{Ipv4Addr, SocketAddr, TcpStream},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

const UID: u32 = 501;
const GID: u32 = 20;
const DEPTH: usize = 32;
const FILES: usize = 2500;
const NFS: u32 = 100_003;
const MOUNT: u32 = 100_005;
const OK: u32 = 0;

struct NfsClient {
    stream: TcpStream,
    records: Records,
    xid: u32,
}

impl NfsClient {
    fn connect(ready: &ReadyMount) -> Self {
        let port = u16::try_from(ready.receipt.mount_id).unwrap();
        let stream = TcpStream::connect(SocketAddr::from((Ipv4Addr::LOCALHOST, port))).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        Self {
            stream,
            records: Records::new(),
            xid: 1,
        }
    }

    fn call(&mut self, program: u32, procedure: u32, arguments: &[u8]) -> (u32, Vec<u8>) {
        self.xid += 1;
        let mut cred = Writer::new();
        cred.u32(0).opaque(b"test").u32(UID).u32(GID).u32(0);
        let mut call = Writer::new();
        call.u32(self.xid)
            .u32(0)
            .u32(2)
            .u32(program)
            .u32(3)
            .u32(procedure);
        call.u32(1).opaque(cred.as_bytes());
        call.u32(0).u32(0);
        call.fixed(arguments);
        write_record(&mut self.stream, call.as_bytes()).unwrap();
        let record = self.records.read(&mut self.stream).unwrap().unwrap();
        let mut reader = Reader::new(&record);
        assert_eq!(reader.u32().unwrap(), self.xid);
        assert_eq!(reader.u32().unwrap(), 1);
        assert_eq!(reader.u32().unwrap(), 0);
        let _flavor = reader.u32().unwrap();
        let _verifier = reader.opaque(400).unwrap();
        let status = reader.u32().unwrap();
        let rest = record[record.len() - reader.remaining()..].to_vec();
        (status, rest)
    }

    fn nfs(&mut self, procedure: u32, arguments: &Writer) -> (u32, Vec<u8>) {
        let (accept, rest) = self.call(NFS, procedure, arguments.as_bytes());
        assert_eq!(accept, 0);
        let mut reader = Reader::new(&rest);
        let status = reader.u32().unwrap();
        (status, rest[4..].to_vec())
    }

    fn mnt(&mut self, path: &str) -> Vec<u8> {
        let mut args = Writer::new();
        args.opaque(path.as_bytes());
        let (accept, rest) = self.call(MOUNT, 1, args.as_bytes());
        assert_eq!(accept, 0);
        let mut reader = Reader::new(&rest);
        assert_eq!(reader.u32().unwrap(), 0);
        reader.opaque(64).unwrap().to_vec()
    }

    fn lookup(&mut self, dir: &[u8], name: &[u8]) -> Vec<u8> {
        let mut args = Writer::new();
        args.opaque(dir).opaque(name);
        let (status, rest) = self.nfs(3, &args);
        assert_eq!(status, OK);
        let mut reader = Reader::new(&rest);
        reader.opaque(64).unwrap().to_vec()
    }

    fn create(&mut self, dir: &[u8], name: &[u8], mode: u32) {
        let mut args = Writer::new();
        args.opaque(dir).opaque(name).u32(0); // UNCHECKED
                                              // sattr3: mode only
        args.bool(true)
            .u32(mode)
            .bool(false)
            .bool(false)
            .bool(false)
            .u32(0)
            .u32(0);
        let (status, _) = self.nfs(8, &args);
        assert_eq!(status, OK);
    }

    fn chmod(&mut self, handle: &[u8], mode: u32) {
        let mut args = Writer::new();
        args.opaque(handle);
        args.bool(true)
            .u32(mode)
            .bool(false)
            .bool(false)
            .bool(false)
            .u32(0)
            .u32(0);
        args.bool(false); // no ctime guard
        let (status, _) = self.nfs(2, &args);
        assert_eq!(status, OK);
    }
}

fn deep_relative_dir() -> PathBuf {
    let mut path = PathBuf::new();
    for depth in 0..DEPTH {
        path.push(format!("d{depth:02}"));
    }
    path
}

fn walk_deep_dir(nfs: &mut NfsClient, root: &[u8]) -> Vec<u8> {
    let mut dir = root.to_vec();
    for depth in 0..DEPTH {
        let name = format!("d{depth:02}");
        dir = nfs.lookup(&dir, name.as_bytes());
    }
    dir
}

fn lookup_all_files(nfs: &mut NfsClient, leaf_dir: &[u8]) -> Vec<Vec<u8>> {
    (0..FILES)
        .map(|i| {
            let name = format!("f{i:04}.txt");
            nfs.lookup(leaf_dir, name.as_bytes())
        })
        .collect()
}

/// Helper script that logs `<what> <refresh_alive> <port> <dir>` to `log`.
/// On Linux, `refresh_alive` checks `/proc/<daemon_pid>/task/*/comm` for the
/// truncated `layerfs-nfs-refresh` thread name (`layerfs-nfs-ref`).
fn observing_helper(what: &str, log: &Path, busy: Option<&Path>) -> Helper {
    let pid = std::process::id();
    let check_alive = if cfg!(target_os = "linux") {
        format!(
            "alive=0; for f in /proc/{pid}/task/*/comm; do [ -r \"$f\" ] && [ \"$(cat \"$f\" 2>/dev/null)\" = 'layerfs-nfs-ref' ] && alive=1; done; "
        )
    } else {
        "alive=0; ".to_owned()
    };
    let refuse = busy
        .map(|flag| {
            format!(
                "if [ -e {} ]; then echo '{what} '$alive' {{port}} {{dir}}' >> {}; echo 'umount: target is busy' >&2; exit 32; fi; ",
                flag.display(),
                log.display(),
            )
        })
        .unwrap_or_default();
    Helper(vec![
        "sh".into(),
        "-c".into(),
        format!(
            "{check_alive}{refuse}echo '{what} '$alive' {{port}} {{dir}}' >> {}",
            log.display()
        ),
    ])
}

#[cfg(target_os = "linux")]
fn refresh_thread_alive() -> bool {
    let Ok(entries) = fs::read_dir("/proc/self/task") else {
        return false;
    };
    for entry in entries.flatten() {
        if let Ok(comm) = fs::read_to_string(entry.path().join("comm")) {
            if comm.trim() == "layerfs-nfs-ref" {
                return true;
            }
        }
    }
    false
}

#[cfg(not(target_os = "linux"))]
fn refresh_thread_alive() -> bool {
    false
}

fn bind(service: &Service, tag: u8, branch: BranchId) -> WorkspaceToken {
    let workspace = WorkspaceId::from_authority([tag; 32]).unwrap();
    match service
        .execute_control(&Request::Mount { workspace, branch })
        .unwrap()
        .reply
    {
        Reply::Bound { token, .. } => token,
        other => panic!("unexpected mount reply: {other:?}"),
    }
}

fn attach(service: &Service, token: WorkspaceToken) -> ReadyMount {
    match service
        .execute_control(&Request::Attach(token))
        .unwrap()
        .reply
    {
        Reply::Ready(ready) => *ready,
        other => panic!("unexpected attach reply: {other:?}"),
    }
}

fn commit(service: &Service, token: WorkspaceToken, message: &str) {
    match service
        .execute_control(&Request::Commit(CommitControl {
            caller: None,
            token,
            force: false,
            message: Some(message.into()),
            expected: None,
        }))
        .unwrap()
        .reply
    {
        Reply::Committed(_) | Reply::MergeCommitted(_) => {}
        other => panic!("unexpected commit reply: {other:?}"),
    }
}

fn phase(service: &Service, token: WorkspaceToken) -> MountPhase {
    match service
        .execute_control(&Request::Status(token))
        .unwrap()
        .reply
    {
        Reply::Status(status) => status.kernel.expect("kernel block").phase,
        other => panic!("unexpected status reply: {other:?}"),
    }
}

/// Advances `branch` from a sibling workspace by changing the mode of all
/// `FILES` files in the deep directory so that a subsequent Commit on the
/// target export merges and triggers `installed_export` for every file.
fn advance_branch_with_stale_files(service: &Service, branch: BranchId, tag: u8, mode: u32) {
    let sibling = bind(service, tag, branch);
    let ready = attach(service, sibling);
    let mut nfs = NfsClient::connect(&ready);
    let root = nfs.mnt("/");
    let leaf = walk_deep_dir(&mut nfs, &root);
    let handles = lookup_all_files(&mut nfs, &leaf);
    for handle in &handles {
        nfs.chmod(handle, mode);
    }
    drop(nfs);
    commit(service, sibling, "advance branch");
    let unmounted = service
        .execute_control(&Request::Unmount(UnmountControl {
            token: sibling,
            discard: true,
        }))
        .unwrap();
    assert_eq!(unmounted.reply, Reply::Unmounted(sibling));
}

#[test]
fn nfs_refresh_cancels_before_unmount_and_force_unmount() {
    let dir = std::env::temp_dir().join(format!(
        "layerfs-daemon-nfs-refresh-unmount-{}",
        std::process::id()
    ));
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir).unwrap();

    let source = dir.join("source");
    let deep = source.join(deep_relative_dir());
    fs::create_dir_all(&deep).unwrap();
    for i in 0..FILES {
        fs::write(deep.join(format!("f{i:04}.txt")), b"v0\n").unwrap();
    }

    let store_path = dir.join("store.sqlite");
    let stack = LayerStackId::from_authority([71; 16]);
    let main_branch = BranchId::from_authority([72; 16]);
    let _sealed = Timing::disabled("nfs.refresh.init", |timer| {
        ProjectApi::new().init(
            InitRequest {
                source: source.clone(),
                store: PersistenceConfig::sqlite(store_path.clone())
                    .with_sqlite_profile(SqlitePersistenceProfile::Normal),
                locator: store_path.to_str().unwrap().into(),
                policy: StoragePolicy::frozen_default(),
                catalog: HistoryCatalogConfig {
                    binding_key: b"nfs-refresh-unmount".to_vec(),
                    cursor_key: [73; 32],
                    incarnation: 1,
                },
                stack,
                stack_name: HistoryName::new("project").unwrap(),
                branch: main_branch,
                branch_name: HistoryName::new("main").unwrap(),
                scope_seed: [74; 32],
                deadline: Instant::now() + Duration::from_secs(30),
            },
            timer,
        )
    })
    .0
    .unwrap();
    fs::remove_dir_all(&source).unwrap();

    let store = bootstrap::open_store(
        PersistenceConfig::sqlite(store_path).with_sqlite_profile(SqlitePersistenceProfile::Normal),
        b"nfs-refresh-unmount",
        [73; 32],
        8,
        8 * 1024 * 1024,
        layerfs_storage::ReservationBlocks::default(),
    )
    .unwrap();
    let head = store
        .history()
        .layer_stack(stack)
        .unwrap()
        .unwrap()
        .head_layer;
    let work_branch = BranchId::from_authority([75; 16]);
    store
        .history()
        .fork(&ForkRequest {
            stack,
            branch: work_branch,
            name: HistoryName::new("work").unwrap(),
            source: ForkSource::Layer(head),
        })
        .unwrap();

    let owner = Owner::start(
        &dir.join("overlay.sqlite"),
        layerfs_overlay::ProfileConfig::default(),
        OwnerConfig::default(),
    )
    .unwrap();
    let mounts = dir.join("mounts");
    let log = dir.join("helpers.log");
    let busy = dir.join("busy");
    fs::create_dir_all(&mounts).unwrap();

    let mounter = Mounter {
        mount: observing_helper("mount", &log, None),
        unmount: observing_helper("unmount", &log, Some(&busy)),
        force: observing_helper("force", &log, None),
        flush: Some(observing_helper("flush", &log, None)),
    };
    let export = Arc::new(ExportServing::start(ExportServingConfig::new(
        mounts.clone(),
        UID,
        GID,
        mounter,
    )));
    let service = Service::with_export(store, &owner, export);

    // --- Scenario 1: installed_export -> busy unmount_export -> second install -> clean unmount_export ---
    let ws1 = bind(&service, 10, work_branch);
    let ready1 = attach(&service, ws1);
    // Create the deep directory structure inside the mount point so each
    // refresh `symlink_metadata` traverses all `DEPTH` components on disk.
    fs::create_dir_all(Path::new(&ready1.directory).join(deep_relative_dir())).unwrap();
    let mut nfs1 = NfsClient::connect(&ready1);
    let root1 = nfs1.mnt("/");
    let leaf1 = walk_deep_dir(&mut nfs1, &root1);
    let _handles1 = lookup_all_files(&mut nfs1, &leaf1);

    // Advance the branch from a sibling workspace, then make a non-conflicting
    // change on ws1 and Commit so `installed_export` spawns `layerfs-nfs-refresh`.
    advance_branch_with_stale_files(&service, work_branch, 11, 0o640);
    nfs1.create(&root1, b"ws1-a.txt", 0o644);
    fs::write(&busy, b"").unwrap();
    commit(&service, ws1, "ws1 merge before busy unmount");

    let busy_err = service
        .execute_control(&Request::Unmount(UnmountControl {
            token: ws1,
            discard: true,
        }))
        .expect_err("busy helper must return ControlCode::Busy");
    assert!(
        matches!(busy_err, Failure::Kernel(ref k) if k.code == ControlCode::Busy),
        "expected ControlCode::Busy, got: {busy_err:?}"
    );
    assert_eq!(phase(&service, ws1), MountPhase::Ready);
    assert!(
        !refresh_thread_alive(),
        "refresh thread must have exited before busy unmount returned"
    );

    // Coordinator stayed open after reversible busy unmount: trigger another
    // merged install and then perform a clean unmount.
    fs::remove_file(&busy).unwrap();
    advance_branch_with_stale_files(&service, work_branch, 12, 0o600);
    nfs1.create(&root1, b"ws1-b.txt", 0o644);
    drop(nfs1);
    commit(&service, ws1, "ws1 merge before clean unmount");

    let unmounted1 = service
        .execute_control(&Request::Unmount(UnmountControl {
            token: ws1,
            discard: true,
        }))
        .unwrap();
    assert_eq!(unmounted1.reply, Reply::Unmounted(ws1));
    assert!(
        !refresh_thread_alive(),
        "no refresh thread may outlive unmount_export teardown"
    );

    // --- Scenario 2: installed_export -> force_export ---
    let ws2 = bind(&service, 20, work_branch);
    let ready2 = attach(&service, ws2);
    fs::create_dir_all(Path::new(&ready2.directory).join(deep_relative_dir())).unwrap();
    let mut nfs2 = NfsClient::connect(&ready2);
    let root2 = nfs2.mnt("/");
    let leaf2 = walk_deep_dir(&mut nfs2, &root2);
    let _handles2 = lookup_all_files(&mut nfs2, &leaf2);

    advance_branch_with_stale_files(&service, work_branch, 21, 0o644);
    nfs2.create(&root2, b"ws2-a.txt", 0o644);
    drop(nfs2);
    commit(&service, ws2, "ws2 merge before force unmount");

    let forced2 = service
        .execute_control(&Request::ForceUnmount {
            token: ws2,
            relinquish_unknown: true,
        })
        .unwrap();
    match forced2.reply {
        Reply::ForceUnmounted(done) => {
            assert_eq!(done.outcome.facts.detach, DetachDisposition::Detached);
        }
        other => panic!("unexpected force unmount reply: {other:?}"),
    }
    assert!(
        !refresh_thread_alive(),
        "no refresh thread may outlive force_export teardown"
    );

    // Verify every unmount and force helper saw zero live refresh threads.
    let logged = fs::read_to_string(&log).unwrap();
    let unmount_lines: Vec<&str> = logged
        .lines()
        .filter(|line| line.starts_with("unmount ") || line.starts_with("force "))
        .collect();
    assert!(
        unmount_lines.iter().any(|l| l.starts_with("unmount "))
            && unmount_lines.iter().any(|l| l.starts_with("force ")),
        "expected both unmount and force helper entries in log:\n{logged}"
    );
    for line in &unmount_lines {
        let mut parts = line.split_whitespace();
        let kind = parts.next().unwrap();
        let alive = parts.next().unwrap();
        assert_eq!(
            alive, "0",
            "{kind} helper ran while layerfs-nfs-refresh was still active:\n{logged}"
        );
    }

    drop(service);
    owner.stop().unwrap();
    drop(fs::remove_dir_all(&dir));
}
