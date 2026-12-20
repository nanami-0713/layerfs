//! Single-connection concurrency, out-of-order reply framing, write-error
//! ticket release, and shutdown drain tests for the shared bounded worker pool.
use crate::client::{self, Client, NFS, OK};
use crate::rig;
use crate::spy::{PauseRead, Spy, Watch};
use layerfs_nfs::protocol::{
    rpc::{write_record, Records},
    xdr::{Reader, Writer},
};
use layerfs_overlay::{KernelCookieOffer, KernelMount, Publication};
use layerfs_vfs::{
    ports::mount::{
        Fence, MountServices, RequestServices, ServiceError, ServiceFuture, ServiceReply,
    },
    BaseView, JobOutcome, KernelDirectoryWindow, KernelMutationOutcome, KernelReadOperation,
    KernelReadOutcome, KernelVisitRequest, KernelWindow, VisitFacts, WriteData,
};
use std::{
    collections::{HashMap, HashSet},
    fs,
    net::{Shutdown, TcpListener, TcpStream},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc, Arc, Condvar, Mutex,
    },
    thread,
    time::Duration,
};

const UID: u32 = 501;
const GID: u32 = 20;

fn temp(label: &str) -> PathBuf {
    std::env::temp_dir().join(format!("layerfs-nfs-conc-p{}-{label}", std::process::id()))
}

fn pattern(seed: u32, length: usize) -> Vec<u8> {
    (0..length)
        .map(|n| (n as u32).wrapping_mul(31).wrapping_add(seed * 97) as u8)
        .collect()
}

fn encode_call(xid: u32, program: u32, procedure: u32, arguments: &[u8]) -> Vec<u8> {
    let mut credential = Writer::new();
    credential.u32(0).opaque(b"test").u32(UID).u32(GID).u32(0);
    let mut call = Writer::new();
    call.u32(xid)
        .u32(0)
        .u32(2)
        .u32(program)
        .u32(3)
        .u32(procedure);
    call.u32(1).opaque(credential.as_bytes());
    call.u32(0).u32(0);
    call.fixed(arguments);
    call.into_bytes()
}

fn decode_reply(record: &[u8]) -> (u32, u32, Vec<u8>) {
    let mut reader = Reader::new(record);
    let xid = reader.u32().unwrap();
    assert_eq!(reader.u32().unwrap(), 1, "reply message");
    assert_eq!(reader.u32().unwrap(), 0, "accepted reply");
    let _flavor = reader.u32().unwrap();
    let _verifier = reader.opaque(400).unwrap();
    let accept = reader.u32().unwrap();
    assert_eq!(accept, 0, "RPC accept success for xid {xid}");
    let nfs_status = reader.u32().unwrap();
    let rest = record[record.len() - reader.remaining()..].to_vec();
    (xid, nfs_status, rest)
}

fn skip_attr(reader: &mut Reader<'_>) {
    for _ in 0..5 {
        reader.u32().unwrap();
    }
    for _ in 0..2 {
        reader.u64().unwrap();
    }
    for _ in 0..2 {
        reader.u32().unwrap();
    }
    for _ in 0..2 {
        reader.u64().unwrap();
    }
    for _ in 0..6 {
        reader.u32().unwrap();
    }
}

fn encode_getattr(xid: u32, handle: &[u8]) -> Vec<u8> {
    let mut args = Writer::new();
    args.opaque(handle);
    encode_call(xid, NFS, 1, args.as_bytes())
}

fn encode_lookup(xid: u32, dir: &[u8], name: &[u8]) -> Vec<u8> {
    let mut args = Writer::new();
    args.opaque(dir).opaque(name);
    encode_call(xid, NFS, 3, args.as_bytes())
}

fn encode_read(xid: u32, handle: &[u8], offset: u64, count: u32) -> Vec<u8> {
    let mut args = Writer::new();
    args.opaque(handle).u64(offset).u32(count);
    encode_call(xid, NFS, 6, args.as_bytes())
}

fn encode_write(xid: u32, handle: &[u8], offset: u64, data: &[u8]) -> Vec<u8> {
    let mut args = Writer::new();
    args.opaque(handle)
        .u64(offset)
        .u32(data.len() as u32)
        .u32(0)
        .opaque(data);
    encode_call(xid, NFS, 7, args.as_bytes())
}

fn encode_create(xid: u32, dir: &[u8], name: &[u8]) -> Vec<u8> {
    let mut args = Writer::new();
    args.opaque(dir).opaque(name).u32(0); // UNCHECKED
    client::sattr(
        &mut args,
        client::Set {
            mode: Some(0o644),
            ..client::Set::default()
        },
    );
    encode_call(xid, NFS, 8, args.as_bytes())
}

fn source_tree(root: &Path, payload: &[u8]) {
    fs::create_dir_all(root).unwrap();
    fs::write(root.join("README.md"), b"# concurrency fixture\n").unwrap();
    fs::write(root.join("data.bin"), payload).unwrap();
}

#[test]
fn paused_read_does_not_block_metadata_on_same_connection() {
    let base = temp("paused-read");
    let _ = fs::remove_dir_all(&base);
    let tree = base.join("tree");
    let payload = pattern(11, 64 * 1024);
    source_tree(&tree, &payload);

    let mut rig = rig::Rig::new(&tree, &base.join("rig"), Duration::from_secs(30));
    rig.workers = Some(4);
    rig.connection_in_flight = Some(8);
    let watch = Arc::new(Watch::default());
    let services = Arc::new(Spy {
        inner: Arc::new(layerfs_daemon::Mounted(rig.bound.clone())),
        watch: watch.clone(),
    });
    let server = rig.export_services(
        TcpListener::bind("127.0.0.1:0").unwrap(),
        services,
        UID,
        GID,
        true,
    );

    // Resolve root and data.bin handles first.
    let mut setup = Client::connect(server.local_addr(), UID, GID);
    let root = setup.mnt("/");
    let (file_handle, _) = setup.lookup(&root, b"data.bin").unwrap();
    drop(setup);

    // Pause the next READ inside the engine so the worker stays blocked.
    let (entered_tx, entered_rx) = mpsc::channel();
    let (proceed_tx, proceed_rx) = mpsc::channel();
    *watch.pause_read.lock().unwrap() = Some(PauseRead {
        entered: entered_tx,
        proceed: proceed_rx,
    });

    // Send READ, then GETATTR and LOOKUP over one single TCP connection.
    let mut stream = TcpStream::connect(server.local_addr()).unwrap();
    stream.set_nodelay(true).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut records = Records::new();

    write_record(
        &mut stream,
        &encode_read(100, &file_handle, 0, payload.len() as u32),
    )
    .unwrap();
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("READ entered worker and paused");

    write_record(&mut stream, &encode_getattr(101, &root)).unwrap();
    write_record(&mut stream, &encode_lookup(102, &root, b"README.md")).unwrap();

    // Both metadata calls must reply while READ (xid 100) is still blocked.
    let mut early = HashSet::new();
    for _ in 0..2 {
        let reply = records
            .read(&mut stream)
            .expect("metadata reply should not time out behind paused READ")
            .expect("reply frame");
        let (xid, status, _) = decode_reply(&reply);
        assert_eq!(status, OK);
        assert_ne!(xid, 100, "READ must still be paused");
        early.insert(xid);
    }
    assert_eq!(early, HashSet::from([101, 102]));

    // Unblock READ and verify its intact payload.
    proceed_tx.send(()).unwrap();
    let read_reply = records
        .read(&mut stream)
        .expect("READ reply")
        .expect("READ frame");
    let (xid, status, rest) = decode_reply(&read_reply);
    assert_eq!(xid, 100);
    assert_eq!(status, OK);
    let mut reader = Reader::new(&rest);
    if reader.bool().unwrap() {
        skip_attr(&mut reader);
    }
    let count = reader.u32().unwrap();
    let eof = reader.bool().unwrap();
    let data = reader.opaque(1 << 20).unwrap();
    assert_eq!(count as usize, payload.len());
    assert!(eof);
    assert_eq!(data, payload.as_slice());

    drop(stream);
    let released = server.stop();
    assert_eq!(released.retained, 0);
    let (_, outstanding) = rig.stop(released);
    assert_eq!(outstanding, 0);
    fs::remove_dir_all(base).unwrap();
}

#[test]
fn out_of_order_replies_preserve_framing_and_xids_under_parallel_load() {
    let base = temp("parallel-framing");
    let _ = fs::remove_dir_all(&base);
    let tree = base.join("tree");
    let payload = pattern(23, 128 * 1024);
    source_tree(&tree, &payload);

    let mut rig = rig::Rig::new(&tree, &base.join("rig"), Duration::from_secs(30));
    rig.workers = Some(4);
    rig.connection_in_flight = Some(8);
    let watch = Arc::new(Watch::default());
    let services = Arc::new(Spy {
        inner: Arc::new(layerfs_daemon::Mounted(rig.bound.clone())),
        watch: watch.clone(),
    });
    let server = rig.export_services(
        TcpListener::bind("127.0.0.1:0").unwrap(),
        services,
        UID,
        GID,
        false,
    );

    let mut setup = Client::connect(server.local_addr(), UID, GID);
    let root = setup.mnt("/");
    let (data_handle, _) = setup.lookup(&root, b"data.bin").unwrap();
    let scratch = setup.touch(&root, b"scratch.bin", 0o644).unwrap().handle;
    drop(setup);

    // Pause the very first READ (xid 1000) so subsequent calls overtake it
    // deterministically and prove out-of-order completion.
    let (entered_tx, entered_rx) = mpsc::channel();
    let (proceed_tx, proceed_rx) = mpsc::channel();
    *watch.pause_read.lock().unwrap() = Some(PauseRead {
        entered: entered_tx,
        proceed: proceed_rx,
    });

    let stream = TcpStream::connect(server.local_addr()).unwrap();
    stream.set_nodelay(true).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut writer_stream = stream.try_clone().unwrap();
    let mut reader_stream = stream;

    // Build 48 pipelined calls (6x connection_in_flight) to exercise both
    // parallel execution and per-connection backpressure.
    const TOTAL: u32 = 48;
    let mut calls: Vec<(u32, &'static str, Vec<u8>)> = Vec::with_capacity(TOTAL as usize);
    calls.push((
        1000,
        "read_paused",
        encode_read(1000, &data_handle, 0, payload.len() as u32),
    ));
    for i in 1..TOTAL {
        let xid = 1000 + i;
        match i % 4 {
            0 => calls.push((xid, "read", encode_read(xid, &data_handle, 0, 16 * 1024))),
            1 => calls.push((xid, "getattr", encode_getattr(xid, &root))),
            2 => calls.push((xid, "lookup", encode_lookup(xid, &root, b"README.md"))),
            _ => {
                let offset = u64::from(i) * 64;
                calls.push((
                    xid,
                    "write",
                    encode_write(xid, &scratch, offset, &[i as u8; 64]),
                ));
            }
        }
    }
    let expected_kinds: HashMap<u32, &'static str> =
        calls.iter().map(|(xid, kind, _)| (*xid, *kind)).collect();

    let sender = thread::spawn(move || {
        // Send the paused READ first and wait until it is active in a worker.
        write_record(&mut writer_stream, &calls[0].2).unwrap();
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("initial READ entered worker");
        for (_, _, bytes) in &calls[1..] {
            write_record(&mut writer_stream, bytes).unwrap();
        }
    });

    let mut records = Records::new();
    let mut received_order = Vec::with_capacity(TOTAL as usize);
    let mut seen = HashSet::with_capacity(TOTAL as usize);
    let mut unblocked = false;

    for _ in 0..TOTAL {
        let reply = records
            .read(&mut reader_stream)
            .expect("framed reply")
            .expect("reply before EOF");
        let (xid, status, rest) = decode_reply(&reply);
        assert_eq!(status, OK, "xid {xid} failed");
        assert!(seen.insert(xid), "duplicate xid {xid}");
        received_order.push(xid);

        match expected_kinds[&xid] {
            "read_paused" => {
                let mut reader = Reader::new(&rest);
                if reader.bool().unwrap() {
                    skip_attr(&mut reader);
                }
                let count = reader.u32().unwrap();
                let eof = reader.bool().unwrap();
                let data = reader.opaque(1 << 20).unwrap();
                assert_eq!(count as usize, payload.len());
                assert!(eof);
                assert_eq!(data, payload.as_slice());
            }
            "read" => {
                let mut reader = Reader::new(&rest);
                if reader.bool().unwrap() {
                    skip_attr(&mut reader);
                }
                let count = reader.u32().unwrap();
                let _eof = reader.bool().unwrap();
                let data = reader.opaque(1 << 20).unwrap();
                assert_eq!(count as usize, 16 * 1024);
                assert_eq!(data, &payload[..16 * 1024]);
            }
            "getattr" | "lookup" | "write" => {}
            other => unreachable!("unexpected kind {other}"),
        }

        if !unblocked && received_order.len() >= 8 {
            proceed_tx.send(()).unwrap();
            unblocked = true;
        }
    }

    sender.join().unwrap();
    assert_eq!(seen.len(), TOTAL as usize);
    let pos_1000 = received_order
        .iter()
        .position(|&xid| xid == 1000)
        .expect("xid 1000 received");
    assert!(
        pos_1000 >= 8,
        "expected out-of-order replies before paused xid 1000, got position {pos_1000}"
    );

    drop(reader_stream);
    let released = server.stop();
    assert_eq!(released.retained, 0);
    let (_, outstanding) = rig.stop(released);
    assert_eq!(outstanding, 0);
    fs::remove_dir_all(base).unwrap();
}

/// Wrapper that pauses `target` mutations after `mutate_visit` publishes and
/// counts every published mutation and every `reply_attempted` ticket release.
struct MutationBarrier {
    target: usize,
    paused: Mutex<usize>,
    release: Mutex<bool>,
    reached: Condvar,
    proceed: Condvar,
    published: AtomicU64,
    released: AtomicU64,
}

impl MutationBarrier {
    fn new(target: usize) -> Arc<Self> {
        Arc::new(Self {
            target,
            paused: Mutex::new(0),
            release: Mutex::new(false),
            reached: Condvar::new(),
            proceed: Condvar::new(),
            published: AtomicU64::new(0),
            released: AtomicU64::new(0),
        })
    }

    fn wait_until_paused(&self) {
        let paused = self.paused.lock().unwrap();
        let (_paused, timeout) = self
            .reached
            .wait_timeout_while(paused, Duration::from_secs(5), |count| *count < self.target)
            .unwrap();
        assert!(
            !timeout.timed_out(),
            "timed out waiting for paused mutations"
        );
    }

    fn release_all(&self) {
        *self.release.lock().unwrap() = true;
        self.proceed.notify_all();
    }
}

struct BarrierServices {
    inner: Arc<dyn MountServices>,
    barrier: Arc<MutationBarrier>,
}

impl MountServices for BarrierServices {
    fn request(&self, fence: &Fence) -> Result<Arc<dyn RequestServices>, ServiceError> {
        Ok(Arc::new(BarrierRequest {
            inner: self.inner.request(fence)?,
            barrier: Arc::clone(&self.barrier),
        }))
    }
}

struct BarrierRequest {
    inner: Arc<dyn RequestServices>,
    barrier: Arc<MutationBarrier>,
}

impl RequestServices for BarrierRequest {
    fn directory_visit(
        &self,
        mount: KernelMount,
        serial: u64,
        handle: u64,
        offset: u64,
        after: Option<Vec<u8>>,
        attributes: bool,
    ) -> ServiceFuture<'_, ServiceReply<Arc<KernelDirectoryWindow>>> {
        self.inner
            .directory_visit(mount, serial, handle, offset, after, attributes)
    }
    fn directory_attributes(
        &self,
        scope: layerfs_overlay::KernelDirectoryAttributeScope,
        candidates: Vec<layerfs_overlay::KernelDirectoryAttributeCandidate>,
    ) -> ServiceFuture<'_, ServiceReply<Vec<layerfs_overlay::KernelDirectoryAttribute>>> {
        self.inner.directory_attributes(scope, candidates)
    }
    fn publish_cookies(
        &self,
        offer: KernelCookieOffer,
        names: Vec<Vec<u8>>,
    ) -> ServiceFuture<'_, ServiceReply<()>> {
        self.inner.publish_cookies(offer, names)
    }
    fn close_directory(
        &self,
        mount: KernelMount,
        serial: u64,
        handle: u64,
    ) -> ServiceFuture<'_, ServiceReply<()>> {
        self.inner.close_directory(mount, serial, handle)
    }
    fn read_visit(
        &self,
        mount: KernelMount,
        serial: u64,
        handle: Option<u64>,
        offset: u64,
        length: u32,
    ) -> ServiceFuture<'_, ServiceReply<Arc<KernelWindow>>> {
        self.inner.read_visit(mount, serial, handle, offset, length)
    }
    fn close_file(
        &self,
        mount: KernelMount,
        serial: u64,
        handle: u64,
    ) -> ServiceFuture<'_, ServiceReply<()>> {
        self.inner.close_file(mount, serial, handle)
    }
    fn provider_failure(&self) -> Result<Option<ServiceError>, ServiceError> {
        self.inner.provider_failure()
    }
    fn failed_base_read(&self, step: ServiceError) -> ServiceError {
        self.inner.failed_base_read(step)
    }
    fn observe_visit(
        &self,
        mount: KernelMount,
        request: u64,
        serial: u64,
        handle: Option<u64>,
        operation: KernelReadOperation,
        facts: Arc<VisitFacts>,
    ) -> ServiceFuture<'_, ServiceReply<Arc<KernelReadOutcome>>> {
        self.inner
            .observe_visit(mount, request, serial, handle, operation, facts)
    }
    fn base(&self) -> ServiceFuture<'_, BaseView> {
        self.inner.base()
    }
    fn mutate_visit(
        &self,
        request: KernelVisitRequest,
    ) -> ServiceFuture<'_, ServiceReply<Arc<KernelMutationOutcome>>> {
        let barrier = Arc::clone(&self.barrier);
        let future = self.inner.mutate_visit(request);
        Box::pin(async move {
            let reply = future.await?;
            if matches!(reply.get().result, Ok(JobOutcome::Applied { .. })) {
                barrier.published.fetch_add(1, Ordering::AcqRel);
                {
                    let mut paused = barrier.paused.lock().unwrap();
                    *paused += 1;
                    barrier.reached.notify_all();
                }
                let release = barrier.release.lock().unwrap();
                let _ = barrier
                    .proceed
                    .wait_timeout_while(release, Duration::from_secs(5), |go| !*go)
                    .unwrap();
            }
            Ok(reply)
        })
    }
    fn recognize(&self, serial: u64, offset: u64, data: WriteData) -> ServiceFuture<'_, WriteData> {
        self.inner.recognize(serial, offset, data)
    }
    fn forget(
        &self,
        mount: KernelMount,
        serial: u64,
        count: u64,
        lookup_owner: Option<u64>,
    ) -> ServiceFuture<'_, ServiceReply<()>> {
        self.inner.forget(mount, serial, count, lookup_owner)
    }
    fn reserve_serial(&self) -> Result<Option<u64>, ServiceError> {
        self.inner.reserve_serial()
    }
    fn reply_attempted(&self, publication: Publication) -> ServiceFuture<'_, ServiceReply<()>> {
        self.barrier.released.fetch_add(1, Ordering::AcqRel);
        self.inner.reply_attempted(publication)
    }
}

#[test]
fn client_disconnect_during_active_mutations_releases_all_tickets_and_holdings() {
    let base = temp("disconnect-mutations");
    let _ = fs::remove_dir_all(&base);
    let tree = base.join("tree");
    source_tree(&tree, b"hello");

    let mut rig = rig::Rig::new(&tree, &base.join("rig"), Duration::from_secs(30));
    rig.workers = Some(4);
    rig.connection_in_flight = Some(8);
    let barrier = MutationBarrier::new(3);
    let services = Arc::new(BarrierServices {
        inner: Arc::new(layerfs_daemon::Mounted(rig.bound.clone())),
        barrier: Arc::clone(&barrier),
    });
    let server = rig.export_services(
        TcpListener::bind("127.0.0.1:0").unwrap(),
        services,
        UID,
        GID,
        false,
    );

    let mut setup = Client::connect(server.local_addr(), UID, GID);
    let root = setup.mnt("/");
    drop(setup);

    let mut stream = TcpStream::connect(server.local_addr()).unwrap();
    stream.set_nodelay(true).unwrap();
    for i in 0..3u32 {
        let name = format!("f-{i}.txt");
        write_record(&mut stream, &encode_create(200 + i, &root, name.as_bytes())).unwrap();
    }

    // Wait until all 3 mutations are published and holding Tickets.
    barrier.wait_until_paused();

    // Abruptly close the client socket before any reply is written.
    let _ = stream.shutdown(Shutdown::Both);
    drop(stream);

    // Let workers attempt write_record (which fails/closes) and release Tickets.
    barrier.release_all();

    let released = server.stop();
    assert_eq!(released.retained, 0, "no retained mutations");
    assert_eq!(barrier.published.load(Ordering::Acquire), 3);
    assert_eq!(
        barrier.released.load(Ordering::Acquire),
        3,
        "every published mutation released its ticket"
    );
    let (_, outstanding) = rig.stop(released);
    assert_eq!(outstanding, 0);
    fs::remove_dir_all(base).unwrap();
}

#[test]
fn server_shutdown_during_active_mutations_drains_workers_and_releases_tickets() {
    let base = temp("shutdown-mutations");
    let _ = fs::remove_dir_all(&base);
    let tree = base.join("tree");
    source_tree(&tree, b"hello");

    let mut rig = rig::Rig::new(&tree, &base.join("rig"), Duration::from_secs(30));
    rig.workers = Some(4);
    rig.connection_in_flight = Some(8);
    let barrier = MutationBarrier::new(3);
    let services = Arc::new(BarrierServices {
        inner: Arc::new(layerfs_daemon::Mounted(rig.bound.clone())),
        barrier: Arc::clone(&barrier),
    });
    let mut server = rig.export_services(
        TcpListener::bind("127.0.0.1:0").unwrap(),
        services,
        UID,
        GID,
        false,
    );

    let mut setup = Client::connect(server.local_addr(), UID, GID);
    let root = setup.mnt("/");
    drop(setup);

    let mut stream = TcpStream::connect(server.local_addr()).unwrap();
    stream.set_nodelay(true).unwrap();
    for i in 0..3u32 {
        let name = format!("s-{i}.txt");
        write_record(&mut stream, &encode_create(300 + i, &root, name.as_bytes())).unwrap();
    }

    barrier.wait_until_paused();

    let shutdown_finished = Arc::new(AtomicBool::new(false));
    let shutdown_done = Arc::clone(&shutdown_finished);
    let stopper = thread::spawn(move || {
        let released = server.shutdown();
        assert!(server.exited(), "accept thread exited");
        assert!(server.joined(), "all readers and workers joined");
        shutdown_done.store(true, Ordering::Release);
        released
    });

    // Give shutdown a moment to enter worker drain; it must not finish while
    // workers are still paused.
    thread::sleep(Duration::from_millis(50));
    assert!(
        !shutdown_finished.load(Ordering::Acquire),
        "shutdown must wait for active workers before releasing Kernel"
    );

    // Release active workers; shutdown must now drain cleanly and release all
    // Tickets before calling Kernel::release.
    barrier.release_all();
    let released = stopper.join().unwrap();
    assert_eq!(released.retained, 0, "no retained mutations");
    assert_eq!(barrier.published.load(Ordering::Acquire), 3);
    assert_eq!(
        barrier.released.load(Ordering::Acquire),
        3,
        "every published mutation released its ticket before shutdown finished"
    );

    drop(stream);
    let (_, outstanding) = rig.stop(released);
    assert_eq!(outstanding, 0);
    fs::remove_dir_all(base).unwrap();
}

/// Optional delay wrapper for simulating realistic cold-read latency in the
/// single-connection head-of-line benchmark without modifying production code.
struct SlowReadServices {
    inner: Arc<dyn MountServices>,
    read_delay: Duration,
}

impl MountServices for SlowReadServices {
    fn request(&self, fence: &Fence) -> Result<Arc<dyn RequestServices>, ServiceError> {
        Ok(Arc::new(SlowReadRequest {
            inner: self.inner.request(fence)?,
            read_delay: self.read_delay,
        }))
    }
}

struct SlowReadRequest {
    inner: Arc<dyn RequestServices>,
    read_delay: Duration,
}

impl RequestServices for SlowReadRequest {
    fn directory_visit(
        &self,
        mount: KernelMount,
        serial: u64,
        handle: u64,
        offset: u64,
        after: Option<Vec<u8>>,
        attributes: bool,
    ) -> ServiceFuture<'_, ServiceReply<Arc<KernelDirectoryWindow>>> {
        self.inner
            .directory_visit(mount, serial, handle, offset, after, attributes)
    }
    fn directory_attributes(
        &self,
        scope: layerfs_overlay::KernelDirectoryAttributeScope,
        candidates: Vec<layerfs_overlay::KernelDirectoryAttributeCandidate>,
    ) -> ServiceFuture<'_, ServiceReply<Vec<layerfs_overlay::KernelDirectoryAttribute>>> {
        self.inner.directory_attributes(scope, candidates)
    }
    fn publish_cookies(
        &self,
        offer: KernelCookieOffer,
        names: Vec<Vec<u8>>,
    ) -> ServiceFuture<'_, ServiceReply<()>> {
        self.inner.publish_cookies(offer, names)
    }
    fn close_directory(
        &self,
        mount: KernelMount,
        serial: u64,
        handle: u64,
    ) -> ServiceFuture<'_, ServiceReply<()>> {
        self.inner.close_directory(mount, serial, handle)
    }
    fn read_visit(
        &self,
        mount: KernelMount,
        serial: u64,
        handle: Option<u64>,
        offset: u64,
        length: u32,
    ) -> ServiceFuture<'_, ServiceReply<Arc<KernelWindow>>> {
        if !self.read_delay.is_zero() {
            thread::sleep(self.read_delay);
        }
        self.inner.read_visit(mount, serial, handle, offset, length)
    }
    fn close_file(
        &self,
        mount: KernelMount,
        serial: u64,
        handle: u64,
    ) -> ServiceFuture<'_, ServiceReply<()>> {
        self.inner.close_file(mount, serial, handle)
    }
    fn provider_failure(&self) -> Result<Option<ServiceError>, ServiceError> {
        self.inner.provider_failure()
    }
    fn failed_base_read(&self, step: ServiceError) -> ServiceError {
        self.inner.failed_base_read(step)
    }
    fn observe_visit(
        &self,
        mount: KernelMount,
        request: u64,
        serial: u64,
        handle: Option<u64>,
        operation: KernelReadOperation,
        facts: Arc<VisitFacts>,
    ) -> ServiceFuture<'_, ServiceReply<Arc<KernelReadOutcome>>> {
        self.inner
            .observe_visit(mount, request, serial, handle, operation, facts)
    }
    fn base(&self) -> ServiceFuture<'_, BaseView> {
        self.inner.base()
    }
    fn mutate_visit(
        &self,
        request: KernelVisitRequest,
    ) -> ServiceFuture<'_, ServiceReply<Arc<KernelMutationOutcome>>> {
        self.inner.mutate_visit(request)
    }
    fn recognize(&self, serial: u64, offset: u64, data: WriteData) -> ServiceFuture<'_, WriteData> {
        self.inner.recognize(serial, offset, data)
    }
    fn forget(
        &self,
        mount: KernelMount,
        serial: u64,
        count: u64,
        lookup_owner: Option<u64>,
    ) -> ServiceFuture<'_, ServiceReply<()>> {
        self.inner.forget(mount, serial, count, lookup_owner)
    }
    fn reserve_serial(&self) -> Result<Option<u64>, ServiceError> {
        self.inner.reserve_serial()
    }
    fn reply_attempted(&self, publication: Publication) -> ServiceFuture<'_, ServiceReply<()>> {
        self.inner.reply_attempted(publication)
    }
}

struct BenchStats {
    meta_p50_us: u128,
    meta_p95_us: u128,
    meta_p99_us: u128,
    total_ms: u128,
    rps: f64,
}

fn run_mixed_bench(
    label: &str,
    workers: Option<usize>,
    connection_in_flight: Option<usize>,
    read_delay: Duration,
    batches: u32,
) -> BenchStats {
    let base = temp(label);
    let _ = fs::remove_dir_all(&base);
    let tree = base.join("tree");
    let payload = pattern(37, 256 * 1024);
    source_tree(&tree, &payload);

    let mut rig = rig::Rig::new(&tree, &base.join("rig"), Duration::from_secs(30));
    rig.workers = workers;
    rig.connection_in_flight = connection_in_flight;
    let services: Arc<dyn MountServices> = Arc::new(SlowReadServices {
        inner: Arc::new(layerfs_daemon::Mounted(rig.bound.clone())),
        read_delay,
    });
    let server = rig.export_services(
        TcpListener::bind("127.0.0.1:0").unwrap(),
        services,
        UID,
        GID,
        true,
    );

    let mut setup = Client::connect(server.local_addr(), UID, GID);
    let root = setup.mnt("/");
    let (file_handle, _) = setup.lookup(&root, b"data.bin").unwrap();
    drop(setup);

    // Each batch sends 1 heavy READ followed by 4 fast metadata RPCs
    // (2 GETATTR + 2 LOOKUP) over one single TCP connection.
    const PER_BATCH: u32 = 5;
    let total_calls = batches * PER_BATCH;
    let mut encoded = Vec::with_capacity(total_calls as usize);
    let mut is_metadata = HashMap::with_capacity(total_calls as usize);
    let mut next_xid = 10_000u32;
    for _ in 0..batches {
        let rxid = next_xid;
        next_xid += 1;
        encoded.push((
            rxid,
            encode_read(rxid, &file_handle, 0, payload.len() as u32),
        ));
        is_metadata.insert(rxid, false);
        for m in 0..4u32 {
            let mxid = next_xid;
            next_xid += 1;
            let req = if m % 2 == 0 {
                encode_getattr(mxid, &root)
            } else {
                encode_lookup(mxid, &root, b"README.md")
            };
            encoded.push((mxid, req));
            is_metadata.insert(mxid, true);
        }
    }

    let stream = TcpStream::connect(server.local_addr()).unwrap();
    stream.set_nodelay(true).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    let mut writer_stream = stream.try_clone().unwrap();
    let mut reader_stream = stream;

    let sent_at = Arc::new(Mutex::new(HashMap::with_capacity(total_calls as usize)));
    let sent_at_writer = Arc::clone(&sent_at);

    let wall_start = std::time::Instant::now();
    let sender = thread::spawn(move || {
        for (xid, req) in encoded {
            let now = std::time::Instant::now();
            sent_at_writer.lock().unwrap().insert(xid, now);
            write_record(&mut writer_stream, &req).unwrap();
        }
    });

    let mut records = Records::new();
    let mut meta_latencies = Vec::with_capacity((batches * 4) as usize);
    for _ in 0..total_calls {
        let reply = records.read(&mut reader_stream).unwrap().unwrap();
        let done = std::time::Instant::now();
        let (xid, status, _) = decode_reply(&reply);
        assert_eq!(status, OK);
        if is_metadata[&xid] {
            let started = sent_at.lock().unwrap().remove(&xid).unwrap();
            meta_latencies.push(done.saturating_duration_since(started).as_micros());
        }
    }
    let wall_elapsed = wall_start.elapsed();
    sender.join().unwrap();

    meta_latencies.sort_unstable();
    let pct = |p: usize| -> u128 {
        let idx = ((meta_latencies.len() - 1) * p) / 100;
        meta_latencies[idx]
    };

    drop(reader_stream);
    let released = server.stop();
    assert_eq!(released.retained, 0);
    let (_, outstanding) = rig.stop(released);
    assert_eq!(outstanding, 0);
    fs::remove_dir_all(base).unwrap();

    BenchStats {
        meta_p50_us: pct(50),
        meta_p95_us: pct(95),
        meta_p99_us: pct(99),
        total_ms: wall_elapsed.as_millis(),
        rps: total_calls as f64 / wall_elapsed.as_secs_f64(),
    }
}

#[test]
fn metadata_p95_latency_under_concurrent_reads_improves_with_worker_pool() {
    // 1) Realistic 5 ms READ I/O latency: simulates cold Store / disk reads
    //    interleaved with fast GETATTR/LOOKUP on one TCP connection.
    let before = run_mixed_bench(
        "bench-before-5ms",
        Some(1),
        Some(1),
        Duration::from_millis(5),
        20,
    );
    let after = run_mixed_bench("bench-after-5ms", None, None, Duration::from_millis(5), 20);
    eprintln!(
        "[bench 5ms READ] before(serial 1w/1f): meta p50={}us p95={}us p99={}us total={}ms rps={:.1}",
        before.meta_p50_us, before.meta_p95_us, before.meta_p99_us, before.total_ms, before.rps
    );
    eprintln!(
        "[bench 5ms READ] after (pool default): meta p50={}us p95={}us p99={}us total={}ms rps={:.1}",
        after.meta_p50_us, after.meta_p95_us, after.meta_p99_us, after.total_ms, after.rps
    );
    assert!(
        after.meta_p95_us < before.meta_p95_us,
        "expected worker pool to reduce metadata p95 latency: before={}us after={}us",
        before.meta_p95_us,
        after.meta_p95_us
    );
    assert!(
        after.rps > before.rps,
        "expected worker pool to increase single-connection throughput: before={:.1} after={:.1}",
        before.rps,
        after.rps
    );
}
