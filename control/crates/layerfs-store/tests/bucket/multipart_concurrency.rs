//! Concurrent S3 multipart upload tests against a local mock S3 server:
//! concurrent part PUT overlap, strict 1-based PartNumber ordering in
//! CompleteMultipartUpload, failure and Stop cancellation with join-before-abort
//! and PartsLeft reporting, exact cross-thread Progress byte aggregation, and
//! a latency-injected sequential vs 4-way concurrent throughput benchmark.
use layerfs_home::reply::events::Stop;
use layerfs_store::backup::bucket::progress::{self, Progress};
use layerfs_store::backup::bucket::{Credentials, Driver, Metadata, RemoteError};
use layerfs_store::backup::providers::s3;
use layerfs_store::backup::s3_api::{S3Client, S3Config, DEFAULT_MAX_CONCURRENCY, MIN_PART};
use std::collections::{BTreeMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

const MIB: u64 = 1024 * 1024;
static NEXT_FILE: AtomicU64 = AtomicU64::new(0);

fn pattern_bytes(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| ((i as u64).wrapping_mul(131).wrapping_add(17) ^ ((i as u64) >> 13)) as u8)
        .collect()
}

fn temp_file(tag: &str, data: &[u8]) -> PathBuf {
    let n = NEXT_FILE.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!(
        "layerfs-multipart-conc-{tag}-{}-{n}",
        std::process::id()
    ));
    std::fs::write(&path, data).unwrap();
    path
}

fn s3_client(endpoint: &str, part_size: u64, max_concurrency: usize) -> S3Client {
    S3Client::new(S3Config {
        endpoint: endpoint.to_owned(),
        bucket: "layerfs-test".to_owned(),
        prefix: String::new(),
        region: "us-east-1".to_owned(),
        credentials: Credentials {
            access_key: "test-key".to_owned(),
            secret_key: "test-secret".to_owned(),
        },
        connect_timeout: Duration::from_secs(5),
        io_timeout: Duration::from_secs(10),
        part_size,
        max_concurrency,
        limits: s3::limits(),
    })
    .unwrap()
}

#[derive(Clone)]
struct MockBehavior {
    /// Wait until at least this many part PUTs are simultaneously in flight (bounded wait).
    wait_for_overlap: usize,
    /// Optional fixed latency per part PUT (for benchmark or in-flight overlap).
    part_delay: Duration,
    /// Part number to fail with HTTP 500.
    fail_part: Option<u64>,
    /// Delay applied to non-failing in-flight parts when `fail_part` is set.
    survivor_delay: Duration,
    /// Whether `DELETE ?uploadId=...` should fail with HTTP 500.
    fail_abort: bool,
    /// Optional stop handle to trigger once `wait_for_overlap` parts are in flight.
    trigger_stop_on_overlap: Option<Stop>,
    /// Whether to retain full part payloads for byte-for-byte verification.
    store_bodies: bool,
}

impl Default for MockBehavior {
    fn default() -> Self {
        Self {
            wait_for_overlap: 0,
            part_delay: Duration::ZERO,
            fail_part: None,
            survivor_delay: Duration::ZERO,
            fail_abort: false,
            trigger_stop_on_overlap: None,
            store_bodies: false,
        }
    }
}

#[derive(Default)]
struct MockState {
    in_flight_parts: AtomicUsize,
    max_in_flight_parts: AtomicUsize,
    overlap_lock: Mutex<usize>,
    overlap_cv: Condvar,
    received_parts: Mutex<BTreeMap<u64, Vec<u8>>>,
    seen_part_numbers: Mutex<Vec<u64>>,
    complete_xml: Mutex<Option<String>>,
    abort_called: AtomicBool,
    in_flight_at_abort: AtomicUsize,
}

struct MockServer {
    endpoint: String,
    state: Arc<MockState>,
    shutdown: Arc<AtomicBool>,
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
    }
}

fn start_mock_server(behavior: MockBehavior) -> MockServer {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let state = Arc::new(MockState::default());
    let shutdown = Arc::new(AtomicBool::new(false));
    let state_accept = Arc::clone(&state);
    let shutdown_accept = Arc::clone(&shutdown);
    thread::spawn(move || {
        for stream in listener.incoming() {
            if shutdown_accept.load(Ordering::Acquire) {
                return;
            }
            let Ok(stream) = stream else { return };
            let state = Arc::clone(&state_accept);
            let behavior = behavior.clone();
            thread::spawn(move || handle_connection(stream, &state, &behavior));
        }
    });
    MockServer {
        endpoint,
        state,
        shutdown,
    }
}

fn parse_part_number(target: &str) -> Option<u64> {
    let (_, query) = target.split_once('?')?;
    for pair in query.split('&') {
        if let Some(val) = pair.strip_prefix("partNumber=") {
            return val.parse().ok();
        }
    }
    None
}

fn handle_connection(stream: TcpStream, state: &MockState, behavior: &MockBehavior) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(15)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(15)));
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut out = stream;
    loop {
        let mut head = String::new();
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                return;
            }
            let end = line == "\r\n";
            head.push_str(&line);
            if end {
                break;
            }
        }
        let first_line = head.lines().next().unwrap_or_default().to_owned();
        let mut words = first_line.split_whitespace();
        let method = words.next().unwrap_or_default();
        let target = words.next().unwrap_or_default();
        let content_length: u64 = head
            .lines()
            .find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.eq_ignore_ascii_case("content-length")
                    .then(|| v.trim().parse::<u64>().ok())
                    .flatten()
            })
            .unwrap_or(0);

        if method == "POST" && target.contains("uploads=") && !target.contains("uploadId=") {
            let _ = std::io::copy(
                &mut (&mut reader).take(content_length),
                &mut std::io::sink(),
            );
            let xml = "<InitiateMultipartUploadResult><UploadId>u1</UploadId></InitiateMultipartUploadResult>";
            let reply = format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n{xml}",
                xml.len()
            );
            if out.write_all(reply.as_bytes()).is_err() {
                return;
            }
            continue;
        }

        if method == "PUT" && target.contains("partNumber=") {
            let part_number = parse_part_number(target).unwrap();
            let now = state.in_flight_parts.fetch_add(1, Ordering::AcqRel) + 1;
            state.max_in_flight_parts.fetch_max(now, Ordering::AcqRel);
            {
                let mut peak = state.overlap_lock.lock().unwrap();
                if now > *peak {
                    *peak = now;
                }
                state.overlap_cv.notify_all();
            }
            state.seen_part_numbers.lock().unwrap().push(part_number);

            let mut body_buf = Vec::new();
            let read_res = if behavior.store_bodies {
                body_buf.reserve(content_length as usize);
                (&mut reader)
                    .take(content_length)
                    .read_to_end(&mut body_buf)
                    .map(|n| n as u64)
            } else {
                std::io::copy(
                    &mut (&mut reader).take(content_length),
                    &mut std::io::sink(),
                )
            };

            if behavior.wait_for_overlap > 0 {
                let deadline = Instant::now() + Duration::from_secs(5);
                let mut peak = state.overlap_lock.lock().unwrap();
                while *peak < behavior.wait_for_overlap {
                    let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                        break;
                    };
                    let (guard, _) = state.overlap_cv.wait_timeout(peak, rem).unwrap();
                    peak = guard;
                }
                if let Some(stop) = &behavior.trigger_stop_on_overlap {
                    stop.request();
                }
            }

            if !behavior.part_delay.is_zero() {
                thread::sleep(behavior.part_delay);
            }

            let is_failed = behavior.fail_part == Some(part_number);
            if !is_failed && !behavior.survivor_delay.is_zero() {
                thread::sleep(behavior.survivor_delay);
            }

            if read_res.is_ok() && behavior.store_bodies && !is_failed {
                state
                    .received_parts
                    .lock()
                    .unwrap()
                    .insert(part_number, body_buf);
            }

            let reply = if is_failed {
                let xml = "<Error><Code>InjectedPartFail</Code></Error>";
                format!(
                    "HTTP/1.1 500 Internal Server Error\r\ncontent-length: {}\r\n\r\n{xml}",
                    xml.len()
                )
            } else {
                format!(
                    "HTTP/1.1 200 OK\r\netag: \"etag-part-{part_number}\"\r\ncontent-length: 0\r\n\r\n"
                )
            };
            let write_ok = out.write_all(reply.as_bytes()).is_ok();
            state.in_flight_parts.fetch_sub(1, Ordering::AcqRel);
            if !write_ok {
                return;
            }
            continue;
        }

        if method == "POST" && target.contains("uploadId=") {
            let mut body = vec![0u8; content_length as usize];
            if reader.read_exact(&mut body).is_err() {
                return;
            }
            *state.complete_xml.lock().unwrap() = Some(String::from_utf8(body).unwrap());
            let xml = "<CompleteMultipartUploadResult></CompleteMultipartUploadResult>";
            let reply = format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n{xml}",
                xml.len()
            );
            if out.write_all(reply.as_bytes()).is_err() {
                return;
            }
            continue;
        }

        if method == "DELETE" && target.contains("uploadId=") {
            let _ = std::io::copy(
                &mut (&mut reader).take(content_length),
                &mut std::io::sink(),
            );
            state.in_flight_at_abort.store(
                state.in_flight_parts.load(Ordering::Acquire),
                Ordering::Release,
            );
            state.abort_called.store(true, Ordering::Release);
            let reply = if behavior.fail_abort {
                let xml = "<Error><Code>AbortFailed</Code></Error>";
                format!(
                    "HTTP/1.1 500 Internal Server Error\r\ncontent-length: {}\r\n\r\n{xml}",
                    xml.len()
                )
            } else {
                "HTTP/1.1 204 No Content\r\ncontent-length: 0\r\n\r\n".to_owned()
            };
            if out.write_all(reply.as_bytes()).is_err() {
                return;
            }
            continue;
        }

        return;
    }
}

#[test]
fn concurrent_multipart_overlaps_puts_and_completes_in_part_order() {
    let data = pattern_bytes((5 * MIN_PART + MIB) as usize);
    let path = temp_file("overlap", &data);

    // 4-way concurrent upload (6 parts total: 5 x 5 MiB + 1 x 1 MiB)
    let server = start_mock_server(MockBehavior {
        wait_for_overlap: DEFAULT_MAX_CONCURRENCY,
        store_bodies: true,
        ..Default::default()
    });
    let client = s3_client(&server.endpoint, MIN_PART, DEFAULT_MAX_CONCURRENCY);
    client
        .upload_file("backup.sqlite", &path, None, &Metadata::new())
        .unwrap();

    assert_eq!(
        server.state.max_in_flight_parts.load(Ordering::Acquire),
        DEFAULT_MAX_CONCURRENCY,
        "expected 4 concurrent part PUT requests in flight"
    );

    let mut expected_xml = String::from("<CompleteMultipartUpload>");
    let parts = server.state.received_parts.lock().unwrap();
    assert_eq!(parts.len(), 6);
    for part_num in 1..=6u64 {
        let start = ((part_num - 1) * MIN_PART) as usize;
        let end = (start + MIN_PART as usize).min(data.len());
        assert_eq!(parts.get(&part_num).unwrap().as_slice(), &data[start..end]);
        expected_xml.push_str(&format!(
            "<Part><PartNumber>{part_num}</PartNumber><ETag>\"etag-part-{part_num}\"</ETag></Part>"
        ));
    }
    expected_xml.push_str("</CompleteMultipartUpload>");
    assert_eq!(
        server.state.complete_xml.lock().unwrap().as_deref(),
        Some(expected_xml.as_str())
    );

    // Verify max_concurrency = 1 executes strictly sequentially with identical completion XML
    let seq_server = start_mock_server(MockBehavior {
        store_bodies: false,
        ..Default::default()
    });
    let seq_client = s3_client(&seq_server.endpoint, MIN_PART, 1);
    seq_client
        .upload_file("backup.sqlite", &path, None, &Metadata::new())
        .unwrap();
    assert_eq!(
        seq_server.state.max_in_flight_parts.load(Ordering::Acquire),
        1
    );
    assert_eq!(
        seq_server.state.complete_xml.lock().unwrap().as_deref(),
        Some(expected_xml.as_str())
    );

    let _ = std::fs::remove_file(&path);
}

#[test]
fn part_failure_stops_new_parts_waits_for_in_flight_before_abort_and_reports_parts_left() {
    // 8 parts total (7 x 5 MiB + 1 x 1 MiB); with concurrency 4, parts 1..=4 overlap.
    let data = vec![0x5Au8; (7 * MIN_PART + MIB) as usize];
    let path = temp_file("fail-part", &data);

    // Case 1: abort succeeds -> returns root cause Refused
    let server = start_mock_server(MockBehavior {
        wait_for_overlap: DEFAULT_MAX_CONCURRENCY,
        fail_part: Some(2),
        survivor_delay: Duration::from_millis(120),
        fail_abort: false,
        ..Default::default()
    });
    let client = s3_client(&server.endpoint, MIN_PART, DEFAULT_MAX_CONCURRENCY);
    let err = client
        .upload_file("backup.sqlite", &path, None, &Metadata::new())
        .unwrap_err();
    assert!(
        matches!(
            &err,
            RemoteError::Refused { status: 500, code } if code == "InjectedPartFail"
        ),
        "unexpected error: {err:?}"
    );
    assert!(server.state.abort_called.load(Ordering::Acquire));
    assert_eq!(
        server.state.in_flight_at_abort.load(Ordering::Acquire),
        0,
        "all in-flight workers must finish before DELETE ?uploadId=... is sent"
    );
    assert!(server.state.complete_xml.lock().unwrap().is_none());
    let seen = server.state.seen_part_numbers.lock().unwrap().clone();
    assert!(
        seen.len() <= DEFAULT_MAX_CONCURRENCY && seen.iter().all(|&p| p <= 4),
        "remaining parts should not be started after part 2 failed: {seen:?}"
    );

    // Case 2: abort also fails -> returns RemoteError::PartsLeft
    let server2 = start_mock_server(MockBehavior {
        wait_for_overlap: DEFAULT_MAX_CONCURRENCY,
        fail_part: Some(2),
        survivor_delay: Duration::from_millis(120),
        fail_abort: true,
        ..Default::default()
    });
    let client2 = s3_client(&server2.endpoint, MIN_PART, DEFAULT_MAX_CONCURRENCY);
    let err2 = client2
        .upload_file("backup.sqlite", &path, None, &Metadata::new())
        .unwrap_err();
    match &err2 {
        RemoteError::PartsLeft {
            cause,
            upload,
            abort,
        } => {
            assert_eq!(upload, "u1");
            assert!(
                matches!(
                    cause.as_ref(),
                    RemoteError::Refused { status: 500, code } if code == "InjectedPartFail"
                ),
                "unexpected cause: {cause:?}"
            );
            assert!(
                matches!(
                    abort.as_ref(),
                    RemoteError::Refused { status: 500, code } if code == "AbortFailed"
                ),
                "unexpected abort error: {abort:?}"
            );
        }
        other => panic!("expected RemoteError::PartsLeft, got {other:?}"),
    }
    assert_eq!(
        server2.state.in_flight_at_abort.load(Ordering::Acquire),
        0,
        "all in-flight workers must finish before DELETE ?uploadId=... is sent"
    );
    let seen2 = server2.state.seen_part_numbers.lock().unwrap().clone();
    assert!(
        seen2.len() <= DEFAULT_MAX_CONCURRENCY && seen2.iter().all(|&p| p <= 4),
        "remaining parts should not be started after part 2 failed: {seen2:?}"
    );

    let _ = std::fs::remove_file(&path);
}

#[test]
fn stop_signal_stops_new_parts_and_waits_for_in_flight_before_abort() {
    let data = vec![0x3Cu8; (7 * MIN_PART + MIB) as usize];
    let path = temp_file("stop-conc", &data);
    let stop = Stop::new();

    let server = start_mock_server(MockBehavior {
        wait_for_overlap: DEFAULT_MAX_CONCURRENCY,
        survivor_delay: Duration::from_millis(100),
        trigger_stop_on_overlap: Some(stop.clone()),
        ..Default::default()
    });
    let client = s3_client(&server.endpoint, MIN_PART, DEFAULT_MAX_CONCURRENCY);

    struct NoopProgress;
    impl Progress for NoopProgress {
        fn begin(&self, _: &'static str, _: Option<u64>) {}
        fn add(&self, _: u64) {}
        fn pieces(&self, _: u64, _: u64) {}
    }

    let err = progress::observe_stoppable(Arc::new(NoopProgress), stop, || {
        client.upload_file("backup.sqlite", &path, None, &Metadata::new())
    })
    .unwrap_err();
    assert!(matches!(err, RemoteError::Stopped), "unexpected: {err:?}");
    assert!(server.state.abort_called.load(Ordering::Acquire));
    assert_eq!(
        server.state.in_flight_at_abort.load(Ordering::Acquire),
        0,
        "all in-flight workers must finish before DELETE ?uploadId=... is sent"
    );
    assert!(server.state.complete_xml.lock().unwrap().is_none());
    let seen = server.state.seen_part_numbers.lock().unwrap().clone();
    assert!(
        seen.len() <= DEFAULT_MAX_CONCURRENCY,
        "remaining parts should not start after stop: {seen:?}"
    );

    let _ = std::fs::remove_file(&path);
}

#[test]
fn progress_reports_exact_total_bytes_across_all_workers() {
    let total_len = 5 * MIN_PART + 123_456;
    let data = vec![0xA5u8; total_len as usize];
    let path = temp_file("progress", &data);

    struct CountingProgress {
        bytes: AtomicU64,
        threads: Mutex<HashSet<ThreadId>>,
    }
    impl Progress for CountingProgress {
        fn begin(&self, _: &'static str, _: Option<u64>) {}
        fn add(&self, bytes: u64) {
            self.bytes.fetch_add(bytes, Ordering::Relaxed);
            self.threads.lock().unwrap().insert(thread::current().id());
        }
        fn pieces(&self, _: u64, _: u64) {}
    }

    let observer = Arc::new(CountingProgress {
        bytes: AtomicU64::new(0),
        threads: Mutex::new(HashSet::new()),
    });

    let server = start_mock_server(MockBehavior {
        wait_for_overlap: DEFAULT_MAX_CONCURRENCY,
        ..Default::default()
    });
    let client = s3_client(&server.endpoint, MIN_PART, DEFAULT_MAX_CONCURRENCY);
    progress::observe(observer.clone(), || {
        client
            .upload_file("backup.sqlite", &path, None, &Metadata::new())
            .unwrap();
    });

    assert_eq!(observer.bytes.load(Ordering::Acquire), total_len);
    assert!(
        observer.threads.lock().unwrap().len() >= 2,
        "expected progress reports from multiple worker threads"
    );

    let _ = std::fs::remove_file(&path);
}

#[test]
fn latency_injected_benchmark_sequential_vs_concurrent() {
    // 8 parts (7 x 5 MiB + 1 x 1 MiB = 36 MiB) with 120 ms per-part latency
    let total_bytes = 7 * MIN_PART + MIB;
    let data = vec![0x11u8; total_bytes as usize];
    let path = temp_file("bench", &data);
    let latency = Duration::from_millis(120);

    let seq_server = start_mock_server(MockBehavior {
        part_delay: latency,
        ..Default::default()
    });
    let seq_client = s3_client(&seq_server.endpoint, MIN_PART, 1);
    let t0 = Instant::now();
    seq_client
        .upload_file("bench.sqlite", &path, None, &Metadata::new())
        .unwrap();
    let seq_elapsed = t0.elapsed();

    let conc_server = start_mock_server(MockBehavior {
        part_delay: latency,
        ..Default::default()
    });
    let conc_client = s3_client(&conc_server.endpoint, MIN_PART, DEFAULT_MAX_CONCURRENCY);
    let t1 = Instant::now();
    conc_client
        .upload_file("bench.sqlite", &path, None, &Metadata::new())
        .unwrap();
    let conc_elapsed = t1.elapsed();

    let mib = total_bytes as f64 / MIB as f64;
    let seq_mib_s = mib / seq_elapsed.as_secs_f64();
    let conc_mib_s = mib / conc_elapsed.as_secs_f64();
    let speedup = seq_elapsed.as_secs_f64() / conc_elapsed.as_secs_f64();
    eprintln!(
        "multipart benchmark ({mib:.1} MiB, 8 parts, {} ms/part latency): \
         sequential (concurrency=1) = {:.1} ms ({seq_mib_s:.1} MiB/s), \
         concurrent (concurrency=4) = {:.1} ms ({conc_mib_s:.1} MiB/s), \
         speedup = {speedup:.2}x",
        latency.as_millis(),
        seq_elapsed.as_secs_f64() * 1000.0,
        conc_elapsed.as_secs_f64() * 1000.0,
    );

    assert_eq!(
        seq_server.state.max_in_flight_parts.load(Ordering::Acquire),
        1
    );
    assert_eq!(
        conc_server
            .state
            .max_in_flight_parts
            .load(Ordering::Acquire),
        DEFAULT_MAX_CONCURRENCY
    );
    assert!(
        speedup > 1.8,
        "expected concurrent upload to be significantly faster than sequential (speedup={speedup:.2}x)"
    );

    let _ = std::fs::remove_file(&path);
}
