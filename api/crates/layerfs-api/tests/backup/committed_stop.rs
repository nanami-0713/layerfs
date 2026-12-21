//! Post-upload cooperative stop on `backup.create` settles through
//! `ended::create_committed_stopped`: it persists the committed `StoreLink`
//! (`file`, `heads`, `last.op`, `last.bytes`, `last.sha256`) with no `attempt`
//! or `sending`, drops active `op`, writes `last_op { outcome: "stopped" }`,
//! records `BackupStaged` in `leftovers` when unstaging fails, and lets an
//! immediate in-place `backup.restore` pass `replaceable()` without `Conflict`.
use layerfs_api::home::{self, paths, read_record, write_record};
use layerfs_home::names::HOST_MACHINE;
use layerfs_home::reply::events::Stop;
use layerfs_protocol::sdk::{hex, SdkRefusal, SdkValue};
use layerfs_store::admin::record::store::StoreRecord;
use layerfs_store::backup::copy as remote;
use layerfs_store::backup::jobs::restore::install;
use layerfs_store::Related;
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

static NEXT: AtomicUsize = AtomicUsize::new(0);

fn tempdir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "layerfs-backup-committed-stop-{tag}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    dir
}

fn t(s: &str) -> SdkValue {
    SdkValue::text(s)
}

type StoredObjects = HashMap<String, (Vec<u8>, Vec<(String, String)>)>;

/// A local fake S3 server that stores uploaded objects in memory and invokes an
/// optional hook right before replying to the post-PUT stale-piece `HEAD`
/// (`*.piece-000000`) on a specific PUT count.
struct FakePostUploadS3 {
    endpoint: String,
    addr: std::net::SocketAddr,
    puts: Arc<AtomicUsize>,
    objects: Arc<Mutex<StoredObjects>>,
    done: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl FakePostUploadS3 {
    fn start(
        stop_on_put: usize,
        stop_flag: Arc<AtomicBool>,
        break_unstage_path: Option<PathBuf>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let endpoint = format!("http://{addr}");
        let puts = Arc::new(AtomicUsize::new(0));
        let objects: Arc<Mutex<StoredObjects>> = Arc::new(Mutex::new(HashMap::new()));
        let done = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&done);
        let put_count = Arc::clone(&puts);
        let store_objects = Arc::clone(&objects);

        let thread = std::thread::spawn(move || {
            while !flag.load(Ordering::Acquire) {
                let Ok((mut stream, _)) = listener.accept() else {
                    break;
                };
                if flag.load(Ordering::Acquire) {
                    break;
                }
                let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut head = String::new();
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                        break;
                    }
                    head.push_str(&line);
                }
                let req = head.lines().next().unwrap_or("");
                let mut parts = req.split_ascii_whitespace();
                let method = parts.next().unwrap_or("");
                let target = parts.next().unwrap_or("/");
                let (key, query) = target.split_once('?').unwrap_or((target, ""));
                let mut len: u64 = 0;
                let mut expect_continue = false;
                let mut meta = Vec::new();
                for line in head.lines().skip(1) {
                    if let Some((name, val)) = line.split_once(':') {
                        let lower = name.trim().to_ascii_lowercase();
                        let val = val.trim();
                        if lower == "content-length" {
                            len = val.parse().unwrap_or(0);
                        } else if lower == "expect" && val.eq_ignore_ascii_case("100-continue") {
                            expect_continue = true;
                        } else if lower.starts_with("x-amz-meta-") {
                            meta.push((lower, val.to_owned()));
                        }
                    }
                }
                if expect_continue {
                    let _ = stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n");
                }
                let mut body = Vec::new();
                let _ = std::io::copy(&mut reader.take(len), &mut body);

                if method == "PUT" {
                    store_objects
                        .lock()
                        .unwrap()
                        .insert(key.to_owned(), (body, meta));
                    put_count.fetch_add(1, Ordering::SeqCst);
                    let _ = stream.write_all(
                        b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\netag: \"e\"\r\nconnection: close\r\n\r\n",
                    );
                } else if method == "HEAD" {
                    // `pieces::upload_announced` checks for stale `.piece-000000`
                    // right after the whole-file PUT succeeds. Raising stop here
                    // lets `upload_announced` finish cleanly and causes
                    // `ended::finished_stoppable` to return `Stopped`.
                    if key.ends_with(".piece-000000")
                        && put_count.load(Ordering::SeqCst) == stop_on_put
                    {
                        if let Some(staged) = &break_unstage_path {
                            let _ = std::fs::remove_file(staged);
                            let _ = std::fs::create_dir(staged);
                        }
                        stop_flag.store(true, Ordering::Release);
                    }
                    let stored = store_objects.lock().unwrap().get(key).cloned();
                    match stored {
                        Some((bytes, saved_meta)) => {
                            let mut headers = format!(
                                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\netag: \"e\"\r\naccept-ranges: bytes\r\n",
                                bytes.len()
                            );
                            for (k, v) in saved_meta {
                                headers.push_str(&format!("{k}: {v}\r\n"));
                            }
                            headers.push_str("connection: close\r\n\r\n");
                            let _ = stream.write_all(headers.as_bytes());
                        }
                        None => {
                            let _ = stream.write_all(
                                b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                            );
                        }
                    }
                } else if method == "GET" && query.contains("list-type=2") {
                    let xml =
                        "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>";
                    let reply = format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{xml}",
                        xml.len()
                    );
                    let _ = stream.write_all(reply.as_bytes());
                } else {
                    let _ = stream.write_all(
                        b"HTTP/1.1 405 Method Not Allowed\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                    );
                }
            }
        });
        Self {
            endpoint,
            addr,
            puts,
            objects,
            done,
            thread: Some(thread),
        }
    }

    fn uploaded_meta(&self, key: &str) -> (usize, String, String) {
        let guard = self.objects.lock().unwrap();
        let (bytes, meta) = guard
            .get(key)
            .unwrap_or_else(|| panic!("object {key} not uploaded"));
        let sha256 = meta
            .iter()
            .find(|(k, _)| k == "x-amz-meta-layerfs-sha256")
            .map(|(_, v)| v.clone())
            .expect("x-amz-meta-layerfs-sha256");
        let heads = meta
            .iter()
            .find(|(k, _)| k == "x-amz-meta-layerfs-heads")
            .map(|(_, v)| v.clone())
            .expect("x-amz-meta-layerfs-heads");
        (bytes.len(), sha256, heads)
    }
}

impl Drop for FakePostUploadS3 {
    fn drop(&mut self) {
        self.done.store(true, Ordering::Release);
        let _ = std::net::TcpStream::connect_timeout(&self.addr, Duration::from_secs(1));
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn connect_bucket(home: &Path, endpoint: &str) {
    write_record(
        &paths::bucket_record(home, "b1"),
        &SdkValue::map([
            ("name", t("b1")),
            ("provider", t("minio")),
            ("endpoint", t(endpoint)),
            ("bucket", t("bucket")),
            ("prefix", t("prefix")),
            ("region", t("us-east-1")),
            ("access_key", t("k")),
        ]),
    )
    .unwrap();
    layerfs_api::home::secrets::save_secret(
        home,
        "bucket",
        "b1",
        &SdkValue::map([("secret", t("s3cret"))]),
    )
    .unwrap();
}

fn api_call(home: &Path, name: &str, args: &[(&str, SdkValue)]) -> Result<SdkValue, SdkRefusal> {
    let map = SdkValue::Map(
        args.iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect(),
    );
    layerfs_api::call(Some(crate::root::root_of(home)), name, map, &mut |_| {})
}

fn idle(_home: &Path, _store: &str) -> Result<(), SdkRefusal> {
    Ok(())
}

#[test]
fn backup_create_post_upload_stop_persists_committed_link_and_allows_inplace_restore() {
    let home = tempdir("persist-home");
    let src1 = tempdir("persist-src1");
    let src2 = tempdir("persist-src2");
    home::open(&home).unwrap();
    std::fs::write(src1.join("a.txt"), b"first backup\n").unwrap();
    std::fs::write(src2.join("b.txt"), b"second backup\n").unwrap();

    api_call(&home, "store.create", &[("name", t("shop"))]).unwrap();
    api_call(
        &home,
        "project.init",
        &[
            ("project", t("shop/api")),
            ("folder", t(&src1.display().to_string())),
        ],
    )
    .unwrap();

    let stop = Stop::new();
    let s3 = FakePostUploadS3::start(2, stop.share(), None);
    connect_bucket(&home, &s3.endpoint);

    // First backup succeeds and populates a pre-upload link.
    let first = api_call(
        &home,
        "backup.create",
        &[
            ("store", t("shop")),
            ("bucket", t("b1")),
            ("detail", SdkValue::Bool(true)),
        ],
    )
    .unwrap();
    let first_sha = first.get_text("sha256").expect("first sha256").to_owned();
    let first_heads = first
        .get_text("heads_sha256")
        .expect("first heads_sha256")
        .to_owned();

    // Mutate Store so the second backup has new heads and new bytes.
    api_call(
        &home,
        "project.init",
        &[
            ("project", t("shop/extra")),
            ("folder", t(&src2.display().to_string())),
        ],
    )
    .unwrap();

    // Second backup commits its upload and then hits Stop at finished_stoppable().
    let refusal = layerfs_api::call_with_stop(
        Some(crate::root::root_of(&home)),
        "backup.create",
        SdkValue::map([("store", t("shop")), ("bucket", t("b1"))]),
        &mut |_| {},
        &stop,
    )
    .expect_err("post-upload stop must return Stopped");

    assert_eq!(refusal.code, "Stopped", "{refusal:?}");
    assert_eq!(refusal.detail.get_text("phase"), Some("upload"), "{refusal:?}");
    assert_eq!(
        refusal.detail.get("committed"),
        Some(&SdkValue::Bool(true)),
        "{refusal:?}"
    );
    assert_eq!(
        refusal.detail.get_text("where"),
        Some(HOST_MACHINE),
        "{refusal:?}"
    );
    assert!(refusal.detail.get("settle").is_none(), "{refusal:?}");
    assert_eq!(s3.puts.load(Ordering::SeqCst), 2);

    let (uploaded_bytes, uploaded_sha, uploaded_heads) =
        s3.uploaded_meta("/bucket/prefix/shop/store.sqlite");
    assert_ne!(uploaded_sha, first_sha);
    assert_ne!(uploaded_heads, first_heads);

    // Verify record.json persisted the committed StoreLink and last_op { outcome: "stopped" }.
    let record = read_record(&paths::store_record(&home, "shop"))
        .unwrap()
        .expect("store record");
    assert!(record.get("op").is_none(), "op must be dropped: {record:?}");
    let last_op = record.get("last_op").expect("last_op must be written");
    assert_eq!(last_op.get_text("name"), Some("backup.create"), "{last_op:?}");
    assert_eq!(last_op.get_text("outcome"), Some("stopped"), "{last_op:?}");
    assert_eq!(last_op.get_text("phase"), Some("upload"), "{last_op:?}");

    let link = record
        .get("backups")
        .and_then(|b| b.get("b1"))
        .expect("backups.b1 must exist");
    assert_eq!(link.get_text("file"), Some("shop"), "{link:?}");
    assert_eq!(
        link.get_text("heads"),
        Some(uploaded_heads.as_str()),
        "{link:?}"
    );
    assert!(
        link.get("attempt").is_none(),
        "committed post-upload stop must not write attempt: {link:?}"
    );
    assert!(
        link.get("sending").is_none(),
        "committed post-upload stop must not keep sending: {link:?}"
    );
    let last = link.get("last").expect("link.last must exist");
    assert_eq!(last.get_text("op"), Some("create"), "{last:?}");
    assert_eq!(
        last.get_int("bytes"),
        Some(uploaded_bytes as i64),
        "{last:?}"
    );
    assert_eq!(
        last.get_text("sha256"),
        Some(uploaded_sha.as_str()),
        "{last:?}"
    );
    assert!(
        record
            .get("leftovers")
            .is_none_or(|v| matches!(v, SdkValue::List(items) if items.is_empty())),
        "no leftovers expected when unstage succeeded: {record:?}"
    );

    // Live Store heads match the persisted link, and in-place restore install
    // passes `replaceable()` without returning `Conflict`.
    let live_heads = hex(&remote::heads(&paths::store_file(&home, "shop")).unwrap());
    assert_eq!(live_heads, uploaded_heads);
    let existing = StoreRecord::of(&home, "shop").unwrap();
    let staging = tempdir("restore-staging");
    let staged = staging.join("store.sqlite");
    std::fs::copy(paths::store_file(&home, "shop"), &staged).unwrap();
    {
        let _home_lock = layerfs_home::lock::home::take(&home).unwrap();
        let related = Related {
            store_idle: idle,
            store_idle_except: None,
            can_remove_project: idle,
        };
        install(
            &home,
            "shop",
            "b1",
            Some(&existing),
            &existing,
            &staged,
            related,
        )
        .expect("in-place restore install must pass replaceable() without Conflict");
    }

    // Follow-up backup.create still runs (because last_op names backup.create),
    // returns outcome "created", and clears last_op.
    let again = api_call(
        &home,
        "backup.create",
        &[
            ("store", t("shop")),
            ("bucket", t("b1")),
            ("detail", SdkValue::Bool(true)),
        ],
    )
    .unwrap();
    assert_eq!(again.get_text("outcome"), Some("created"), "{again:?}");
    let after = read_record(&paths::store_record(&home, "shop"))
        .unwrap()
        .unwrap();
    assert!(after.get("last_op").is_none(), "{after:?}");

    let _ = std::fs::remove_dir_all(&staging);
    let _ = std::fs::remove_dir_all(&src1);
    let _ = std::fs::remove_dir_all(&src2);
    let _ = std::fs::remove_dir_all(&home);
}

#[test]
fn backup_create_post_upload_stop_records_backup_staged_when_unstage_fails() {
    let home = tempdir("leftover-home");
    let src = tempdir("leftover-src");
    home::open(&home).unwrap();
    std::fs::write(src.join("a.txt"), b"unstage fails\n").unwrap();

    api_call(&home, "store.create", &[("name", t("shop"))]).unwrap();
    api_call(
        &home,
        "project.init",
        &[
            ("project", t("shop/api")),
            ("folder", t(&src.display().to_string())),
        ],
    )
    .unwrap();

    // Host staging path is `<store_file>.backup`. Replacing it with a directory
    // right before the post-PUT HEAD returns makes `StoreStep::Unstage` fail
    // (`EISDIR`) so `staged_left == true`.
    let mut staged_path = paths::store_file(&home, "shop").into_os_string();
    staged_path.push(".backup");
    let staged_path = PathBuf::from(staged_path);

    let stop = Stop::new();
    let s3 = FakePostUploadS3::start(1, stop.share(), Some(staged_path.clone()));
    connect_bucket(&home, &s3.endpoint);

    let refusal = layerfs_api::call_with_stop(
        Some(crate::root::root_of(&home)),
        "backup.create",
        SdkValue::map([("store", t("shop")), ("bucket", t("b1"))]),
        &mut |_| {},
        &stop,
    )
    .expect_err("post-upload stop must return Stopped");

    assert_eq!(refusal.code, "Stopped", "{refusal:?}");
    assert_eq!(
        refusal.detail.get("committed"),
        Some(&SdkValue::Bool(true)),
        "{refusal:?}"
    );
    assert_eq!(
        refusal.detail.get_text("where"),
        Some(HOST_MACHINE),
        "{refusal:?}"
    );
    assert_eq!(s3.puts.load(Ordering::SeqCst), 1);

    let (uploaded_bytes, uploaded_sha, uploaded_heads) =
        s3.uploaded_meta("/bucket/prefix/shop/store.sqlite");

    let record = read_record(&paths::store_record(&home, "shop"))
        .unwrap()
        .expect("store record");
    assert!(record.get("op").is_none(), "{record:?}");
    assert_eq!(
        record.get("last_op").and_then(|v| v.get_text("outcome")),
        Some("stopped"),
        "{record:?}"
    );

    // Committed StoreLink is still persisted.
    let link = record
        .get("backups")
        .and_then(|b| b.get("b1"))
        .expect("backups.b1 must exist");
    assert_eq!(link.get_text("file"), Some("shop"), "{link:?}");
    assert_eq!(
        link.get_text("heads"),
        Some(uploaded_heads.as_str()),
        "{link:?}"
    );
    assert!(link.get("attempt").is_none(), "{link:?}");
    assert!(link.get("sending").is_none(), "{link:?}");
    let last = link.get("last").expect("link.last must exist");
    assert_eq!(last.get_text("op"), Some("create"), "{last:?}");
    assert_eq!(
        last.get_int("bytes"),
        Some(uploaded_bytes as i64),
        "{last:?}"
    );
    assert_eq!(
        last.get_text("sha256"),
        Some(uploaded_sha.as_str()),
        "{last:?}"
    );

    // `BackupStaged` leftover is recorded in `leftovers`.
    let Some(SdkValue::List(leftovers)) = record.get("leftovers") else {
        panic!("expected leftovers list in record: {record:?}");
    };
    assert!(
        leftovers.iter().any(|entry| {
            entry.get_text("kind") == Some("backup_staged")
                && entry.get_text("on") == Some(HOST_MACHINE)
        }),
        "expected backup_staged leftover on {HOST_MACHINE}: {leftovers:?}"
    );

    let _ = std::fs::remove_dir_all(&staged_path);
    let _ = std::fs::remove_dir_all(&src);
    let _ = std::fs::remove_dir_all(&home);
}
