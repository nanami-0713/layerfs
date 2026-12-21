//! The host worker's retained write outcomes: the on-disk store of write
//! outcomes its caller may not know (`machine/<host>/retained/`). The
//! worker writes them ([`keep`]); the doctor reads them ([`retained`]).
use layerfs_home::reply::outcome::{refused, Outcome};
use layerfs_protocol::sdk::{SdkRefusal, SdkValue};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

static KEEP_LOCK: Mutex<()> = Mutex::new(());
static NEXT_PART: AtomicU64 = AtomicU64::new(0);

/// Where the host worker keeps write outcomes its caller may not know:
/// `machine/<host>/retained/<request id>.json`, one file each, never
/// removed by the worker's idle exit, stop, replacement or crash. The user
/// removes a checked record with `rm`; at [`RETAINED_CAP`] the worker
/// removes the oldest `undelivered` ones, never an `uncertain` one.
pub fn retained_dir(home: &Path) -> std::path::PathBuf {
    layerfs_home::disk::paths::machine_dir(home, layerfs_home::names::HOST_MACHINE).join("retained")
}

/// The most kept outcomes. A new one at the cap first removes the oldest
/// `undelivered` records, which only inform; `uncertain` ones are never
/// removed, so when they alone fill the cap a new record is refused
/// `Capacity` (the worker logs that outcome and reports it instead).
pub const RETAINED_CAP: usize = 256;

/// Keeps one write's outcome before its answer is sent (`uncertain`: the
/// engine could not tell whether it committed, with the engine's evidence),
/// or after the answer of a Commit could not be delivered (`undelivered`),
/// keyed by the caller's request id. The record names the call, never its
/// content. It is written whole under a temporary name and linked into
/// place, so a reader never sees part of one and a record is never
/// replaced; like every Normal-profile write it is not synced.
pub fn keep(
    home: &Path,
    request_id: &str,
    kind: &str,
    request: &SdkValue,
    outcome: &Outcome,
) -> Result<(), SdkRefusal> {
    use std::io::Write;
    if request_id.is_empty()
        || request_id.len() > 128
        || !request_id.bytes().all(|byte| byte.is_ascii_alphanumeric())
    {
        return Err(refused("InvalidInput", "an unusable request id"));
    }
    let _guard = KEEP_LOCK.lock().unwrap_or_else(|error| error.into_inner());
    let dir = retained_dir(home);
    layerfs_home::disk::private_dir(&dir)?;
    let path = dir.join(format!("{request_id}.json"));
    if path.exists() {
        return Ok(());
    }
    let kept = records(&dir)?;
    if kept.len() >= RETAINED_CAP {
        make_room(&dir, &kept)?;
    }
    let fields = request.get("fields");
    let field = |name: &str| SdkValue::opt_text(fields.and_then(|f| f.get_text(name)));
    let outcome = match outcome {
        Ok(value) => SdkValue::map([
            ("kind", value.get("kind").cloned().unwrap_or_default()),
            ("head", value.get("head").cloned().unwrap_or_default()),
        ]),
        Err(refusal) => SdkValue::map([
            ("code", SdkValue::text(&refusal.code)),
            ("message", SdkValue::text(&refusal.message)),
            ("detail", refusal.detail.clone()),
        ]),
    };
    let pid = std::process::id();
    let record = SdkValue::map([
        ("request_id", SdkValue::text(request_id)),
        ("kind", SdkValue::text(kind)),
        ("at", SdkValue::Int(layerfs_home::disk::now_ms())),
        ("pid", SdkValue::Int(i64::from(pid))),
        ("method", SdkValue::opt_text(request.get_text("method"))),
        ("store", SdkValue::opt_text(request.get_text("store"))),
        ("project", SdkValue::opt_text(request.get_text("project"))),
        ("branch", field("branch")),
        ("path", field("path")),
        ("outcome", outcome),
    ]);
    let seq = NEXT_PART.fetch_add(1, Ordering::Relaxed);
    let part = dir.join(format!(".{request_id}.{pid}.{seq}.part"));
    let written = layerfs_home::socket::private_file(&part, false)
        .and_then(|mut file| {
            file.set_len(0)?;
            file.write_all(layerfs_home::json::print(&record).as_bytes())
        })
        .and_then(|()| match std::fs::hard_link(&part, &path) {
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
            linked => linked,
        });
    let _ = std::fs::remove_file(&part);
    written.map_err(|error| {
        refused(
            "Failed",
            format!("cannot keep write outcome {}: {error}", path.display()),
        )
    })
}

/// Removes the oldest `undelivered` records so one more fits the cap.
fn make_room(dir: &Path, kept: &[std::path::PathBuf]) -> Result<(), SdkRefusal> {
    let mut undelivered: Vec<(i64, &std::path::PathBuf)> = kept
        .iter()
        .filter_map(|path| {
            let record = layerfs_home::json::parse(&std::fs::read_to_string(path).ok()?).ok()?;
            (record.get_text("kind") == Some("undelivered"))
                .then(|| (record.get_int("at").unwrap_or(0), path))
        })
        .collect();
    let excess = kept.len() + 1 - RETAINED_CAP;
    if undelivered.len() < excess {
        return Err(refused(
            "Capacity",
            format!(
                "{} write outcomes are kept in {}, {} of them uncertain; check their Branches, then remove those records with rm",
                kept.len(),
                dir.display(),
                kept.len() - undelivered.len()
            ),
        ));
    }
    undelivered.sort();
    for (_, path) in undelivered.into_iter().take(excess) {
        remove_if_present(path)?;
    }
    Ok(())
}

fn remove_if_present(path: &Path) -> Result<(), SdkRefusal> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(refused("Failed", format!("{}: {error}", path.display()))),
    }
}

fn records(dir: &Path) -> Result<Vec<std::path::PathBuf>, SdkRefusal> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(refused("Failed", format!("{}: {error}", dir.display()))),
    };
    let mut names: Vec<_> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.extension().is_some_and(|ext| ext == "json")
                && !path
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with('.'))
        })
        .collect();
    names.sort();
    Ok(names)
}

/// The kept write outcomes: how many, and the first `shown` by request id.
pub fn retained(home: &Path, shown: usize) -> Result<(usize, Vec<SdkValue>), SdkRefusal> {
    let names = records(&retained_dir(home))?;
    let records = names
        .iter()
        .take(shown)
        .map(|path| {
            std::fs::read_to_string(path)
                .ok()
                .and_then(|text| layerfs_home::json::parse(&text).ok())
                .unwrap_or_else(|| {
                    SdkValue::map([("file", SdkValue::text(path.display().to_string()))])
                })
        })
        .collect();
    Ok((names.len(), records))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::{Arc, Barrier};

    static NEXT_TEST_DIR: AtomicU64 = AtomicU64::new(0);

    struct TempHome(PathBuf);

    impl TempHome {
        fn new(label: &str) -> Self {
            let seq = NEXT_TEST_DIR.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "layerfs-retained-test-{label}-{}-{seq}",
                std::process::id()
            ));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempHome {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn sample_request() -> SdkValue {
        SdkValue::map([
            ("method", SdkValue::text("file.write")),
            ("store", SdkValue::text("shop")),
            ("project", SdkValue::text("app")),
            (
                "fields",
                SdkValue::map([
                    ("branch", SdkValue::text("main")),
                    ("path", SdkValue::text("README.md")),
                ]),
            ),
        ])
    }

    fn committed_outcome() -> Outcome {
        Ok(SdkValue::map([
            ("kind", SdkValue::text("Committed")),
            ("head", SdkValue::text("commit-1")),
        ]))
    }

    fn uncertain_outcome() -> Outcome {
        Err(refused(
            "Unknown",
            "engine could not tell whether it committed",
        ))
    }

    fn part_files(dir: &Path) -> Vec<PathBuf> {
        std::fs::read_dir(dir)
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| {
                path.file_name()
                    .is_some_and(|name| name.to_string_lossy().ends_with(".part"))
            })
            .collect()
    }

    #[test]
    fn concurrent_keep_at_cap_preserves_cap_and_drops_no_outcomes() {
        let home = TempHome::new("cap");
        let request = sample_request();
        let outcome = committed_outcome();
        for index in 0..RETAINED_CAP {
            keep(
                home.path(),
                &format!("seed{index:04}"),
                "undelivered",
                &request,
                &outcome,
            )
            .unwrap();
        }

        let threads = 8;
        let per_thread = 6;
        let barrier = Arc::new(Barrier::new(threads));
        let home_path = home.path().to_path_buf();
        let handles: Vec<_> = (0..threads)
            .map(|worker| {
                let barrier = Arc::clone(&barrier);
                let home_path = home_path.clone();
                let request = request.clone();
                let outcome = outcome.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    for item in 0..per_thread {
                        let id = format!("conc{worker:02}{item:02}");
                        keep(&home_path, &id, "undelivered", &request, &outcome).unwrap();
                    }
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }

        let dir = retained_dir(home.path());
        let kept = records(&dir).unwrap();
        assert_eq!(kept.len(), RETAINED_CAP);
        assert!(part_files(&dir).is_empty());
        for path in &kept {
            let text = std::fs::read_to_string(path).unwrap();
            let parsed = layerfs_home::json::parse(&text).unwrap();
            assert!(parsed.get_text("request_id").is_some());
        }
    }

    #[test]
    fn concurrent_keep_duplicate_request_id_succeeds_cleanly() {
        let home = TempHome::new("dup");
        let request = sample_request();
        let outcome = committed_outcome();
        let threads = 8;
        let barrier = Arc::new(Barrier::new(threads));
        let home_path = home.path().to_path_buf();

        let handles: Vec<_> = (0..threads)
            .map(|_| {
                let barrier = Arc::clone(&barrier);
                let home_path = home_path.clone();
                let request = request.clone();
                let outcome = outcome.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    keep(
                        &home_path,
                        "sharedreq123",
                        "undelivered",
                        &request,
                        &outcome,
                    )
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap().unwrap();
        }

        let dir = retained_dir(home.path());
        let kept = records(&dir).unwrap();
        assert_eq!(kept.len(), 1);
        assert!(part_files(&dir).is_empty());
        let text = std::fs::read_to_string(&kept[0]).unwrap();
        let parsed = layerfs_home::json::parse(&text).unwrap();
        assert_eq!(parsed.get_text("request_id"), Some("sharedreq123"));
    }

    #[test]
    fn cap_full_of_uncertain_refuses_capacity_and_preserves_all_records() {
        let home = TempHome::new("uncertain");
        let request = sample_request();
        let outcome = uncertain_outcome();
        for index in 0..RETAINED_CAP {
            keep(
                home.path(),
                &format!("unc{index:04}"),
                "uncertain",
                &request,
                &outcome,
            )
            .unwrap();
        }

        let threads = 4;
        let barrier = Arc::new(Barrier::new(threads));
        let home_path = home.path().to_path_buf();
        let handles: Vec<_> = (0..threads)
            .map(|worker| {
                let barrier = Arc::clone(&barrier);
                let home_path = home_path.clone();
                let request = request.clone();
                let outcome = committed_outcome();
                std::thread::spawn(move || {
                    barrier.wait();
                    keep(
                        &home_path,
                        &format!("extra{worker}"),
                        "undelivered",
                        &request,
                        &outcome,
                    )
                })
            })
            .collect();
        for handle in handles {
            let error = handle.join().unwrap().unwrap_err();
            assert_eq!(error.code, "Capacity");
        }

        let dir = retained_dir(home.path());
        let kept = records(&dir).unwrap();
        assert_eq!(kept.len(), RETAINED_CAP);
        for index in 0..RETAINED_CAP {
            assert!(dir.join(format!("unc{index:04}.json")).exists());
        }
    }

    #[test]
    fn remove_if_present_ignores_not_found() {
        let home = TempHome::new("notfound");
        let missing = home.path().join("already-removed.json");
        remove_if_present(&missing).unwrap();
    }

    #[test]
    fn unique_part_filename_avoids_orphaned_part_conflict() {
        let home = TempHome::new("orphan");
        let dir = retained_dir(home.path());
        layerfs_home::disk::private_dir(&dir).unwrap();
        let orphan = dir.join(".orphanreq.part");
        std::fs::write(&orphan, b"stale").unwrap();
        let extra_link = dir.join(".orphanreq.part.link");
        std::fs::hard_link(&orphan, &extra_link).unwrap();

        keep(
            home.path(),
            "orphanreq",
            "undelivered",
            &sample_request(),
            &committed_outcome(),
        )
        .unwrap();
        assert!(dir.join("orphanreq.json").exists());
    }
}
