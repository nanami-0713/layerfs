//! Round-trip pins for adaptive lookahead DFS (`file.glob` and `file.grep`,
//! both positional and numbered-page) and `Cached::roots` file batching in
//! numbered-page `file.grep`, on SQLite and PostgreSQL.
//!
//! Tree shape: [`FOLDERS`] (200) sibling directories below `/`, each holding
//! [`FILES_PER_FOLDER`] (3) distinct small text files (600 files total), so
//! every directory has its own root page and every file has its own content
//! root. One in every 10 folders holds `"needle"`, so `file.grep` scans all
//! 600 files and returns 60 matches.
//!
//! Without directory lookahead prefetching, walking 200 directories takes at
//! least 400 storage demands (~400+ SQLite statements / PostgreSQL round trips)
//! for `file.glob` and >1,000 for unbatched numbered-page `file.grep`. With
//! adaptive lookahead (`16 -> 64 -> 128 -> 256`) and `Cached::roots`, cold and
//! warm counts drop by >70%, early-stopping paginated calls stop within the
//! initial 16-directory batch, and excluded subtrees trigger zero reads.
use crate::rt;

use layerfs_protocol::sdk::SdkValue;
use rt::{path_arg as path, t, Backend, Store};

const FOLDERS: usize = 200;
const FILES_PER_FOLDER: usize = 3;

/// Upper bounds for SQLite statements and PostgreSQL round trips on the
/// 200-directory, 600-file tree. Unbatched 200-dir traversal exceeds 400
/// statements/round-trips for `file.glob` and 1,000 for unbatched numbered
/// `file.grep`; reverting prefetch batching or `Cached::roots` fails these
/// bounds by >4x.
const GLOB_COLD_BOUND: u64 = 90;
const GLOB_WARM_BOUND: u64 = 55;
const GREP_COLD_BOUND: u64 = 120;
const GREP_WARM_BOUND: u64 = 75;
/// Early-stopping `pageSize: 10` matches in the first 4 folders and stops
/// within the initial 16-directory lookahead batch.
const EARLY_PAGE_COLD_BOUND: u64 = 45;
/// Excluding all `c*` folders prunes every child directory before prefetching.
const PRUNED_COLD_BOUND: u64 = 35;

fn measure_cold_warm(
    store: &Store,
    tag: &str,
    method: &str,
    mut args: Vec<(&'static str, SdkValue)>,
) -> (SdkValue, u64, u64) {
    args.push(("branch", t("main")));
    let opened = store.open(tag);
    let before_cold = opened.work();
    let cold_reply = opened.call(method, args.clone()).unwrap();
    let cold_work = rt::total(&rt::since(&opened.work(), &before_cold));

    let before_warm = opened.work();
    let warm_reply = opened.call(method, args).unwrap();
    let warm_work = rt::total(&rt::since(&opened.work(), &before_warm));
    opened.stop();

    assert_eq!(cold_reply, warm_reply, "{tag}: cold and warm answers match");
    let metric = |w: &layerfs_persistence::SqlWork| match store.backend {
        Backend::Sqlite => w.statements,
        Backend::Postgresql => w.round_trips,
    };
    let (cold, warm) = (metric(&cold_work), metric(&warm_work));
    println!(
        "LOOKAHEAD_RT {} {} cold={} warm={} cold_sql={} warm_sql={}",
        store.backend.name(),
        tag,
        cold,
        warm,
        rt::work_json(&cold_work),
        rt::work_json(&warm_work),
    );
    (cold_reply, cold, warm)
}

fn items_len(reply: &SdkValue) -> usize {
    match reply.get("items") {
        Some(SdkValue::List(items)) => items.len(),
        other => panic!("expected items list, got {other:?}"),
    }
}

fn check(mut store: Store) {
    let source = store.dir.join("source");
    for folder in 0..FOLDERS {
        let dir = format!("c{folder:03}");
        std::fs::create_dir_all(source.join(&dir)).unwrap();
        for file in 0..FILES_PER_FOLDER {
            let body = if folder % 10 == 0 {
                format!("needle folder={folder:03} file={file}\n")
            } else {
                format!("plain folder={folder:03} file={file}\n")
            };
            std::fs::write(source.join(format!("{dir}/{dir}-{file}.txt")), body).unwrap();
        }
    }
    rt::freeze_times(&source);
    store.init(&source, &mut |_, _| {});

    let expected_files = FOLDERS * FILES_PER_FOLDER;
    let expected_matches = (FOLDERS / 10) * FILES_PER_FOLDER;

    // 1. Positional `file.glob` over all 200 directories.
    let (pos_glob, pos_glob_cold, pos_glob_warm) = measure_cold_warm(
        &store,
        "glob.positional",
        "file.glob",
        vec![
            path("/"),
            ("pattern", t("**/*.txt")),
            ("pageSize", SdkValue::Int(1000)),
        ],
    );
    assert_eq!(items_len(&pos_glob), expected_files);
    assert!(
        pos_glob_cold <= GLOB_COLD_BOUND && pos_glob_warm <= GLOB_WARM_BOUND,
        "glob.positional exceeded bound: cold={pos_glob_cold} warm={pos_glob_warm}"
    );

    // 2. Numbered-page `file.glob` over all 200 directories.
    let (num_glob, num_glob_cold, num_glob_warm) = measure_cold_warm(
        &store,
        "glob.numbered",
        "file.glob",
        vec![
            path("/"),
            ("pattern", t("**/*.txt")),
            ("page", SdkValue::Int(1)),
            ("pageSize", SdkValue::Int(1000)),
        ],
    );
    assert_eq!(items_len(&num_glob), expected_files);
    assert!(
        num_glob_cold <= GLOB_COLD_BOUND && num_glob_warm <= GLOB_WARM_BOUND,
        "glob.numbered exceeded bound: cold={num_glob_cold} warm={num_glob_warm}"
    );

    // 3. Positional `file.grep` scanning all 600 files across 200 directories.
    let (pos_grep, pos_grep_cold, pos_grep_warm) = measure_cold_warm(
        &store,
        "grep.positional",
        "file.grep",
        vec![
            path("/"),
            ("pattern", t("needle")),
            ("pageSize", SdkValue::Int(100)),
        ],
    );
    assert_eq!(items_len(&pos_grep), expected_matches);
    assert!(
        pos_grep_cold <= GREP_COLD_BOUND && pos_grep_warm <= GREP_WARM_BOUND,
        "grep.positional exceeded bound: cold={pos_grep_cold} warm={pos_grep_warm}"
    );

    // 4. Numbered-page `file.grep` scanning all 600 files across 200 directories
    //    (verifies both directory lookahead AND Cached::roots file batching).
    let (num_grep, num_grep_cold, num_grep_warm) = measure_cold_warm(
        &store,
        "grep.numbered",
        "file.grep",
        vec![
            path("/"),
            ("pattern", t("needle")),
            ("page", SdkValue::Int(1)),
            ("pageSize", SdkValue::Int(100)),
        ],
    );
    assert_eq!(items_len(&num_grep), expected_matches);
    assert!(
        num_grep_cold <= GREP_COLD_BOUND && num_grep_warm <= GREP_WARM_BOUND,
        "grep.numbered exceeded bound: cold={num_grep_cold} warm={num_grep_warm}"
    );

    // 5. Early-stopping paginated `file.glob` stays within the initial 16-dir lookahead batch.
    let (early_glob, early_cold, _) = measure_cold_warm(
        &store,
        "glob.early_page",
        "file.glob",
        vec![
            path("/"),
            ("pattern", t("**/*.txt")),
            ("page", SdkValue::Int(1)),
            ("pageSize", SdkValue::Int(10)),
        ],
    );
    assert_eq!(items_len(&early_glob), 10);
    assert!(early_glob.get_bool("hasMore"));
    assert!(
        early_cold <= EARLY_PAGE_COLD_BOUND,
        "glob.early_page exceeded initial lookahead bound: cold={early_cold}"
    );

    // 6. Excluded subtrees trigger zero reads of pruned directories.
    let (pruned_glob, pruned_cold, _) = measure_cold_warm(
        &store,
        "glob.pruned",
        "file.glob",
        vec![
            path("/"),
            ("pattern", t("**/*.txt")),
            ("exclude", t("c*")),
            ("pageSize", SdkValue::Int(100)),
        ],
    );
    assert_eq!(items_len(&pruned_glob), 0);
    assert!(
        pruned_cold <= PRUNED_COLD_BOUND,
        "glob.pruned exceeded zero-read pruned bound: cold={pruned_cold}"
    );
}

#[test]
fn sqlite_lookahead_glob_and_grep_round_trips() {
    check(Store::sqlite("lookahead-walk-sqlite"));
}

#[test]
fn postgresql_lookahead_glob_and_grep_round_trips() {
    let _turn = rt::postgresql_turn();
    if let Some(store) = Store::postgresql("lookahead_walk") {
        check(store);
    }
}
