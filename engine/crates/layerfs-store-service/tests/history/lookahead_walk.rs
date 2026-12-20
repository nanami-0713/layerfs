//! Parity tests for adaptive lookahead DFS (`Walker::within_cached`,
//! `Walker::after_cached`, `Walker::from_entry_after_cached`,
//! `walk_excluding_after_cached`) and cached numbered-page `file.glob` /
//! `file.grep` against unbatched `Walker`:
//!
//! - Exact lexical pre-order DFS output order across wide dirs, 300+ sibling
//!   dirs (crossing all adaptive batch widths 16 -> 64 -> 128 -> 256), deep
//!   nesting, empty dirs, hard links, and symlinks;
//! - `within` (`walk::leading`) and `excluded` pruning;
//! - `afterPath` resumes (both inclusive and exclusive) and `nextResume` /
//!   numbered-page `Boundary` continuity;
//! - Deferred refusal on corrupted directory root pages and corrupted inode
//!   leaves (refuses when DFS reaches them; succeeds when stopped early or
//!   excluded).
use crate::support;
use layerfs_content::{
    compare::{memo::Memo, EntryFacts},
    filesystem::tree::inode::read::{lookup, InodeReadWork},
    object::AuthenticatedObjects,
    ContentResult, ObjectId,
};
use layerfs_protocol::sdk::SdkValue;
use layerfs_store_service::{
    filesystem::{
        cache::Cached,
        root,
        tree::{
            visibility::Visibility,
            walk::{self, Walker},
        },
    },
    lookup as project,
};
use std::{cell::RefCell, os::unix::fs::symlink};

const SIBLINGS: usize = 300;
const WIDE: usize = 300;
const DEPTH: usize = 10;

fn fixture(label: &str) -> support::Fixture {
    support::Fixture::new(label, |source| {
        let write = |path: &str, body: &str| {
            std::fs::write(source.join(path), body).unwrap();
        };
        let mut count = 0;
        std::fs::create_dir(source.join("wide")).unwrap();
        count += 1;
        for n in 0..WIDE {
            write(&format!("wide/f{n:04}.txt"), &format!("wide {n}\n"));
            count += 1;
        }
        for n in 0..SIBLINGS {
            std::fs::create_dir_all(source.join(format!("many/m{n:03}"))).unwrap();
            let body = if n % 15 == 0 {
                format!("needle line 1 in m{n:03}\nplain\nneedle line 3 in m{n:03}\n")
            } else {
                format!("plain in m{n:03}\n")
            };
            write(&format!("many/m{n:03}/a.txt"), &body);
            count += 2;
        }
        std::fs::create_dir_all(source.join("many/empty_a")).unwrap();
        std::fs::create_dir_all(source.join("many/empty_b")).unwrap();
        count += 3;

        let mut deep = String::new();
        for level in 0..DEPTH {
            deep.push_str(&format!("d{level}/"));
            std::fs::create_dir(source.join(&deep)).unwrap();
            write(
                &format!("{deep}leaf.txt"),
                &format!("needle depth {level}\n"),
            );
            count += 2;
        }

        std::fs::create_dir_all(source.join("excluded_dir/sub")).unwrap();
        write("excluded_dir/sub/x.txt", "needle excluded\n");
        std::fs::create_dir_all(source.join("secret/inner")).unwrap();
        write("secret/inner/x.txt", "needle secret\n");
        std::fs::write(source.join("bin.dat"), [0u8, 1, 2, 255]).unwrap();
        write("top.txt", "needle top\n");
        std::fs::hard_link(source.join("top.txt"), source.join("alias.txt")).unwrap();
        symlink("top.txt", source.join("link")).unwrap();
        symlink("d0", source.join("folder-link")).unwrap();
        count + 11
    })
}

fn unbatched_walk(
    reader: &layerfs_store_service::store::StorePorts,
    snap: &root::Snap,
    path: &str,
    within: Option<String>,
) -> Vec<(String, EntryFacts)> {
    let mut walk = Walker::within(reader, snap, path, within).unwrap();
    let mut out = Vec::new();
    while let Some(item) = walk.next().unwrap() {
        out.push(item);
    }
    out
}

fn cached_walk(
    reader: &layerfs_store_service::store::StorePorts,
    snap: &root::Snap,
    path: &str,
    within: Option<String>,
    wide: bool,
) -> Vec<(String, EntryFacts)> {
    let cached = Cached::new(reader).unwrap();
    let mut walk = Walker::within_cached(&cached, snap, path, within).unwrap();
    if wide {
        walk.set_wide();
    }
    let mut out = Vec::new();
    while let Some(item) = walk.next().unwrap() {
        out.push(item);
    }
    out
}

#[test]
fn cached_lookahead_walk_matches_unbatched_walker_in_exact_lexical_order() {
    let fixture = fixture("lookahead-parity");
    let store = &fixture.service.store;
    let stack = project::project(store, "installed").unwrap();
    let reader = root::reader(store, &stack);
    let snap = root::resolve(store, &stack, &reader, "main").unwrap();

    for path in [
        "/",
        "/wide",
        "/many",
        "/many/m007",
        "/many/empty_a",
        "/d0",
        "/d0/d1/d2",
        "/top.txt",
        "/alias.txt",
        "/link",
        "/folder-link",
    ] {
        let want = unbatched_walk(&reader, &snap, path, None);
        for wide in [false, true] {
            let got = cached_walk(&reader, &snap, path, None, wide);
            assert_eq!(got, want, "path={path} wide={wide}");
        }
    }

    // `within` (`walk::leading`) pruning parity.
    for pattern in ["/many/m010/*.txt", "/d0/d1/**/*.txt", "/absent/*.txt"] {
        let within = walk::leading(pattern);
        let want = unbatched_walk(&reader, &snap, "/", within.clone());
        let got = cached_walk(&reader, &snap, "/", within, true);
        assert_eq!(got, want, "pattern={pattern}");
    }

    // `walk_excluding_after_cached` parity with exclusions and `afterPath` resumes.
    let root_entry = root::existing(&Memo::new(reader.as_ref()), &snap, "/").unwrap();
    let excluded = |p: &str| p == "/excluded_dir" || p.starts_with("/many/m1");
    for (after, inclusive) in [
        (None, false),
        (Some("/d0/d1/leaf.txt"), false),
        (Some("/d0/d1/leaf.txt"), true),
        (Some("/many/m005"), false),
        (Some("/many/m005/a.txt"), true),
        (Some("/many/m200/a.txt"), false),
        (Some("/wide/f0150.txt"), false),
    ] {
        let mut want = Vec::new();
        walk::walk_excluding_after(
            Memo::new(reader.as_ref()),
            &snap,
            "/",
            root_entry,
            None,
            true,
            after,
            inclusive,
            excluded,
            |p, e| {
                want.push((p.to_owned(), e));
                Ok(true)
            },
        )
        .unwrap();

        let cached = Cached::new(&reader).unwrap();
        let mut got = Vec::new();
        walk::walk_excluding_after_cached(
            &cached,
            Memo::new(&cached),
            &snap,
            "/",
            root_entry,
            None,
            true,
            after,
            inclusive,
            excluded,
            |p, e| {
                got.push((p.to_owned(), e));
                Ok(true)
            },
        )
        .unwrap();

        assert_eq!(got, want, "after={after:?} inclusive={inclusive}");
    }
    fixture.cleanup();
}

#[test]
fn positional_and_numbered_glob_and_grep_match_unbatched_order_and_boundaries() {
    let fixture = fixture("lookahead-pages");
    fixture.call(
        "project.hide_path",
        vec![("path", SdkValue::text("/secret"))],
    );

    let store = &fixture.service.store;
    let stack = project::project(store, "installed").unwrap();
    let reader = root::reader(store, &stack);
    let snap = root::resolve(store, &stack, &reader, "main").unwrap();
    let seen = Visibility::for_snap(store, &snap).unwrap();

    // Expected visible .txt paths in exact unbatched DFS order.
    let expected_txt: Vec<String> = unbatched_walk(&reader, &snap, "/", None)
        .into_iter()
        .filter(|(p, _)| seen.hidden(p).is_none() && p.ends_with(".txt"))
        .map(|(p, _)| p)
        .collect();
    assert!(expected_txt.len() > 600);

    // 1. Positional `file.glob` with `afterPath` pagination.
    let mut pos_glob_paths = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let mut args = vec![
            ("branch", SdkValue::text("main")),
            ("path", SdkValue::text("/")),
            ("pattern", SdkValue::text("**/*.txt")),
            ("pageSize", SdkValue::Int(75)),
        ];
        if let Some(cursor) = after.as_deref() {
            args.push(("afterPath", SdkValue::text(cursor)));
        }
        let reply = fixture.call("file.glob", args);
        for item in support::items(&reply) {
            pos_glob_paths.push(item.get_text("path").unwrap().to_owned());
        }
        if !reply.get_bool("hasMore") {
            break;
        }
        after = reply.get_text("nextAfterPath").map(str::to_owned);
        assert!(after.is_some());
    }
    assert_eq!(pos_glob_paths, expected_txt);

    // 2. Numbered-page `file.glob` pagination.
    let mut num_glob_paths = Vec::new();
    for page in 1.. {
        let reply = fixture.call(
            "file.glob",
            vec![
                ("branch", SdkValue::text("main")),
                ("path", SdkValue::text("/")),
                ("pattern", SdkValue::text("**/*.txt")),
                ("page", SdkValue::Int(page)),
                ("pageSize", SdkValue::Int(75)),
            ],
        );
        for item in support::items(&reply) {
            num_glob_paths.push(item.get_text("path").unwrap().to_owned());
        }
        if !reply.get_bool("hasMore") {
            break;
        }
    }
    assert_eq!(num_glob_paths, expected_txt);

    // 3. Numbered-page `file.grep` matches positional `file.grep` in exact order and binary skips.
    let mut pos_grep = Vec::new();
    let mut pos_skipped = 0;
    let mut resume_root: Option<String> = None;
    let mut resume_path: Option<String> = None;
    let mut resume_offset: Option<i64> = None;
    let mut resume_line: Option<i64> = None;
    let mut resume_proof: Option<String> = None;
    let mut resume_done = false;
    loop {
        let mut args = vec![
            ("branch", SdkValue::text("main")),
            ("path", SdkValue::text("/")),
            ("pattern", SdkValue::text("needle")),
            ("pageSize", SdkValue::Int(11)),
        ];
        if let Some(p) = resume_path.as_deref() {
            args.push(("afterPath", SdkValue::text(p)));
            if let Some(root) = resume_root.as_deref() {
                args.push(("afterRoot", SdkValue::text(root)));
            }
            args.push(("afterSkipped", SdkValue::Int(pos_skipped)));
            if resume_done {
                args.push(("afterDone", SdkValue::Bool(true)));
            } else if let (Some(off), Some(line), Some(proof)) =
                (resume_offset, resume_line, resume_proof.as_deref())
            {
                args.push(("afterOffset", SdkValue::Int(off)));
                args.push(("afterLine", SdkValue::Int(line)));
                args.push(("afterProof", SdkValue::text(proof)));
            }
        }
        let reply = fixture.call("file.grep", args);
        pos_skipped = reply.get_int("skipped").unwrap();
        for item in support::items(&reply) {
            pos_grep.push((
                item.get_text("path").unwrap().to_owned(),
                item.get_int("line").unwrap(),
                item.get_text("text").unwrap().to_owned(),
            ));
        }
        if !reply.get_bool("hasMore") {
            break;
        }
        let next = reply.get("nextResume").unwrap();
        resume_root = next.get_text("root").map(str::to_owned);
        resume_path = next.get_text("path").map(str::to_owned);
        resume_offset = next.get_int("offset");
        resume_line = next.get_int("line");
        resume_proof = next.get_text("proof").map(str::to_owned);
        resume_done = next.get_bool("done");
        pos_skipped = next.get_int("skipped").unwrap();
    }

    let mut num_grep = Vec::new();
    let mut num_skipped = 0;
    for page in 1.. {
        let reply = fixture.call(
            "file.grep",
            vec![
                ("branch", SdkValue::text("main")),
                ("path", SdkValue::text("/")),
                ("pattern", SdkValue::text("needle")),
                ("page", SdkValue::Int(page)),
                ("pageSize", SdkValue::Int(11)),
            ],
        );
        num_skipped = reply.get_int("skipped").unwrap();
        for item in support::items(&reply) {
            num_grep.push((
                item.get_text("path").unwrap().to_owned(),
                item.get_int("line").unwrap(),
                item.get_text("text").unwrap().to_owned(),
            ));
        }
        if !reply.get_bool("hasMore") {
            break;
        }
    }
    assert_eq!(num_grep, pos_grep);
    assert_eq!(num_skipped, pos_skipped);
    assert_eq!(num_skipped, 1, "bin.dat is skipped once");
    assert!(num_grep.len() > 40);
    fixture.cleanup();
}

struct Asked<'a> {
    inner: &'a dyn AuthenticatedObjects,
    ids: RefCell<Vec<ObjectId>>,
}

impl AuthenticatedObjects for Asked<'_> {
    fn read_canonical_batch(&self, ids: &[ObjectId]) -> ContentResult<Vec<Vec<u8>>> {
        self.ids.borrow_mut().extend_from_slice(ids);
        self.inner.read_canonical_batch(ids)
    }
}

fn inode_leaf(cached: &Cached, snap: &root::Snap, serial: u64) -> ObjectId {
    let asked = Asked {
        inner: cached,
        ids: RefCell::new(Vec::new()),
    };
    let row = lookup(
        &asked,
        snap.tree.table,
        serial,
        &mut InodeReadWork::default(),
    )
    .unwrap();
    assert!(row.is_some());
    let pages = asked.ids.into_inner();
    assert!(pages.len() >= 2, "expected inode leaf below root");
    *pages.last().unwrap()
}

#[test]
fn corrupted_sibling_refuses_only_when_reached_and_succeeds_on_early_stop_or_exclusion() {
    let fixture = support::Fixture::new("lookahead-corrupt", |source| {
        for n in 0..24 {
            let dir = source.join(format!("dirs/d{n:02}"));
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join(format!("f{n:02}.txt")), format!("needle {n}\n")).unwrap();
        }
        std::fs::create_dir_all(source.join("z_wide")).unwrap();
        for n in 0..250 {
            std::fs::write(
                source.join(format!("z_wide/w{n:04}.txt")),
                format!("needle w{n}\n"),
            )
            .unwrap();
        }
        1 + 24 * 2 + 1 + 250
    });

    let (corrupt_dir_root, corrupt_inode_leaf) = {
        let store = &fixture.service.store;
        let stack = project::project(store, "installed").unwrap();
        let reader = root::reader(store, &stack);
        let snap = root::resolve(store, &stack, &reader, "main").unwrap();
        let cached = Cached::new(&reader).unwrap();
        let entry = |p: &str| cached.entry(snap.root, p).unwrap().expect(p);
        let dir_root = entry("/dirs/d07").value.content_root;

        let mut kept = vec![inode_leaf(&cached, &snap, snap.tree.root_serial())];
        for p in ["/dirs", "/z_wide"] {
            kept.push(inode_leaf(&cached, &snap, entry(p).serial));
        }
        for n in 0..24 {
            kept.push(inode_leaf(
                &cached,
                &snap,
                entry(&format!("/dirs/d{n:02}")).serial,
            ));
            kept.push(inode_leaf(
                &cached,
                &snap,
                entry(&format!("/dirs/d{n:02}/f{n:02}.txt")).serial,
            ));
        }
        let leaf = (0..250)
            .map(|n| {
                inode_leaf(
                    &cached,
                    &snap,
                    entry(&format!("/z_wide/w{n:04}.txt")).serial,
                )
            })
            .find(|page| !kept.contains(page))
            .expect("an inode leaf of /z_wide not shared with early /dirs");
        (dir_root, leaf)
    };

    // Remove the directory root location of `/dirs/d07` (which sits inside the
    // first 16-directory lookahead batch when walking `/dirs`). Reopen the
    // fixture after mutating SQLite so the object cache starts cold.
    let store_path = fixture.host.config.path.clone();
    let reopen = |fixture: support::Fixture, target: ObjectId| -> support::Fixture {
        let host = fixture.host;
        drop(fixture.service);
        drop(fixture.owner);
        let _ = std::fs::remove_file(host.directory.join("overlay.sqlite"));
        let removed = rusqlite::Connection::open(&store_path)
            .unwrap()
            .execute(
                "DELETE FROM object_location WHERE object_id = ?1",
                rusqlite::params![target.as_bytes().to_vec()],
            )
            .unwrap();
        assert_eq!(removed, 1);
        support::Fixture::open(host)
    };
    let fixture = reopen(fixture, corrupt_dir_root);

    // 1. Early-stopping `file.glob` (pageSize 3, stops at d00..d02) SUCCEEDS even
    //    though d07 was in the 16-dir lookahead batch.
    let early_pos = fixture.call(
        "file.glob",
        vec![
            ("branch", SdkValue::text("main")),
            ("path", SdkValue::text("/dirs")),
            ("pattern", SdkValue::text("*.txt")),
            ("pageSize", SdkValue::Int(3)),
        ],
    );
    assert_eq!(support::items(&early_pos).len(), 3);
    assert!(early_pos.get_bool("hasMore"));

    let early_num = fixture.call(
        "file.glob",
        vec![
            ("branch", SdkValue::text("main")),
            ("path", SdkValue::text("/dirs")),
            ("pattern", SdkValue::text("*.txt")),
            ("page", SdkValue::Int(1)),
            ("pageSize", SdkValue::Int(3)),
        ],
    );
    assert_eq!(support::items(&early_num).len(), 3);
    assert!(early_num.get_bool("hasMore"));

    // 2. Excluding `/dirs/d07` avoids reading it at all and SUCCEEDS for all other dirs.
    let excluded_reply = fixture.call(
        "file.glob",
        vec![
            ("branch", SdkValue::text("main")),
            ("path", SdkValue::text("/dirs")),
            ("pattern", SdkValue::text("*.txt")),
            ("exclude", SdkValue::text("dirs/d07")),
            ("pageSize", SdkValue::Int(100)),
        ],
    );
    assert_eq!(support::items(&excluded_reply).len(), 23);

    // 3. Full `file.glob` and `file.grep` that reach `/dirs/d07` REFUSE.
    for (method, extra) in [
        (
            "file.glob",
            vec![
                ("pattern", SdkValue::text("*.txt")),
                ("pageSize", SdkValue::Int(100)),
            ],
        ),
        (
            "file.glob",
            vec![
                ("pattern", SdkValue::text("*.txt")),
                ("page", SdkValue::Int(1)),
                ("pageSize", SdkValue::Int(100)),
            ],
        ),
        (
            "file.grep",
            vec![
                ("pattern", SdkValue::text("needle")),
                ("pageSize", SdkValue::Int(100)),
            ],
        ),
        (
            "file.grep",
            vec![
                ("pattern", SdkValue::text("needle")),
                ("page", SdkValue::Int(1)),
                ("pageSize", SdkValue::Int(100)),
            ],
        ),
    ] {
        let mut args = vec![
            ("branch", SdkValue::text("main")),
            ("path", SdkValue::text("/dirs")),
        ];
        args.extend(extra);
        let refused = fixture.try_call(method, args);
        assert!(
            refused.is_err(),
            "{method} must refuse on corrupted /dirs/d07"
        );
    }

    // 4. Now also damage an inode leaf belonging to `/z_wide`: early-stopping
    //    walk on `/` still succeeds, while reaching `/z_wide` refuses.
    let fixture = reopen(fixture, corrupt_inode_leaf);
    let early_root = fixture.call(
        "file.glob",
        vec![
            ("branch", SdkValue::text("main")),
            ("path", SdkValue::text("/")),
            ("pattern", SdkValue::text("*.txt")),
            ("pageSize", SdkValue::Int(3)),
        ],
    );
    assert_eq!(support::items(&early_root).len(), 3);

    let wide_refused = fixture.try_call(
        "file.glob",
        vec![
            ("branch", SdkValue::text("main")),
            ("path", SdkValue::text("/z_wide")),
            ("pattern", SdkValue::text("*.txt")),
            ("pageSize", SdkValue::Int(300)),
        ],
    );
    assert!(
        wide_refused.is_err(),
        "walking /z_wide must refuse on corrupted inode leaf"
    );
    fixture.cleanup();
}
