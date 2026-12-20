//! `backend.store.project.get_history` and the `snapshot` behind
//! `sandbox.list_workspaces`: the read model, read from the Store with no
//! daemon, so the dsh project page starts no Sandbox to show a project. It
//! lists the Branches, their Commits and the Layers, names the Branches the
//! Workspaces are mounted on, and `since` its version answers `unchanged`
//! until what it shows moves. Normal profile.
use crate::support;

use layerfs_history::HistoryName;
use layerfs_protocol::sdk::{SdkCall, SdkValue};
use layerfs_store_service::families::operator::{self, WorkspaceView};
use std::fs;
use support::{write, Fixture};

fn history(fixture: &Fixture, since: Option<&str>) -> SdkValue {
    let mut args = vec![("project".to_owned(), SdkValue::text("installed"))];
    args.extend(since.map(|v| ("since".to_owned(), SdkValue::text(v))));
    let call = SdkCall {
        method: "backend.store.project.get_history".into(),
        args: SdkValue::Map(args),
    };
    operator::dispatch(&fixture.service, &call).unwrap()
}

fn names(value: &SdkValue, list: &str, field: &str) -> Vec<String> {
    match value.get(list) {
        Some(SdkValue::List(items)) => items
            .iter()
            .filter_map(|item| item.get_text(field).map(str::to_owned))
            .collect(),
        other => panic!("{list}: {other:?}"),
    }
}

#[test]
fn history_is_read_from_the_store_alone() {
    let fixture = Fixture::new("operator-history", |source| {
        fs::write(source.join("seed.txt"), b"seed\n").unwrap();
        1
    });
    let first = history(&fixture, None);
    assert_eq!(first.get_text("kind"), Some("ok"));
    assert_eq!(first.get_text("project"), Some("installed"));
    assert_eq!(names(&first, "branches", "name"), ["main"]);
    assert_eq!(first.get("workspaces"), Some(&SdkValue::List(Vec::new())));
    let version = first.get_text("version").unwrap().to_owned();
    let same = history(&fixture, Some(&version));
    assert_eq!(same.get_text("kind"), Some("unchanged"));

    fixture.fork("feature");
    fixture.apply("feature", vec![write("/feature.txt", "new\n")]);
    let moved = history(&fixture, Some(&version));
    assert_eq!(moved.get_text("kind"), Some("ok"));
    assert_eq!(names(&moved, "branches", "name"), ["main", "feature"]);
    assert_eq!(names(&moved, "commits", "branch"), ["feature"]);
    assert_eq!(moved.get("workspaces"), Some(&SdkValue::List(Vec::new())));
    fixture.cleanup();
}

#[test]
fn workspaces_name_branches_beyond_the_first_page() {
    let fixture = Fixture::new("operator-history-branches", |source| {
        fs::write(source.join("seed.txt"), b"seed\n").unwrap();
        1
    });
    for n in 1..=70 {
        fixture.fork(&format!("b{n:02}"));
    }
    let history = fixture.service.store.history();
    let installed = HistoryName::new("installed").unwrap();
    let stack = history
        .layer_stack_named(&installed)
        .unwrap()
        .expect("installed stack")
        .id;
    let branch = history
        .branch_named(stack, &HistoryName::new("b70").unwrap())
        .unwrap()
        .expect("b70 exists");
    let binding = history
        .branch_snapshot(branch.id)
        .unwrap()
        .expect("b70 snapshot");
    // Move the head after the Workspace's binding was taken, so the answer
    // also proves it reads the Branch's current head and not the page's.
    fixture.apply("b70", vec![write("/after-mount.txt", "moved\n")]);
    let view = WorkspaceView {
        workspace: "workspace-4".into(),
        namespace: 4,
        binding,
        activity: "idle",
        mounted: true,
        directory: Some("/workspaces/4".into()),
        dirty: None,
        pending_merge: false,
        revision: None,
    };
    let args = SdkValue::Map(vec![("project".to_owned(), SdkValue::text("installed"))]);
    let answer = operator::snapshot(&fixture.service.store, &args, &[view]).unwrap();
    assert_eq!(answer.get("moreBranches"), Some(&SdkValue::Bool(true)));
    let workspaces = match answer.get("workspaces") {
        Some(SdkValue::List(items)) => items,
        other => panic!("workspaces: {other:?}"),
    };
    assert_eq!(workspaces.len(), 1);
    assert_eq!(workspaces[0].get_text("branch"), Some("b70"));
    assert_eq!(
        workspaces[0].get("headMovedSinceMount"),
        Some(&SdkValue::Bool(true))
    );
    fixture.cleanup();
}

/// The Workspaces-only answer a daemon gives a caller that sent
/// `history: false` (layerfs-project#181): the same Workspace items as the
/// whole model, on main and on a Branch beyond the first page, and nothing
/// of the history half.
#[test]
fn the_workspaces_alone_are_the_snapshot_s_workspaces() {
    let fixture = Fixture::new("operator-workspaces-only", |source| {
        fs::write(source.join("seed.txt"), b"seed\n").unwrap();
        1
    });
    for n in 1..=70 {
        fixture.fork(&format!("b{n:02}"));
    }
    let history = fixture.service.store.history();
    let installed = HistoryName::new("installed").unwrap();
    let stack = history
        .layer_stack_named(&installed)
        .unwrap()
        .expect("installed stack")
        .id;
    let binding = |name: &str| {
        let branch = history
            .branch_named(stack, &HistoryName::new(name).unwrap())
            .unwrap()
            .unwrap_or_else(|| panic!("{name} exists"));
        history
            .branch_snapshot(branch.id)
            .unwrap()
            .unwrap_or_else(|| panic!("{name} snapshot"))
    };
    let view = |n: i64, name: &str| WorkspaceView {
        workspace: format!("workspace-{n}"),
        namespace: n,
        binding: binding(name),
        activity: "idle",
        mounted: true,
        directory: Some(format!("/workspaces/{n}")),
        dirty: Some((n as u64, 2)),
        pending_merge: false,
        revision: Some(n),
    };
    // two Workspaces on one Branch, one beyond the first Branch page with
    // its head moved since, and one on main
    let mut views = vec![view(1, "b01"), view(2, "b01"), view(3, "b70")];
    fixture.apply("b70", vec![write("/after-mount.txt", "moved\n")]);
    views.push(view(4, "main"));
    let args = SdkValue::Map(vec![("project".to_owned(), SdkValue::text("installed"))]);
    let whole = operator::snapshot(&fixture.service.store, &args, &views).unwrap();
    let alone = operator::workspaces(&fixture.service.store, &args, &views).unwrap();
    assert_eq!(alone.get_text("kind"), Some("ok"));
    assert_eq!(alone.get("workspaces"), whole.get("workspaces"));
    assert_eq!(names(&alone, "workspaces", "branch").len(), 4, "{alone:?}");
    assert_eq!(names(&alone, "workspaces", "branch")[2], "b70");
    let SdkValue::Map(fields) = &alone else {
        panic!("{alone:?}")
    };
    let keys: Vec<&str> = fields.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(keys, ["kind", "version", "workspaces"]);
    // `since` its own version answers `unchanged`, as the whole model does
    let version = alone.get_text("version").unwrap().to_owned();
    let since = SdkValue::Map(vec![
        ("project".to_owned(), SdkValue::text("installed")),
        ("since".to_owned(), SdkValue::Text(version)),
    ]);
    let same = operator::workspaces(&fixture.service.store, &since, &views).unwrap();
    assert_eq!(same.get_text("kind"), Some("unchanged"));
    // no Workspace of the project: an empty list, still no history
    let none = operator::workspaces(&fixture.service.store, &args, &[]).unwrap();
    assert_eq!(none.get("workspaces"), Some(&SdkValue::List(Vec::new())));
    fixture.cleanup();
}

fn decode_hex(text: &str) -> Vec<u8> {
    assert_eq!(text.len() % 2, 0, "even hex length: {text}");
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

fn sql_counts(fixture: &Fixture) -> (u64, u64) {
    let sql = fixture.service.opened.diagnostics().unwrap();
    let tx = sql.writer.transactions
        + sql
            .readers
            .iter()
            .map(|reader| reader.transactions)
            .sum::<u64>();
    let commits = sql.writer.commits + sql.readers.iter().map(|reader| reader.commits).sum::<u64>();
    let stmts = sql.writer.statements
        + sql
            .readers
            .iter()
            .map(|reader| reader.statements)
            .sum::<u64>();
    let queries = stmts - tx - commits;
    (tx, queries)
}

fn delta_counts(before: (u64, u64), after: (u64, u64)) -> (u64, u64) {
    (after.0 - before.0, after.1 - before.1)
}

/// Idle polls short-circuit on the single header query; changed polls on a
/// multi-branch, multi-layer, multi-workspace project execute constant
/// database round trips (`<= 3` for `snapshot`, `1` for `workspaces`), preserve
/// retired `sourceBranch` names on published Layers, and produce authenticated
/// `commit_history` continuation cursors.
#[test]
fn snapshot_and_workspaces_query_counts_stay_constant_at_scale() {
    let fixture = Fixture::new("operator-history-scale-queries", |source| {
        fs::write(source.join("seed.txt"), b"seed\n").unwrap();
        1
    });
    // Build 20 total Layers (1 seed + 19 published), with one published from a
    // Branch that is later removed so the Layer chain must resolve retired
    // source_branch names without a branch_retired filter.
    fixture.fork("retired-publisher");
    fixture.apply(
        "retired-publisher",
        vec![write("/retired-layer.txt", "from retired\n")],
    );
    fixture.call(
        "branch.publish",
        vec![("branch", SdkValue::text("retired-publisher"))],
    );
    fixture.call(
        "branch.remove",
        vec![("branch", SdkValue::text("retired-publisher"))],
    );
    for layer_idx in 2..20 {
        let publisher = format!("pub-{layer_idx:02}");
        fixture.fork(&publisher);
        fixture.apply(
            &publisher,
            vec![write(
                &format!("/layer-{layer_idx:02}.txt"),
                format!("layer {layer_idx}\n"),
            )],
        );
        fixture.call(
            "branch.publish",
            vec![("branch", SdkValue::text(&publisher))],
        );
        fixture.call(
            "branch.remove",
            vec![("branch", SdkValue::text(&publisher))],
        );
    }
    // Create 74 visible Branches: b01..b64 fill the first page (each with
    // Commits, and b01 with 5 Commits so it emits a `more` continuation
    // cursor), while b65..b74 sit outside the first page and host 10 mounted
    // Workspaces.
    for n in 1..=74 {
        let name = format!("b{n:02}");
        fixture.fork(&name);
        if n <= 64 {
            let commits = if n == 1 { 5 } else { 1 };
            for c in 0..commits {
                fixture.apply(
                    &name,
                    vec![write(
                        &format!("/branch-{n:02}-{c}.txt"),
                        format!("b{n:02}-{c}\n"),
                    )],
                );
            }
        }
    }
    let catalog = fixture.service.store.history();
    let installed = HistoryName::new("installed").unwrap();
    let stack = catalog
        .layer_stack_named(&installed)
        .unwrap()
        .expect("installed stack")
        .id;
    let mut views = Vec::new();
    for (idx, n) in (65..=74).enumerate() {
        let name = format!("b{n:02}");
        let branch = catalog
            .branch_named(stack, &HistoryName::new(&name).unwrap())
            .unwrap()
            .unwrap_or_else(|| panic!("{name} exists"));
        let binding = catalog
            .branch_snapshot(branch.id)
            .unwrap()
            .unwrap_or_else(|| panic!("{name} snapshot"));
        let ns = (idx + 1) as i64;
        views.push(WorkspaceView {
            workspace: format!("workspace-{ns}"),
            namespace: ns,
            binding,
            activity: "idle",
            mounted: true,
            directory: Some(format!("/workspaces/{ns}")),
            dirty: None,
            pending_merge: false,
            revision: Some(ns),
        });
    }
    // Move b74's head after its Workspace binding was captured.
    fixture.apply("b74", vec![write("/b74-moved.txt", "moved\n")]);

    let args = SdkValue::Map(vec![("project".to_owned(), SdkValue::text("installed"))]);

    // 1. Changed snapshot poll: <= 3 SQL queries / read round trips (header + layers + commits).
    let before = sql_counts(&fixture);
    let snap = operator::snapshot(&fixture.service.store, &args, &views).unwrap();
    let (changed_snap_tx, changed_snap_queries) = delta_counts(before, sql_counts(&fixture));
    assert_eq!(snap.get_text("kind"), Some("ok"));
    assert_eq!(snap.get("moreBranches"), Some(&SdkValue::Bool(true)));
    assert_eq!(snap.get("moreLayers"), Some(&SdkValue::Bool(false)));
    assert!(
        changed_snap_tx <= 3 && changed_snap_queries <= 3,
        "changed snapshot must execute <= 3 round trips and <= 3 queries, got tx={changed_snap_tx} queries={changed_snap_queries}"
    );

    let layers = match snap.get("layers") {
        Some(SdkValue::List(items)) => items,
        other => panic!("layers: {other:?}"),
    };
    assert_eq!(layers.len(), 20);
    assert!(
        layers
            .iter()
            .any(|layer| layer.get_text("sourceBranch") == Some("retired-publisher")),
        "retired sourceBranch name must still resolve on published Layer"
    );

    let workspaces = match snap.get("workspaces") {
        Some(SdkValue::List(items)) => items,
        other => panic!("workspaces: {other:?}"),
    };
    assert_eq!(workspaces.len(), 10);
    assert_eq!(workspaces[9].get_text("branch"), Some("b74"));
    assert_eq!(
        workspaces[9].get("headMovedSinceMount"),
        Some(&SdkValue::Bool(true))
    );

    // Verify `b01`'s continuation cursor is accepted by `commit_history`.
    let b01_cursor_hex = match snap.get("more") {
        Some(SdkValue::Map(entries)) => entries
            .iter()
            .find(|(name, _)| name == "b01")
            .and_then(|(_, val)| match val {
                SdkValue::Text(hex) => Some(hex.as_str()),
                _ => None,
            })
            .expect("b01 must have a continuation cursor"),
        other => panic!("more: {other:?}"),
    };
    let b01_branch = catalog
        .branch_named(stack, &HistoryName::new("b01").unwrap())
        .unwrap()
        .expect("b01 exists");
    let page2 = catalog
        .commit_history(&layerfs_history::CommitHistoryRequest {
            branch: b01_branch.id,
            start: b01_branch.head_commit,
            limit: 10,
            cursor: Some(decode_hex(b01_cursor_hex)),
        })
        .unwrap();
    assert_eq!(page2.records.len(), 2, "remaining 2 commits of b01");
    assert!(page2.continuation.is_none());

    // 2. Idle snapshot poll with matching `since`: exactly 1 header query, 0 layer/commit queries.
    let version = snap.get_text("version").unwrap().to_owned();
    let since_args = SdkValue::Map(vec![
        ("project".to_owned(), SdkValue::text("installed")),
        ("since".to_owned(), SdkValue::Text(version.clone())),
    ]);
    let before = sql_counts(&fixture);
    let idle_snap = operator::snapshot(&fixture.service.store, &since_args, &views).unwrap();
    let (idle_snap_tx, idle_snap_queries) = delta_counts(before, sql_counts(&fixture));
    assert_eq!(idle_snap.get_text("kind"), Some("unchanged"));
    assert_eq!(idle_snap.get_text("version"), Some(version.as_str()));
    assert_eq!(
        (idle_snap_tx, idle_snap_queries),
        (1, 1),
        "idle snapshot must execute exactly 1 header query"
    );

    // 3. Changed workspaces poll (`history: false`): exactly 1 SQL query.
    let before = sql_counts(&fixture);
    let ws = operator::workspaces(&fixture.service.store, &args, &views).unwrap();
    let (changed_ws_tx, changed_ws_queries) = delta_counts(before, sql_counts(&fixture));
    assert_eq!(ws.get_text("kind"), Some("ok"));
    assert_eq!(ws.get("workspaces"), snap.get("workspaces"));
    assert_eq!(
        (changed_ws_tx, changed_ws_queries),
        (1, 1),
        "changed workspaces must execute exactly 1 query"
    );

    // 4. Idle workspaces poll with matching `since`: exactly 1 SQL query.
    let ws_version = ws.get_text("version").unwrap().to_owned();
    let ws_since = SdkValue::Map(vec![
        ("project".to_owned(), SdkValue::text("installed")),
        ("since".to_owned(), SdkValue::Text(ws_version.clone())),
    ]);
    let before = sql_counts(&fixture);
    let idle_ws = operator::workspaces(&fixture.service.store, &ws_since, &views).unwrap();
    let (idle_ws_tx, idle_ws_queries) = delta_counts(before, sql_counts(&fixture));
    assert_eq!(idle_ws.get_text("kind"), Some("unchanged"));
    assert_eq!(idle_ws.get_text("version"), Some(ws_version.as_str()));
    assert_eq!(
        (idle_ws_tx, idle_ws_queries),
        (1, 1),
        "idle workspaces must execute exactly 1 query"
    );

    fixture.cleanup();
}

/// Every visible change invalidates the header-derived `version` token so a
/// polling caller never observes a stale `unchanged`.
#[test]
fn snapshot_version_invalidates_on_every_visible_change() {
    let fixture = Fixture::new("operator-history-invalidation", |source| {
        fs::write(source.join("seed.txt"), b"seed\n").unwrap();
        1
    });
    let poll = |since: Option<&str>, views: &[WorkspaceView]| {
        let mut args = vec![("project".to_owned(), SdkValue::text("installed"))];
        if let Some(v) = since {
            args.push(("since".to_owned(), SdkValue::text(v)));
        }
        operator::snapshot(&fixture.service.store, &SdkValue::Map(args), views).unwrap()
    };

    let s0 = poll(None, &[]);
    let mut ver = s0.get_text("version").unwrap().to_owned();
    assert_eq!(poll(Some(&ver), &[]).get_text("kind"), Some("unchanged"));

    // 1. Forking a Branch invalidates version.
    fixture.fork("alpha");
    let s1 = poll(Some(&ver), &[]);
    assert_eq!(s1.get_text("kind"), Some("ok"));
    ver = s1.get_text("version").unwrap().to_owned();

    // 2. Committing on a Branch invalidates version.
    fixture.apply("alpha", vec![write("/a.txt", "one\n")]);
    let s2 = poll(Some(&ver), &[]);
    assert_eq!(s2.get_text("kind"), Some("ok"));
    ver = s2.get_text("version").unwrap().to_owned();

    // 3. Publishing a Layer invalidates version.
    fixture.call("branch.publish", vec![("branch", SdkValue::text("alpha"))]);
    let s3 = poll(Some(&ver), &[]);
    assert_eq!(s3.get_text("kind"), Some("ok"));
    ver = s3.get_text("version").unwrap().to_owned();

    // 4. Removing a Branch invalidates version.
    fixture.call("branch.remove", vec![("branch", SdkValue::text("alpha"))]);
    let s4 = poll(Some(&ver), &[]);
    assert_eq!(s4.get_text("kind"), Some("ok"));
    ver = s4.get_text("version").unwrap().to_owned();

    // 5. Mounting a Workspace and mutating WorkspaceView fields invalidates version.
    fixture.fork("beta");
    let s5 = poll(Some(&ver), &[]);
    ver = s5.get_text("version").unwrap().to_owned();
    let catalog = fixture.service.store.history();
    let stack = catalog
        .layer_stack_named(&HistoryName::new("installed").unwrap())
        .unwrap()
        .unwrap()
        .id;
    let beta = catalog
        .branch_named(stack, &HistoryName::new("beta").unwrap())
        .unwrap()
        .unwrap();
    let binding = catalog.branch_snapshot(beta.id).unwrap().unwrap();
    let mut view = WorkspaceView {
        workspace: "ws-1".into(),
        namespace: 1,
        binding,
        activity: "idle",
        mounted: true,
        directory: Some("/ws/1".into()),
        dirty: None,
        pending_merge: false,
        revision: Some(1),
    };
    let s6 = poll(Some(&ver), std::slice::from_ref(&view));
    assert_eq!(s6.get_text("kind"), Some("ok"));
    ver = s6.get_text("version").unwrap().to_owned();
    assert_eq!(
        poll(Some(&ver), std::slice::from_ref(&view)).get_text("kind"),
        Some("unchanged")
    );

    view.dirty = Some((128, 3));
    let s7 = poll(Some(&ver), std::slice::from_ref(&view));
    assert_eq!(s7.get_text("kind"), Some("ok"));
    ver = s7.get_text("version").unwrap().to_owned();

    view.pending_merge = true;
    let s8 = poll(Some(&ver), std::slice::from_ref(&view));
    assert_eq!(s8.get_text("kind"), Some("ok"));
    ver = s8.get_text("version").unwrap().to_owned();

    // 6. Missing project preserves NoSuchProject refusal.
    let missing = SdkValue::Map(vec![(
        "project".to_owned(),
        SdkValue::text("does-not-exist"),
    )]);
    let err = operator::snapshot(&fixture.service.store, &missing, &[]).unwrap_err();
    assert_eq!(err.code, "NoSuchProject");
    let err_ws = operator::workspaces(&fixture.service.store, &missing, &[]).unwrap_err();
    assert_eq!(err_ws.code, "NoSuchProject");
    assert!(!ver.is_empty());

    fixture.cleanup();
}
