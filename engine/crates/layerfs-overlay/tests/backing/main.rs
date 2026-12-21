#[path = "../support/mod.rs"]
mod support;

use layerfs_overlay::*;
use support::fixture::Temp;

fn sample_file(serial: u64, size: u64) -> Inode {
    Inode {
        serial,
        kind: InodeKind::File,
        mode: 0o644,
        mtime_seconds: 10,
        mtime_nanoseconds: 20,
        nlink: 1,
        size,
        inherited_cutoff: 0,
        born: 0,
        entries: 0,
        subdirs: 0,
    }
}

#[test]
fn create_observed_and_copy_template_observed_lifecycle() {
    let temp = Temp::new();
    let template_path = temp.0.join("template.sqlite");
    let created = Overlay::create_observed(&template_path, ProfileConfig::default());
    assert_eq!(created.work.file_create_calls, 1);
    assert_eq!(created.work.file_copy_calls, 0);
    assert_eq!(created.work.sqlite_open_calls, 1);
    assert_eq!(created.work.cache_configuration_calls, 1);
    assert!(created.work.allocation_state.as_ref().unwrap().is_ok());

    let db = created.result.unwrap();
    assert_eq!(db.profile().schema_version, 39);
    assert!(!db.quarantined());
    assert!(!db.overlay_write_seen());
    assert!(!db.maintenance_pending());
    assert!(db.engine() > 0);

    // Refuses creating over an existing path.
    let existing = Overlay::create_observed(&template_path, ProfileConfig::default());
    assert!(matches!(existing.result, Err(OverlayError::Io(_))));

    // Close retaining physical file identity handle.
    let closed = db.close_database_file().unwrap();
    let closed_alloc = closed.allocation().unwrap();
    assert!(closed_alloc.logical_bytes > 0);
    assert!(closed.allocation_work().observations >= 1);

    // Copy from closed empty template succeeds.
    let copied_path = temp.0.join("copied.sqlite");
    let copied =
        Overlay::copy_template_observed(&copied_path, ProfileConfig::default(), &template_path);
    assert_eq!(copied.work.file_create_calls, 1);
    assert_eq!(copied.work.file_copy_calls, 1);
    assert_eq!(copied.work.copied_bytes, closed_alloc.logical_bytes);
    let copied_db = copied.result.unwrap();
    assert_eq!(copied_db.profile().schema_version, 39);
    copied_db.close_database().unwrap();
}

#[test]
fn copy_template_refuses_populated_template_and_retains_destination() {
    let temp = Temp::new();
    let populated_path = temp.0.join("populated.sqlite");
    let db = Overlay::create(&populated_path, ProfileConfig::default()).unwrap();
    db.open_workspace([1; 32]).unwrap();
    let src = db.acquire_base_source(1).unwrap();
    let p = db
        .apply(
            src,
            &Changes {
                inodes: vec![sample_file(5, 16)],
                ..Changes::default()
            },
        )
        .unwrap();
    db.reply_attempted(p).unwrap();
    db.release_base_source(src).unwrap();
    db.close_database().unwrap();

    let dest_path = temp.0.join("dest.sqlite");
    let copied =
        Overlay::copy_template_observed(&dest_path, ProfileConfig::default(), &populated_path);
    assert!(matches!(
        copied.result,
        Err(OverlayError::Invalid("populated overlay template"))
    ));
    // Destination artifact is retained in caller custody.
    assert!(dest_path.exists());
    assert!(copied.work.allocation_state.as_ref().unwrap().is_ok());
}

#[test]
fn workspace_state_pages_allocation_quota_and_diagnostics_work() {
    let temp = Temp::new();
    let path = temp.0.join("quota.sqlite");
    let config = ProfileConfig {
        max_pages: Some(64),
        ..ProfileConfig::default()
    };
    let db = Overlay::create(&path, config).unwrap();
    assert_eq!(db.profile().explicit_page_quota, Some(64));

    // Before open_workspace, state() returns Stale.
    assert!(matches!(db.state(), Err(OverlayError::Stale)));

    db.open_workspace([9; 32]).unwrap();
    let state = db.state().unwrap();
    assert_eq!(state.active.number(), 1);
    assert_eq!(state.base_root, [9; 32]);
    assert!(!state.closed);

    // Second open_workspace is refused.
    assert!(matches!(
        db.open_workspace([10; 32]),
        Err(OverlayError::Invalid("database already holds a Workspace"))
    ));

    let (pages, free) = db.pages().unwrap();
    assert!(pages > 0);
    assert!(free <= pages);
    assert!(!db.space_below(1).unwrap());
    assert!(db.space_below(u64::MAX / 2).unwrap());

    let alloc_before = db.allocation_work();
    let alloc = db.allocation().unwrap();
    assert!(alloc.logical_bytes > 0);
    let alloc_delta = db.allocation_work().since(alloc_before);
    assert_eq!(alloc_delta.observations, 1);

    let diag_before = db.diagnostics();
    let src = db.acquire_base_source(1).unwrap();
    let p = db
        .apply(
            src,
            &Changes {
                inodes: vec![sample_file(7, 4)],
                write: Some(PayloadWrite {
                    serial: 7,
                    offset: 0,
                    data: std::sync::Arc::from(&b"test"[..]),
                }),
                ..Changes::default()
            },
        )
        .unwrap();
    db.reply_attempted(p).unwrap();
    db.release_base_source(src).unwrap();
    assert!(db.overlay_write_seen());

    let diag_after = db.diagnostics();
    let delta = diag_after.since(&diag_before);
    assert!(delta.total().executions > 0);
    let mut acc = DatabaseWork::default();
    acc.accumulate(delta);
    assert_eq!(acc.total().executions, delta.total().executions);

    let resources = db.resources().unwrap();
    assert_eq!(resources.counts.inode_rows, 1);
    assert_eq!(resources.counts.payload_cells, 1);

    db.close().unwrap();
    assert!(db.state().unwrap().closed);
    db.close_database().unwrap();
}
