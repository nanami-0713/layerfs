#[path = "../support/mod.rs"]
mod support;

use layerfs_overlay::*;
use std::sync::Arc;
use support::fixture::Temp;

fn file_inode(serial: u64, nlink: u64, size: u64) -> Inode {
    Inode {
        serial,
        kind: InodeKind::File,
        mode: 0o644,
        mtime_seconds: 1,
        mtime_nanoseconds: 2,
        nlink,
        size,
        inherited_cutoff: 0,
        born: 0,
        entries: 0,
        subdirs: 0,
    }
}

#[test]
fn maintain_steps_retire_installed_generation_and_reclaim_orphans() {
    let temp = Temp::new();
    let db = temp.db();
    db.open_workspace([30; 32]).unwrap();
    assert!(db.maintenance_idle().unwrap());
    assert!(!db.maintenance_pending());

    // Create two files with payload in generation 1.
    let src = db.acquire_base_source(1).unwrap();
    let p1 = db
        .apply(
            src,
            &Changes {
                inodes: vec![file_inode(10, 1, 64), file_inode(11, 1, 64)],
                write: Some(PayloadWrite {
                    serial: 10,
                    offset: 0,
                    data: Arc::from(&[1u8; 64][..]),
                }),
                ..Changes::default()
            },
        )
        .unwrap();
    db.reply_attempted(p1).unwrap();
    let p2 = db
        .apply(
            src,
            &Changes {
                inodes: vec![file_inode(11, 1, 64)],
                write: Some(PayloadWrite {
                    serial: 11,
                    offset: 0,
                    data: Arc::from(&[2u8; 64][..]),
                }),
                ..Changes::default()
            },
        )
        .unwrap();
    db.reply_attempted(p2).unwrap();
    db.release_base_source(src).unwrap();

    // Capture and install: enqueues retirement of generation 1.
    let capture = db.capture().unwrap();
    db.install(capture, [31; 32]).unwrap();
    assert!(db.maintenance_pending());
    assert!(!db.maintenance_idle().unwrap());

    let mut steps = 0usize;
    let mut cursor = MaintenanceCursor::default();
    while let Some(step) = db.maintain(cursor).unwrap() {
        steps += 1;
        cursor = step.cursor;
        assert!(steps < 128, "reclaim drain should be bounded");
    }
    assert!(steps > 0);
    assert!(db.maintenance_idle().unwrap());
    assert!(!db.maintenance_pending());

    let res = db.resources().unwrap();
    assert_eq!(res.counts.inode_rows, 0);
    assert_eq!(res.counts.payload_cells, 0);
    assert_eq!(res.counts.maintenance_targets, 0);
}

#[test]
fn maintain_reclaims_failed_capture_and_closed_orphan() {
    let temp = Temp::new();
    let db = temp.db();
    db.open_workspace([32; 32]).unwrap();

    // Write file, capture, unlink while open, then resolve_failed_capture.
    let src = db.acquire_base_source(1).unwrap();
    let p1 = db
        .apply(
            src,
            &Changes {
                inodes: vec![file_inode(40, 1, 32)],
                write: Some(PayloadWrite {
                    serial: 40,
                    offset: 0,
                    data: Arc::from(&[0x55; 32][..]),
                }),
                ..Changes::default()
            },
        )
        .unwrap();
    db.reply_attempted(p1).unwrap();
    db.release_base_source(src).unwrap();

    let capture = db.capture().unwrap();
    let src2 = db.acquire_base_source(2).unwrap();
    let open = db
        .open_file(src2, 1, &file_inode(40, 1, 32), false)
        .unwrap();
    let p2 = db
        .apply(
            src2,
            &Changes {
                inodes: vec![file_inode(40, 0, 32)],
                ..Changes::default()
            },
        )
        .unwrap();
    db.reply_attempted(p2).unwrap();
    db.release_base_source(src2).unwrap();

    db.resolve_failed_capture(capture).unwrap();
    let mut cursor = MaintenanceCursor::default();
    while let Some(step) = db.maintain(cursor).unwrap() {
        cursor = step.cursor;
    }
    assert_eq!(db.state().unwrap().consolidating, None);
    assert_eq!(db.resources().unwrap().open.orphan_files, 1);

    db.close_file(open).unwrap();
    let mut cursor = MaintenanceCursor::default();
    while let Some(step) = db.maintain(cursor).unwrap() {
        cursor = step.cursor;
    }
    assert!(db.maintenance_idle().unwrap());
    let end = db.resources().unwrap();
    assert_eq!(end.open.orphan_files, 0);
    assert_eq!(end.counts.payload_cells, 0);

    // Closing the workspace reports CleanupState::Queued once no consumers remain.
    assert_eq!(db.cleanup_state().unwrap(), CleanupState::Live);
    db.close().unwrap();
    assert_eq!(db.cleanup_state().unwrap(), CleanupState::Queued);
}
