#[path = "../support/mod.rs"]
mod support;

use layerfs_overlay::*;
use std::sync::Arc;
use support::fixture::Temp;

fn file_inode(serial: u64, size: u64) -> Inode {
    Inode {
        serial,
        kind: InodeKind::File,
        mode: 0o644,
        mtime_seconds: 1,
        mtime_nanoseconds: 2,
        nlink: 1,
        size,
        inherited_cutoff: 0,
        born: 0,
        entries: 0,
        subdirs: 0,
    }
}

fn symlink_inode(serial: u64, size: u64) -> Inode {
    Inode {
        serial,
        kind: InodeKind::Symlink,
        mode: 0o777,
        mtime_seconds: 1,
        mtime_nanoseconds: 2,
        nlink: 1,
        size,
        inherited_cutoff: 0,
        born: 0,
        entries: 0,
        subdirs: 0,
    }
}

fn drain(db: &Overlay) {
    let mut cursor = MaintenanceCursor::default();
    while let Some(step) = db.maintain(cursor).unwrap() {
        cursor = step.cursor;
    }
}

#[test]
fn capture_read_install_and_overlap_lifecycle() {
    let temp = Temp::new();
    let db = temp.db();
    db.open_workspace([1; 32]).unwrap();
    assert!(db.capture_ready().unwrap());
    assert_eq!(db.retained_capture().unwrap(), None);

    let src = db.acquire_base_source(1).unwrap();
    let p1 = db
        .apply(
            src,
            &Changes {
                inodes: vec![file_inode(10, 12), symlink_inode(11, 6)],
                directory_entries: vec![
                    DirectoryEntryChange {
                        parent: 1,
                        name: b"a.txt".to_vec(),
                        binding: Binding::Bound {
                            serial: 10,
                            inherited: false,
                        },
                    },
                    DirectoryEntryChange {
                        parent: 1,
                        name: b"link".to_vec(),
                        binding: Binding::Bound {
                            serial: 11,
                            inherited: false,
                        },
                    },
                ],
                write: Some(PayloadWrite {
                    serial: 10,
                    offset: 0,
                    data: Arc::from(&b"hello world!"[..]),
                }),
                ..Changes::default()
            },
        )
        .unwrap();

    // Pending reply blocks capture and shows up in pending_publications.
    assert!(!db.capture_ready().unwrap());
    assert_eq!(db.pending_publications(0).unwrap(), vec![p1]);
    assert!(matches!(
        db.capture(),
        Err(OverlayError::ReplyAttemptsPending)
    ));

    db.reply_attempted(p1).unwrap();
    assert!(db.pending_publications(0).unwrap().is_empty());

    // Write symlink target bytes via cell (symlinks store targets in one cell).
    let mut cell_data = Box::new([0u8; CELL_BYTES]);
    cell_data[..6].copy_from_slice(b"target");
    let mut cell_mask = Box::new([0u8; MASK_BYTES]);
    cell_mask[0] = 0b0011_1111;
    let p2 = db
        .apply(
            src,
            &Changes {
                inodes: vec![symlink_inode(11, 6)],
                cell: Some((
                    11,
                    Cell {
                        offset: 0,
                        data: cell_data,
                        validity: cell_mask,
                    },
                )),
                ..Changes::default()
            },
        )
        .unwrap();
    db.reply_attempted(p2).unwrap();
    db.release_base_source(src).unwrap();

    // Capture seals generation 1 and advances active to generation 2.
    assert!(db.capture_ready().unwrap());
    let capture = db.capture().unwrap();
    assert_eq!(capture.generation.number(), 1);
    assert_eq!(db.retained_capture().unwrap(), Some(capture));
    assert!(matches!(db.capture(), Err(OverlayError::CaptureInFlight)));

    // Inspect captured inodes, directory entries, runs, and symlink via reader.
    let inodes = db.captured_inodes(capture, 0).unwrap();
    assert_eq!(
        inodes.iter().map(|i| i.serial).collect::<Vec<_>>(),
        vec![10, 11]
    );
    let entries = db.captured_directory_entries(capture, None).unwrap();
    assert_eq!(entries.len(), 2);

    let reader = db.acquire_captured_reader(capture, 1).unwrap();
    assert_eq!(db.reader_symlink(reader, 11).unwrap(), b"target");

    let mut cursor = CapturedRunCursor::new(reader, 10, 0, 12).unwrap();
    let mut got_window = false;
    for _ in 0..8 {
        match db.captured_run_step(cursor).unwrap().step {
            CapturedRunStep::Continue(next) => cursor = next,
            CapturedRunStep::Window { read, next } => {
                assert_eq!(read.data, b"hello world!");
                got_window = true;
                cursor = next;
            }
            CapturedRunStep::End => break,
            other => panic!("unexpected CapturedRunStep: {other:?}"),
        }
    }
    assert!(got_window);

    // Active generation mutation creates overlap on serial 10.
    let src2 = db.acquire_base_source(2).unwrap();
    let p3 = db
        .apply(
            src2,
            &Changes {
                inodes: vec![file_inode(10, 12)],
                directory_entries: vec![DirectoryEntryChange {
                    parent: 1,
                    name: b"b.txt".to_vec(),
                    binding: Binding::Bound {
                        serial: 10,
                        inherited: false,
                    },
                }],
                ..Changes::default()
            },
        )
        .unwrap();
    db.reply_attempted(p3).unwrap();

    assert_eq!(db.active_overlap(&[10, 11]).unwrap(), vec![10]);
    assert_eq!(db.active_inodes(0).unwrap().len(), 1);
    assert_eq!(db.active_directory_entries(None).unwrap().len(), 1);

    // BaseSource open on old base blocks install_ready and install.
    assert!(!db.install_ready(capture).unwrap());
    assert!(matches!(
        db.install(capture, [2; 32]),
        Err(OverlayError::BaseSourcesPending)
    ));
    db.release_base_source(src2).unwrap();
    assert!(db.install_ready(capture).unwrap());

    db.install(capture, [2; 32]).unwrap();
    assert_eq!(db.state().unwrap().base_root, [2; 32]);
    assert_eq!(db.retained_capture().unwrap(), None);

    // Installing again with stale capture is rejected.
    assert!(matches!(
        db.install(capture, [3; 32]),
        Err(OverlayError::Stale)
    ));

    db.release_captured_reader(reader).unwrap();
    drain(&db);
    assert!(db.maintenance_idle().unwrap());
}

#[test]
fn failed_capture_blocks_new_capture_while_consolidating_until_folded() {
    let temp = Temp::new();
    let db = temp.db();
    db.open_workspace([5; 32]).unwrap();

    let src = db.acquire_base_source(1).unwrap();
    let p = db
        .apply(
            src,
            &Changes {
                inodes: vec![file_inode(20, 4)],
                write: Some(PayloadWrite {
                    serial: 20,
                    offset: 0,
                    data: Arc::from(&b"data"[..]),
                }),
                ..Changes::default()
            },
        )
        .unwrap();
    db.reply_attempted(p).unwrap();
    db.release_base_source(src).unwrap();

    let capture = db.capture().unwrap();
    db.resolve_failed_capture(capture).unwrap();
    assert_eq!(db.state().unwrap().consolidating, Some(capture.generation));

    // While consolidating, a new capture is refused.
    assert!(!db.capture_ready().unwrap());
    assert!(matches!(db.capture(), Err(OverlayError::Consolidating)));

    drain(&db);
    assert!(db.maintenance_idle().unwrap());
    assert_eq!(db.state().unwrap().consolidating, None);
    assert!(db.capture_ready().unwrap());
    assert!(db.inode(20).unwrap().is_some());
}
