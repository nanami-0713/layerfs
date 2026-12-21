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
        mtime_seconds: 100,
        mtime_nanoseconds: 200,
        nlink: 1,
        size,
        inherited_cutoff: 0,
        born: 0,
        entries: 0,
        subdirs: 0,
    }
}

#[test]
fn compound_apply_source_rows_directory_windows_and_predecessors() {
    let temp = Temp::new();
    let db = temp.db();
    db.open_workspace([3; 32]).unwrap();

    // Empty-overlay shortcut before any write.
    assert!(!db.overlay_write_seen());
    assert_eq!(db.inode(10).unwrap(), None);
    assert_eq!(db.directory_entry(1, b"alpha").unwrap(), None);

    let src = db.acquire_base_source(1).unwrap();
    {
        let rows = db.source_rows(src).unwrap();
        assert_eq!(rows.inode(10).unwrap(), None);
        assert_eq!(
            rows.name(1, b"alpha").unwrap(),
            NameLayers {
                active_inherited: None,
                active: None,
                lower: None,
            }
        );
    }

    // Apply two files + two directory entries + rename predecessor hint.
    let p1 = db
        .apply(
            src,
            &Changes {
                created: Some(10),
                inodes: vec![file_inode(10, 5), file_inode(11, 5)],
                directory_entries: vec![
                    DirectoryEntryChange {
                        parent: 1,
                        name: b"alpha".to_vec(),
                        binding: Binding::Bound {
                            serial: 10,
                            inherited: false,
                        },
                    },
                    DirectoryEntryChange {
                        parent: 1,
                        name: b"beta".to_vec(),
                        binding: Binding::Bound {
                            serial: 11,
                            inherited: true,
                        },
                    },
                ],
                write: Some(PayloadWrite {
                    serial: 10,
                    offset: 0,
                    data: Arc::from(&b"hello"[..]),
                }),
                predecessor: Some((10, 11)),
                ..Changes::default()
            },
        )
        .unwrap();
    db.reply_attempted(p1).unwrap();
    assert!(db.overlay_write_seen());

    // Verify inode & directory entry lookups.
    assert_eq!(db.inode(10).unwrap().unwrap().size, 5);
    assert_eq!(
        db.directory_entry(1, b"alpha").unwrap().unwrap().serial,
        Some(10)
    );
    assert_eq!(
        db.source_directory_entry(src, 1, b"beta")
            .unwrap()
            .unwrap()
            .serial,
        Some(11)
    );

    let active_gen = db.state().unwrap().active;
    let all_entries = db
        .source_directory_entries(src, 1, active_gen, None)
        .unwrap();
    assert_eq!(all_entries.len(), 2);
    let after_alpha = db
        .source_directory_entries(src, 1, active_gen, Some(b"alpha"))
        .unwrap();
    assert_eq!(after_alpha.len(), 1);
    assert_eq!(after_alpha[0].name, b"beta");

    let window = db.source_directory_entry_window(src, 1, None).unwrap();
    assert_eq!(window.active.len(), 2);
    assert!(window.captured.is_empty());

    // Verify SourceRows sees active layers.
    {
        let rows = db.source_rows(src).unwrap();
        assert_eq!(rows.inode(10).unwrap().unwrap().serial, 10);
        let layers = rows.name(1, b"alpha").unwrap();
        assert_eq!(layers.active, Some(Some(10)));
        assert_eq!(layers.lower, None);
    }

    // Creating an already-existing serial fails the whole job and rolls back.
    let dup_err = db
        .apply(
            src,
            &Changes {
                created: Some(10),
                inodes: vec![file_inode(10, 999)],
                ..Changes::default()
            },
        )
        .unwrap_err();
    assert!(matches!(
        dup_err,
        OverlayError::Sql(_) | OverlayError::Invalid(_)
    ));
    assert_eq!(db.inode(10).unwrap().unwrap().size, 5);

    db.release_base_source(src).unwrap();

    // Capture and verify predecessor is recorded for the captured generation.
    let capture = db.capture().unwrap();
    let reader = db.acquire_captured_reader(capture, 1).unwrap();
    let preds = db.captured_predecessors(reader, &[10]).unwrap();
    assert_eq!(preds, vec![Some(11)]);
    db.release_captured_reader(reader).unwrap();
}

#[test]
fn publish_and_layered_names_across_capture_boundary() {
    let temp = Temp::new();
    let db = temp.db();
    db.open_workspace([4; 32]).unwrap();

    let p1 = db
        .publish(
            &file_inode(30, 3),
            Some(&DirectoryEntry {
                inherited: false,
                parent: 1,
                name: b"file".to_vec(),
                serial: Some(30),
            }),
            None,
        )
        .unwrap();
    db.reply_attempted(p1).unwrap();

    let _capture = db.capture().unwrap();

    // Remove the entry in active generation 2: active holds whiteout, lower holds binding.
    let src2 = db.acquire_base_source(2).unwrap();
    let p2 = db
        .apply(
            src2,
            &Changes {
                directory_entries: vec![DirectoryEntryChange {
                    parent: 1,
                    name: b"file".to_vec(),
                    binding: Binding::Removed { inherited: false },
                }],
                ..Changes::default()
            },
        )
        .unwrap();
    db.reply_attempted(p2).unwrap();

    let rows = db.source_rows(src2).unwrap();
    let layers = rows.name(1, b"file").unwrap();
    assert_eq!(layers.active, Some(None));
    assert_eq!(layers.lower, Some(Some(30)));

    let window = db.source_directory_entry_window(src2, 1, None).unwrap();
    assert_eq!(window.active.len(), 1);
    assert_eq!(window.captured.len(), 1);
    db.release_base_source(src2).unwrap();
}
