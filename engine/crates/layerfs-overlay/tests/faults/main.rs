#![cfg(feature = "fault-injection")]

#[path = "../support/mod.rs"]
mod support;

use layerfs_overlay::fault::{DeviceFullOutcome, FaultGuard, SqlFault, StatementFault};
use layerfs_overlay::*;
use std::{error::Error, sync::Arc};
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

fn apply_file(
    db: &Overlay,
    src: BaseSource,
    serial: u64,
    data: &[u8],
) -> OverlayResult<Publication> {
    db.apply(
        src,
        &Changes {
            inodes: vec![file_inode(serial, 1, data.len() as u64)],
            write: Some(PayloadWrite {
                serial,
                offset: 0,
                data: Arc::from(data),
            }),
            ..Changes::default()
        },
    )
}

#[test]
fn unsafe_database_states_quarantine_overlay_and_block_all_subsequent_calls() {
    for fault in [
        SqlFault::SystemIoFailure,
        SqlFault::DatabaseCorrupt,
        SqlFault::NotADatabase,
    ] {
        let temp = Temp::new();
        let db = temp.db();
        db.open_workspace([50; 32]).unwrap();
        let src = db.acquire_base_source(1).unwrap();

        let guard = FaultGuard::new();
        guard.on_statement(StatementFault {
            kind: Some(StatementKind::Inode),
            sql_contains: None,
            skip: 0,
            error: fault,
        });

        let err = apply_file(&db, src, 10, b"payload").unwrap_err();
        assert!(
            matches!(
                err,
                OverlayError::Uncertain {
                    completion: None,
                    ..
                }
            ),
            "fault {fault:?} should return Uncertain without completion, got {err:?}"
        );
        assert!(db.quarantined(), "fault {fault:?} must quarantine overlay");
        drop(guard);

        // Every subsequent operation must return OverlayError::Quarantined.
        assert!(matches!(db.state(), Err(OverlayError::Quarantined)));
        assert!(matches!(db.pages(), Err(OverlayError::Quarantined)));
        assert!(matches!(db.allocation(), Err(OverlayError::Quarantined)));
        assert!(matches!(
            db.maintain(MaintenanceCursor::default()),
            Err(OverlayError::Quarantined)
        ));
        assert!(matches!(
            apply_file(&db, src, 11, b"after"),
            Err(OverlayError::Quarantined)
        ));
    }
}

#[test]
fn capacity_io_on_write_returns_nospace_when_device_full_and_quarantines_otherwise() {
    // 1. SQLITE_IOERR_WRITE and SQLITE_IOERR_TRUNCATE with full device -> rollback + NoSpace, not quarantined.
    for fault in [SqlFault::IoErrWrite, SqlFault::IoErrTruncate] {
        let temp = Temp::new();
        let db = temp.db();
        db.open_workspace([51; 32]).unwrap();
        let src = db.acquire_base_source(1).unwrap();

        let guard = FaultGuard::new();
        guard
            .on_statement(StatementFault {
                kind: Some(StatementKind::Payload),
                sql_contains: None,
                skip: 0,
                error: fault,
            })
            .set_device_full(DeviceFullOutcome::Full);

        let err = apply_file(&db, src, 20, b"capacity").unwrap_err();
        assert!(
            matches!(err, OverlayError::NoSpace { .. }) && err.is_no_space(),
            "expected NoSpace for {fault:?}, got {err:?}"
        );
        assert!(
            !db.quarantined(),
            "{fault:?} on full device must not quarantine"
        );
        assert!(guard.is_empty());
        drop(guard);

        // Transaction rolled back cleanly: inode 20 does not exist, no pending publications, subsequent writes succeed.
        assert_eq!(db.inode(20).unwrap(), None);
        assert!(db.pending_publications(0).unwrap().is_empty());
        let p = apply_file(&db, src, 20, b"recovered").unwrap();
        db.reply_attempted(p).unwrap();
        assert_eq!(db.inode(20).unwrap().unwrap().size, 9);
        db.release_base_source(src).unwrap();
    }

    // 2. SQLITE_IOERR_WRITE with non-full device -> quarantined + Uncertain(completion: None).
    {
        let temp = Temp::new();
        let db = temp.db();
        db.open_workspace([52; 32]).unwrap();
        let src = db.acquire_base_source(1).unwrap();

        let guard = FaultGuard::new();
        guard
            .on_statement(StatementFault {
                kind: Some(StatementKind::Payload),
                sql_contains: None,
                skip: 0,
                error: SqlFault::IoErrWrite,
            })
            .on_device_full(0, DeviceFullOutcome::NotFull);

        let err = apply_file(&db, src, 21, b"nonfull").unwrap_err();
        assert!(matches!(
            err,
            OverlayError::Uncertain {
                completion: None,
                ..
            }
        ));
        assert!(!err.is_no_space());
        assert!(db.quarantined());
    }

    // 3. SQLITE_IOERR_WRITE when device_full() itself errors -> quarantined + Uncertain(completion: Some(observation)).
    {
        let temp = Temp::new();
        let db = temp.db();
        db.open_workspace([53; 32]).unwrap();
        let src = db.acquire_base_source(1).unwrap();

        let guard = FaultGuard::new();
        guard
            .on_statement(StatementFault {
                kind: Some(StatementKind::Payload),
                sql_contains: None,
                skip: 0,
                error: SqlFault::IoErrWrite,
            })
            .on_device_full(0, DeviceFullOutcome::Error("statvfs failed".into()));

        let err = apply_file(&db, src, 22, b"obsfail").unwrap_err();
        assert!(matches!(
            err,
            OverlayError::Uncertain {
                completion: Some(_),
                ..
            }
        ));
        assert!(db.quarantined());
    }

    // 4. SQLITE_IOERR_WRITE on a read-only statement (!self.writing()) -> quarantined, never NoSpace.
    {
        let temp = Temp::new();
        let db = temp.db();
        db.open_workspace([54; 32]).unwrap();

        let guard = FaultGuard::new();
        guard
            .on_statement(StatementFault {
                kind: Some(StatementKind::Startup),
                sql_contains: Some("PRAGMA main.page_count".into()),
                skip: 0,
                error: SqlFault::IoErrWrite,
            })
            .on_device_full(0, DeviceFullOutcome::Full);

        let err = db.pages().unwrap_err();
        assert!(matches!(
            err,
            OverlayError::Uncertain {
                completion: None,
                ..
            }
        ));
        assert!(db.quarantined());
    }
}

#[test]
fn commit_and_rollback_failures_quarantine_or_rollback_as_contracted() {
    // 1. DiskFull at COMMIT -> rolls back, withdraws tickets, does NOT quarantine.
    {
        let temp = Temp::new();
        let db = temp.db();
        db.open_workspace([55; 32]).unwrap();
        let src = db.acquire_base_source(1).unwrap();

        let guard = FaultGuard::new();
        guard.on_statement(StatementFault {
            kind: Some(StatementKind::Commit),
            sql_contains: Some("COMMIT".into()),
            skip: 0,
            error: SqlFault::DiskFull,
        });

        let err = apply_file(&db, src, 30, b"commit-full").unwrap_err();
        assert!(err.is_sqlite_full());
        assert!(err.is_no_space());
        assert!(!db.quarantined());
        drop(guard);

        assert_eq!(db.inode(30).unwrap(), None);
        assert!(db.pending_publications(0).unwrap().is_empty());
        db.release_base_source(src).unwrap();
    }

    // 2. SQLITE_IOERR_WRITE at COMMIT with full device -> rolls back, withdraws tickets, returns NoSpace.
    {
        let temp = Temp::new();
        let db = temp.db();
        db.open_workspace([56; 32]).unwrap();
        let src = db.acquire_base_source(1).unwrap();

        let guard = FaultGuard::new();
        guard
            .on_statement(StatementFault {
                kind: Some(StatementKind::Commit),
                sql_contains: Some("COMMIT".into()),
                skip: 0,
                error: SqlFault::IoErrWrite,
            })
            .on_device_full(0, DeviceFullOutcome::Full);

        let err = apply_file(&db, src, 31, b"commit-ioerr").unwrap_err();
        assert!(matches!(err, OverlayError::NoSpace { .. }));
        assert!(!db.quarantined());
        drop(guard);

        assert_eq!(db.inode(31).unwrap(), None);
        assert!(db.pending_publications(0).unwrap().is_empty());
        db.release_base_source(src).unwrap();
    }

    // 3. Non-capacity COMMIT failure (SQLITE_ERROR) -> quarantines and returns Uncertain.
    {
        let temp = Temp::new();
        let db = temp.db();
        db.open_workspace([57; 32]).unwrap();
        let src = db.acquire_base_source(1).unwrap();

        let guard = FaultGuard::new();
        guard.on_statement(StatementFault {
            kind: Some(StatementKind::Commit),
            sql_contains: Some("COMMIT".into()),
            skip: 0,
            error: SqlFault::SqlError,
        });

        let err = apply_file(&db, src, 32, b"commit-err").unwrap_err();
        assert!(matches!(
            err,
            OverlayError::Uncertain {
                completion: None,
                ..
            }
        ));
        assert!(db.quarantined());
    }

    // 4. ROLLBACK failure after DiskFull -> quarantines and retains both cause and completion.
    {
        let temp = Temp::new();
        let db = temp.db();
        db.open_workspace([58; 32]).unwrap();
        let src = db.acquire_base_source(1).unwrap();

        let guard = FaultGuard::new();
        guard
            .on_statement(StatementFault {
                kind: Some(StatementKind::Payload),
                sql_contains: None,
                skip: 0,
                error: SqlFault::DiskFull,
            })
            .on_statement(StatementFault {
                kind: Some(StatementKind::Rollback),
                sql_contains: Some("ROLLBACK".into()),
                skip: 0,
                error: SqlFault::SystemIoFailure,
            });

        let err = apply_file(&db, src, 33, b"rollback-err").unwrap_err();
        assert!(matches!(
            err,
            OverlayError::Uncertain {
                completion: Some(_),
                ..
            }
        ));
        assert!(db.quarantined());
    }
}

#[test]
fn allocation_state_failures_quarantine_directly_and_post_rollback() {
    // 1. Direct Overlay::allocation() failure -> quarantines + Uncertain(completion: None).
    {
        let temp = Temp::new();
        let db = temp.db();
        db.open_workspace([59; 32]).unwrap();

        let guard = FaultGuard::new();
        guard.on_allocation_state(0, "stat failed");

        let err = db.allocation().unwrap_err();
        assert!(matches!(
            err,
            OverlayError::Uncertain {
                completion: None,
                ..
            }
        ));
        assert!(db.quarantined());
    }

    // 2. Post-rollback allocation.state() failure in Overlay::transaction() -> quarantines + Uncertain(completion: Some).
    {
        let temp = Temp::new();
        let db = temp.db();
        db.open_workspace([60; 32]).unwrap();
        let src = db.acquire_base_source(1).unwrap();

        let guard = FaultGuard::new();
        guard
            .on_statement(StatementFault {
                kind: Some(StatementKind::Payload),
                sql_contains: None,
                skip: 0,
                error: SqlFault::DiskFull,
            })
            .on_allocation_state(0, "post-rollback stat failed");

        let err = apply_file(&db, src, 40, b"post-rollback").unwrap_err();
        assert!(matches!(
            err,
            OverlayError::Uncertain {
                completion: Some(_),
                ..
            }
        ));
        assert!(db.quarantined());
    }
}

#[test]
fn close_database_file_refusal_retains_close_failure_custody() {
    let temp = Temp::new();
    let path = temp.0.join("close-refuse.sqlite");
    let db = Overlay::create(&path, ProfileConfig::default()).unwrap();
    db.open_workspace([61; 32]).unwrap();

    let guard = FaultGuard::new();
    guard.on_close_refusal(SqlFault::SqlError);

    let Err(err) = db.close_database_file() else {
        panic!("expected close refusal");
    };
    match &err {
        OverlayError::Uncertain { cause, completion } => {
            assert!(completion.is_none());
            match cause.as_ref() {
                OverlayError::Close(failure) => {
                    let debug = format!("{failure:?}");
                    assert!(debug.contains("retained; no close replay"));
                    assert!(cause.source().is_some());
                }
                other => panic!("expected OverlayError::Close, got {other:?}"),
            }
        }
        other => panic!("expected OverlayError::Uncertain, got {other:?}"),
    }
    assert!(
        path.exists(),
        "failed close must retain database file on disk"
    );
}

#[test]
fn copy_template_observed_failure_custody_retains_destination_and_work() {
    let temp = Temp::new();
    let template_path = temp.0.join("tmpl.sqlite");
    let tmpl = Overlay::create(&template_path, ProfileConfig::default()).unwrap();
    tmpl.close_database().unwrap();

    // Inject Startup SQL failure during copy_template_observed schema readback.
    let dest_path = temp.0.join("dest-fault.sqlite");
    let guard = FaultGuard::new();
    guard.on_statement(StatementFault {
        kind: Some(StatementKind::Startup),
        sql_contains: Some("PRAGMA user_version".into()),
        skip: 0,
        error: SqlFault::DatabaseCorrupt,
    });

    let creation =
        Overlay::copy_template_observed(&dest_path, ProfileConfig::default(), &template_path);
    assert!(matches!(creation.result, Err(OverlayError::Sql(_))));
    assert_eq!(creation.work.file_create_calls, 1);
    assert_eq!(creation.work.file_copy_calls, 1);
    assert!(creation.work.copied_bytes > 0);
    assert!(creation.work.allocation_state.as_ref().unwrap().is_ok());
    assert!(
        dest_path.exists(),
        "failed copy_template_observed must retain destination artifact in custody"
    );
    drop(guard);

    // Missing template still retains the created destination file in custody.
    let missing_dest = temp.0.join("dest-missing-tmpl.sqlite");
    let missing = Overlay::copy_template_observed(
        &missing_dest,
        ProfileConfig::default(),
        &temp.0.join("does-not-exist.sqlite"),
    );
    assert!(matches!(missing.result, Err(OverlayError::Io(_))));
    assert_eq!(missing.work.file_create_calls, 1);
    assert_eq!(missing.work.file_copy_calls, 0);
    assert!(missing_dest.exists());
}

#[test]
fn mid_step_io_faults_during_fold_namespace_preserve_resumability_or_quarantine() {
    // 1. Recoverable NoSpace during fold_namespace phase 0 (entry transfer) -> rolls back and later maintain completes cleanly.
    {
        let temp = Temp::new();
        let db = temp.db();
        db.open_workspace([62; 32]).unwrap();
        let src = db.acquire_base_source(1).unwrap();
        let p = db
            .apply(
                src,
                &Changes {
                    inodes: vec![file_inode(70, 1, 8)],
                    directory_entries: vec![DirectoryEntryChange {
                        parent: 1,
                        name: b"folded".to_vec(),
                        binding: Binding::Bound {
                            serial: 70,
                            inherited: false,
                        },
                    }],
                    write: Some(PayloadWrite {
                        serial: 70,
                        offset: 0,
                        data: Arc::from(&b"12345678"[..]),
                    }),
                    ..Changes::default()
                },
            )
            .unwrap();
        db.reply_attempted(p).unwrap();
        db.release_base_source(src).unwrap();

        let capture = db.capture().unwrap();
        db.resolve_failed_capture(capture).unwrap();

        let guard = FaultGuard::new();
        guard
            .on_statement(StatementFault {
                kind: Some(StatementKind::DirectoryEntry),
                sql_contains: Some("INSERT INTO fs_entry".into()),
                skip: 0,
                error: SqlFault::IoErrWrite,
            })
            .set_device_full(DeviceFullOutcome::Full);

        let err = db.maintain(MaintenanceCursor::default()).unwrap_err();
        assert!(matches!(err, OverlayError::NoSpace { .. }));
        assert!(!db.quarantined());
        drop(guard);

        // Subsequent maintain resumes and finishes the fold cleanly.
        let mut cursor = MaintenanceCursor::default();
        while let Some(step) = db.maintain(cursor).unwrap() {
            cursor = step.cursor;
        }
        assert!(db.maintenance_idle().unwrap());
        assert_eq!(db.state().unwrap().consolidating, None);
        assert_eq!(
            db.directory_entry(1, b"folded").unwrap().unwrap().serial,
            Some(70)
        );
    }

    // 2. Non-capacity I/O fault during fold_namespace phase 1 -> quarantines overlay.
    {
        let temp = Temp::new();
        let db = temp.db();
        db.open_workspace([63; 32]).unwrap();
        let src = db.acquire_base_source(1).unwrap();
        let p = apply_file(&db, src, 71, b"fold-quarantine").unwrap();
        db.reply_attempted(p).unwrap();
        db.release_base_source(src).unwrap();

        let capture = db.capture().unwrap();
        db.resolve_failed_capture(capture).unwrap();

        let guard = FaultGuard::new();
        guard.on_statement(StatementFault {
            kind: Some(StatementKind::Inode),
            sql_contains: Some("fs_inode".into()),
            skip: 0,
            error: SqlFault::SystemIoFailure,
        });

        // First step advances empty phase 0 -> phase 1; second step hits the fault in phase 1.
        let mut cursor = MaintenanceCursor::default();
        let mut hit_fault = false;
        for _ in 0..8 {
            match db.maintain(cursor) {
                Ok(Some(step)) => cursor = step.cursor,
                Ok(None) => break,
                Err(err) => {
                    assert!(matches!(err, OverlayError::Uncertain { .. }));
                    hit_fault = true;
                    break;
                }
            }
        }
        assert!(hit_fault, "expected fold_namespace phase 1 to hit fault");
        assert!(db.quarantined());
    }
}

#[test]
fn mid_step_io_fault_during_wake_orphan_step_rolls_back_open_waits_or_quarantines() {
    let temp = Temp::new();
    let db = temp.db();
    db.open_workspace([64; 32]).unwrap();

    // Write file in generation 1, capture, then open & unlink in generation 2 so orphan parks in open.waits.
    let src = db.acquire_base_source(1).unwrap();
    let p1 = apply_file(&db, src, 80, b"orphan-data").unwrap();
    db.reply_attempted(p1).unwrap();
    db.release_base_source(src).unwrap();

    let capture = db.capture().unwrap();
    let src2 = db.acquire_base_source(2).unwrap();
    let open = db.open_file(src2, 1, &file_inode(80, 1, 11), true).unwrap();
    let p2 = db
        .apply(
            src2,
            &Changes {
                inodes: vec![file_inode(80, 0, 11)],
                ..Changes::default()
            },
        )
        .unwrap();
    db.reply_attempted(p2).unwrap();
    db.release_base_source(src2).unwrap();

    // Drain until orphan is parked in open.waits.
    let mut cursor = MaintenanceCursor::default();
    while let Some(step) = db.maintain(cursor).unwrap() {
        cursor = step.cursor;
    }
    assert_eq!(db.resources().unwrap().open.generation_waits, 1);

    // Install capture -> enqueues WAKE_ORPHAN.
    db.install(capture, [65; 32]).unwrap();

    // Inject recoverable NoSpace during wake_orphan_step's cleanup_task UPDATE.
    let guard = FaultGuard::new();
    guard
        .on_statement(StatementFault {
            kind: Some(StatementKind::Reclaim),
            sql_contains: Some("UPDATE cleanup_task SET ready=1".into()),
            skip: 0,
            error: SqlFault::IoErrWrite,
        })
        .set_device_full(DeviceFullOutcome::Full);

    let mut cursor = MaintenanceCursor::default();
    let mut saw_nospace = false;
    for _ in 0..16 {
        match db.maintain(cursor) {
            Ok(Some(step)) => cursor = step.cursor,
            Ok(None) => break,
            Err(err) => {
                assert!(matches!(err, OverlayError::NoSpace { .. }));
                saw_nospace = true;
                break;
            }
        }
    }
    assert!(saw_nospace, "expected wake_orphan_step to hit NoSpace");
    assert!(!db.quarantined());
    // Because the transaction rolled back, the open.waits entry was restored!
    assert_eq!(db.resources().unwrap().open.generation_waits, 1);
    drop(guard);

    // Next maintain drain wakes the orphan cleanly.
    let mut cursor = MaintenanceCursor::default();
    while let Some(step) = db.maintain(cursor).unwrap() {
        cursor = step.cursor;
    }
    assert_eq!(db.resources().unwrap().open.generation_waits, 0);

    db.close_file(open).unwrap();
    let mut cursor = MaintenanceCursor::default();
    while let Some(step) = db.maintain(cursor).unwrap() {
        cursor = step.cursor;
    }
    assert!(db.maintenance_idle().unwrap());
}
