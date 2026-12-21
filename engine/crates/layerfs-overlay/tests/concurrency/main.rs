#[path = "../support/mod.rs"]
mod support;

use layerfs_overlay::*;
use std::sync::{Arc, Barrier};
use std::thread;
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

#[test]
fn concurrent_reply_tickets_settle_pending_and_last_across_threads() {
    let temp = Temp::new();
    let db = temp.db();
    db.open_workspace([40; 32]).unwrap();
    let src = db.acquire_base_source(1).unwrap();

    const THREADS: usize = 16;
    let mut publications = Vec::with_capacity(THREADS);
    for i in 0..THREADS {
        let p = db
            .apply(
                src,
                &Changes {
                    inodes: vec![file_inode(100 + i as u64, 4)],
                    ..Changes::default()
                },
            )
            .unwrap();
        publications.push(p);
    }
    db.release_base_source(src).unwrap();

    let tickets = db.reply_tickets();
    let barrier = Arc::new(Barrier::new(THREADS));
    let mut handles = Vec::with_capacity(THREADS);
    for publication in publications {
        let tickets = Arc::clone(&tickets);
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            barrier.wait();
            tickets.attempted(publication).unwrap()
        }));
    }

    let mut pending = 0usize;
    let mut last = 0usize;
    let mut watched = 0usize;
    for handle in handles {
        match handle.join().unwrap() {
            Settled::Pending => pending += 1,
            Settled::Last => last += 1,
            Settled::Watched => watched += 1,
        }
    }
    assert_eq!(pending, THREADS - 1);
    assert_eq!(last, 1);
    assert_eq!(watched, 0);
    assert!(db.capture_ready().unwrap());
}

#[test]
fn concurrent_reply_tickets_settle_watched_when_capture_observes_pending() {
    let temp = Temp::new();
    let db = temp.db();
    db.open_workspace([41; 32]).unwrap();
    let src = db.acquire_base_source(1).unwrap();

    const THREADS: usize = 12;
    let mut publications = Vec::with_capacity(THREADS);
    for i in 0..THREADS {
        let p = db
            .apply(
                src,
                &Changes {
                    inodes: vec![file_inode(200 + i as u64, 8)],
                    ..Changes::default()
                },
            )
            .unwrap();
        publications.push(p);
    }
    db.release_base_source(src).unwrap();

    // Owner calls capture_ready() while replies are pending: sets watched flag and returns false.
    assert!(!db.capture_ready().unwrap());
    assert!(matches!(
        db.capture(),
        Err(OverlayError::ReplyAttemptsPending)
    ));

    let tickets = db.reply_tickets();
    let barrier = Arc::new(Barrier::new(THREADS));
    let mut handles = Vec::with_capacity(THREADS);
    for publication in publications {
        let tickets = Arc::clone(&tickets);
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            barrier.wait();
            tickets.attempted(publication).unwrap()
        }));
    }

    let mut pending = 0usize;
    let mut watched = 0usize;
    let mut last = 0usize;
    for handle in handles {
        match handle.join().unwrap() {
            Settled::Pending => pending += 1,
            Settled::Watched => watched += 1,
            Settled::Last => last += 1,
        }
    }
    assert_eq!(pending, THREADS - 1);
    assert_eq!(watched, 1);
    assert_eq!(last, 0);

    // Capture now succeeds immediately.
    let capture = db.capture().unwrap();
    assert_eq!(capture.generation.number(), 1);
}

#[test]
fn concurrent_duplicate_attempt_allows_exactly_one_winner_and_rejects_stale_engine() {
    let temp = Temp::new();
    let db1 = temp.db();
    db1.open_workspace([42; 32]).unwrap();
    let db2 = Overlay::create(&temp.0.join("other.sqlite"), ProfileConfig::default()).unwrap();
    db2.open_workspace([43; 32]).unwrap();

    let src1 = db1.acquire_base_source(1).unwrap();
    let pub1 = db1
        .apply(
            src1,
            &Changes {
                inodes: vec![file_inode(300, 1)],
                ..Changes::default()
            },
        )
        .unwrap();
    db1.release_base_source(src1).unwrap();

    let src2 = db2.acquire_base_source(1).unwrap();
    let pub2 = db2
        .apply(
            src2,
            &Changes {
                inodes: vec![file_inode(301, 1)],
                ..Changes::default()
            },
        )
        .unwrap();
    db2.release_base_source(src2).unwrap();

    const RACERS: usize = 8;
    let tickets1 = db1.reply_tickets();
    let barrier = Arc::new(Barrier::new(RACERS + 2));
    let mut handles = Vec::new();

    // RACERS threads race to settle pub1 on tickets1: exactly 1 succeeds, others get Stale.
    for _ in 0..RACERS {
        let tickets = Arc::clone(&tickets1);
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            barrier.wait();
            tickets.attempted(pub1)
        }));
    }
    // Two threads attempt stale engine publication (pub2 on tickets1): both get Stale.
    for _ in 0..2 {
        let tickets = Arc::clone(&tickets1);
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            barrier.wait();
            tickets.attempted(pub2)
        }));
    }

    let mut winners = 0usize;
    let mut stale = 0usize;
    for handle in handles {
        match handle.join().unwrap() {
            Ok(Settled::Last) => winners += 1,
            Err(OverlayError::Stale) => stale += 1,
            other => panic!("unexpected result: {other:?}"),
        }
    }
    assert_eq!(winners, 1);
    assert_eq!(stale, RACERS + 1);

    // Cleanly settle pub2 on db2.
    assert_eq!(db2.reply_tickets().attempted(pub2).unwrap(), Settled::Last);
}

#[test]
fn rollback_withdraws_issued_ticket_and_never_blocks_capture() {
    let temp = Temp::new();
    let db = temp.db();
    db.open_workspace([44; 32]).unwrap();
    let src = db.acquire_base_source(1).unwrap();

    // Create serial 400 cleanly.
    let p1 = db
        .apply(
            src,
            &Changes {
                created: Some(400),
                inodes: vec![file_inode(400, 4)],
                ..Changes::default()
            },
        )
        .unwrap();

    // Trigger a failing apply (duplicate created serial 400): transaction rolls back and withdraws any ticket.
    let err = db
        .apply(
            src,
            &Changes {
                created: Some(400),
                inodes: vec![file_inode(400, 8)],
                ..Changes::default()
            },
        )
        .unwrap_err();
    assert!(matches!(
        err,
        OverlayError::Sql(_) | OverlayError::Invalid(_)
    ));
    db.release_base_source(src).unwrap();

    // Only p1 should remain pending.
    assert_eq!(db.pending_publications(0).unwrap(), vec![p1]);
    let tickets = db.reply_tickets();
    assert_eq!(tickets.attempted(p1).unwrap(), Settled::Last);
    assert!(db.capture_ready().unwrap());
    let _capture = db.capture().unwrap();
}

#[test]
fn sibling_thread_panic_does_not_disrupt_concurrent_ticket_settlement() {
    let temp = Temp::new();
    let db = temp.db();
    db.open_workspace([45; 32]).unwrap();
    let src = db.acquire_base_source(1).unwrap();

    let mut publications = Vec::new();
    for i in 0..8 {
        publications.push(
            db.apply(
                src,
                &Changes {
                    inodes: vec![file_inode(500 + i, 2)],
                    ..Changes::default()
                },
            )
            .unwrap(),
        );
    }
    db.release_base_source(src).unwrap();

    let tickets = db.reply_tickets();
    let barrier = Arc::new(Barrier::new(9));

    let first = publications[0];
    let panic_tickets = Arc::clone(&tickets);
    let panic_barrier = Arc::clone(&barrier);
    let panicker = thread::spawn(move || {
        panic_barrier.wait();
        let _ = panic_tickets.attempted(first);
        panic!("simulated replying thread crash");
    });

    let mut handles = Vec::new();
    for &p in &publications[1..] {
        let t = Arc::clone(&tickets);
        let b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            b.wait();
            t.attempted(p).unwrap()
        }));
    }

    // Wait for barrier release from main thread too.
    barrier.wait();
    assert!(panicker.join().is_err());

    let mut settled = Vec::new();
    for h in handles {
        settled.push(h.join().unwrap());
    }
    assert_eq!(settled.len(), 7);
    assert!(db.pending_publications(0).unwrap().is_empty());
    assert!(db.capture_ready().unwrap());
}
