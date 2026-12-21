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

fn dir_inode(serial: u64) -> Inode {
    Inode {
        serial,
        kind: InodeKind::Directory,
        mode: 0o755,
        mtime_seconds: 1,
        mtime_nanoseconds: 2,
        nlink: 2,
        size: 0,
        inherited_cutoff: 0,
        born: 0,
        entries: 0,
        subdirs: 0,
    }
}

#[test]
fn open_file_counts_close_and_disposals() {
    let temp = Temp::new();
    let db = temp.db();
    db.open_workspace([14; 32]).unwrap();

    let initial = db.resources().unwrap().open;
    assert_eq!(initial.values().iter().sum::<u64>(), 0);

    let src = db.acquire_base_source(1).unwrap();
    assert_eq!(db.state().unwrap().base_readers, 1);

    let f1 = db.open_file(src, 10, &file_inode(7, 1, 4), true).unwrap();
    let f2 = db.open_file(src, 11, &file_inode(7, 1, 4), false).unwrap();
    let counts = db.resources().unwrap().open;
    assert_eq!(counts.file_handles, 2);
    assert_eq!(counts.file_custody, 1);

    // Duplicate request key is refused and leaves open counts unchanged.
    assert!(matches!(
        db.open_file(src, 10, &file_inode(7, 1, 4), true),
        Err(OverlayError::Invalid(_))
    ));
    assert_eq!(db.resources().unwrap().open.file_handles, 2);

    // Closing f1 and f2 restores open counts to zero.
    db.close_file(f1).unwrap();
    assert_eq!(db.resources().unwrap().open.file_handles, 1);
    db.close_file(f2).unwrap();
    assert_eq!(db.resources().unwrap().open.file_handles, 0);

    // Closing again returns Stale.
    assert!(matches!(db.close_file(f2), Err(OverlayError::Stale)));

    db.release_base_source(src).unwrap();
    assert_eq!(db.state().unwrap().base_readers, 0);
}

#[test]
fn open_state_rolls_back_on_failed_mutation_and_tracks_directory_disposals() {
    let temp = Temp::new();
    let db = temp.db();
    db.open_workspace([15; 32]).unwrap();
    let mount = db.create_kernel_mount_named(1, true).unwrap();

    // Open root directory, publish a cookie page, then close it to observe OpenDisposals.
    let obs = db.opendir_kernel_visit(mount, 1, 1, |_rows, _src| {
        Ok(KernelDecision::Finished {
            inode: Some(dir_inode(1)),
            value: (),
        })
    });
    let dir = obs.directory_candidate.unwrap();
    assert_eq!(db.resources().unwrap().open.directory_handles, 1);

    let page = db
        .read_kernel_directory_visit(mount, 1, dir.owner_id(), 0, None, false)
        .unwrap();
    let offer = db.offer_kernel_cookies(&page).unwrap();
    db.publish_kernel_cookies(&offer, &[b"x".to_vec()]).unwrap();
    assert_eq!(db.resources().unwrap().open.cookie_pages, 1);
    db.close_kernel_directory(mount, 1, dir.owner_id()).unwrap();
    assert_eq!(db.resources().unwrap().open.directory_handles, 0);
    assert_eq!(db.resources().unwrap().open.cookie_pages, 0);

    // Drain disposals (ensures take_open_disposals returns and resets the queue).
    let _disposals = db.take_open_disposals();
    let _empty = db.take_open_disposals();

    // A failed mutate_kernel_visit (creating an existing serial) must roll back open-file acquisition.
    let src = db.acquire_base_source(1).unwrap();
    let p = db
        .apply(
            src,
            &Changes {
                created: Some(50),
                inodes: vec![file_inode(50, 1, 3)],
                write: Some(PayloadWrite {
                    serial: 50,
                    offset: 0,
                    data: Arc::from(&b"abc"[..]),
                }),
                ..Changes::default()
            },
        )
        .unwrap();
    db.reply_attempted(p).unwrap();
    db.release_base_source(src).unwrap();

    let err = db
        .mutate_kernel_visit(mount, 99, 1, None, |_rows, _open| {
            Ok(Some((
                Changes {
                    created: Some(50),
                    inodes: vec![file_inode(50, 1, 3)],
                    ..Changes::default()
                },
                KernelEffect::Open {
                    serial: 50,
                    parent: 1,
                    writable: true,
                },
            )))
        })
        .unwrap_err();
    assert!(matches!(
        err,
        OverlayError::Sql(_) | OverlayError::Invalid(_)
    ));
    assert_eq!(db.resources().unwrap().open.file_handles, 0);
    assert!(db.writable_kernel_files().unwrap().is_empty());

    db.revoke_kernel_mount(mount).unwrap();
}
