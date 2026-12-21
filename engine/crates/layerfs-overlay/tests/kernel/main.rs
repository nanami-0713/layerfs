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

fn dir_inode(serial: u64, entries: u64, subdirs: u64) -> Inode {
    Inode {
        serial,
        kind: InodeKind::Directory,
        mode: 0o755,
        mtime_seconds: 1,
        mtime_nanoseconds: 2,
        nlink: 2 + subdirs,
        size: 0,
        inherited_cutoff: 0,
        born: 0,
        entries,
        subdirs,
    }
}

#[test]
fn kernel_mount_visits_mutation_read_writeback_and_revoke() {
    let temp = Temp::new();
    let db = temp.db();
    db.open_workspace([7; 32]).unwrap();

    // Create a named kernel mount rooted at serial 1.
    let mount = db.create_kernel_mount_named(1, true).unwrap();
    assert_eq!(mount.root_serial(), 1);
    assert_eq!(db.retained_kernel_mount().unwrap(), Some(mount));
    assert_eq!(
        db.kernel_mount_state(mount).unwrap(),
        KernelMountState::Live
    );

    // Mutate via kernel visit to create a subdirectory (serial 2) under root (1).
    let applied_dir = db
        .mutate_kernel_visit(mount, 1, 1, None, |_rows, _open| {
            Ok(Some((
                Changes {
                    created: Some(2),
                    inodes: vec![dir_inode(2, 0, 0)],
                    directory_entries: vec![DirectoryEntryChange {
                        parent: 1,
                        name: b"sub".to_vec(),
                        binding: Binding::Bound {
                            serial: 2,
                            inherited: false,
                        },
                    }],
                    ..Changes::default()
                },
                KernelEffect::Entry {
                    serial: 2,
                    parent: 1,
                    directory: true,
                },
            )))
        })
        .unwrap()
        .unwrap();
    db.reply_attempted(applied_dir.publication).unwrap();

    // Verify kernel ancestry chain for directory 2.
    let ancestors = db.kernel_ancestors(mount, 2).unwrap();
    assert_eq!(ancestors.len(), 1);
    assert_eq!(ancestors[0].serial, 2);
    assert_eq!(ancestors[0].parent, 1);
    assert_eq!(ancestors[0].name, b"sub");

    // Mutate via kernel visit to create and open a writable regular file (serial 3) under dir 2.
    let applied_file = db
        .mutate_kernel_visit(mount, 2, 2, None, |_rows, _open| {
            Ok(Some((
                Changes {
                    created: Some(3),
                    inodes: vec![file_inode(3, 5)],
                    directory_entries: vec![DirectoryEntryChange {
                        parent: 2,
                        name: b"note.txt".to_vec(),
                        binding: Binding::Bound {
                            serial: 3,
                            inherited: false,
                        },
                    }],
                    write: Some(PayloadWrite {
                        serial: 3,
                        offset: 0,
                        data: Arc::from(&b"hello"[..]),
                    }),
                    ..Changes::default()
                },
                KernelEffect::Open {
                    serial: 3,
                    parent: 2,
                    writable: true,
                },
            )))
        })
        .unwrap()
        .unwrap();
    db.reply_attempted(applied_file.publication).unwrap();
    let handle = applied_file.file.expect("open file handle");
    assert_eq!(handle.serial(), 3);

    // Verify kernel_file, writeback queries, kernel_names, and read_kernel_visit.
    let fetched = db.kernel_file(mount, 3, handle.owner_id()).unwrap();
    assert_eq!(fetched, handle);
    assert_eq!(db.writable_kernel_files().unwrap(), vec![3]);
    assert_eq!(db.kernel_write_handles().unwrap(), vec![3]);
    assert_eq!(db.kernel_referenced(&[3, 99]).unwrap(), vec![3]);
    assert_eq!(
        db.kernel_referenced_since(&[3], &[3]).unwrap(),
        Vec::<u64>::new()
    );
    let names = db.kernel_names(&[3]).unwrap();
    assert_eq!(names.len(), 1);
    assert_eq!(names[0].serial, 3);

    let (root, local) = db
        .read_kernel_visit(mount, 3, Some(handle.owner_id()), 0, 16)
        .unwrap();
    assert_eq!(root, [7; 32]);
    assert_eq!(local.unwrap().data, b"hello");

    // Watch renames: renaming a writable open file causes capture() to return RenamedWhileOpen.
    db.watch_renames().unwrap();
    let renamed = db
        .mutate_kernel_visit(mount, 3, 2, None, |_rows, _open| {
            Ok(Some((
                Changes {
                    directory_entries: vec![
                        DirectoryEntryChange {
                            parent: 2,
                            name: b"note.txt".to_vec(),
                            binding: Binding::Removed { inherited: false },
                        },
                        DirectoryEntryChange {
                            parent: 2,
                            name: b"note2.txt".to_vec(),
                            binding: Binding::Bound {
                                serial: 3,
                                inherited: false,
                            },
                        },
                    ],
                    ..Changes::default()
                },
                KernelEffect::None,
            )))
        })
        .unwrap()
        .unwrap();
    db.reply_attempted(renamed.publication).unwrap();
    assert!(matches!(db.capture(), Err(OverlayError::RenamedWhileOpen)));

    // Reset rename watch, close file, forget lookups, and revoke mount.
    db.watch_renames().unwrap();
    db.kernel_close_file(mount, 3, handle.owner_id()).unwrap();
    assert!(db.writable_kernel_files().unwrap().is_empty());

    db.kernel_forget(mount, 3, 1).unwrap();
    db.kernel_forget(mount, 2, 1).unwrap();
    db.revoke_kernel_mount(mount).unwrap();
    assert_eq!(
        db.kernel_mount_state(mount).unwrap(),
        KernelMountState::Revoked
    );
    assert_eq!(db.retained_kernel_mount().unwrap(), Some(mount));
}

#[test]
fn kernel_directory_open_read_cookies_and_close() {
    let temp = Temp::new();
    let db = temp.db();
    db.open_workspace([8; 32]).unwrap();
    let mount = db.create_kernel_mount(1).unwrap();

    // Populate two entries under root (1).
    let src = db.acquire_base_source(1).unwrap();
    let p = db
        .apply(
            src,
            &Changes {
                inodes: vec![file_inode(10, 1), file_inode(11, 2)],
                directory_entries: vec![
                    DirectoryEntryChange {
                        parent: 1,
                        name: b"aaa".to_vec(),
                        binding: Binding::Bound {
                            serial: 10,
                            inherited: false,
                        },
                    },
                    DirectoryEntryChange {
                        parent: 1,
                        name: b"bbb".to_vec(),
                        binding: Binding::Bound {
                            serial: 11,
                            inherited: false,
                        },
                    },
                ],
                ..Changes::default()
            },
        )
        .unwrap();
    db.reply_attempted(p).unwrap();
    db.release_base_source(src).unwrap();

    // Open root directory via opendir_kernel_visit.
    let obs = db.opendir_kernel_visit(mount, 100, 1, |_rows, _src| {
        Ok(KernelDecision::Finished {
            inode: Some(dir_inode(1, 2, 0)),
            value: (),
        })
    });
    assert!(obs.result.is_ok());
    let dir = obs.directory_candidate.expect("directory handle");
    assert_eq!(dir.serial(), 1);

    // Read directory from offset 0, offer cookies, and publish them.
    let page = db
        .read_kernel_directory_visit(mount, 1, dir.owner_id(), 0, None, true)
        .unwrap();
    assert_eq!(*page.cursor(), KernelDirectoryCursor::Start);
    assert_eq!(page.local.active.len(), 2);

    let offer = db.offer_kernel_cookies(&page).unwrap();
    db.publish_kernel_cookies(&offer, &[b"aaa".to_vec(), b"bbb".to_vec()])
        .unwrap();

    // Reading at cookie for "aaa" resumes after "aaa".
    let page2 = db
        .read_kernel_directory_visit(mount, 1, dir.owner_id(), offer.first(), None, false)
        .unwrap();
    assert_eq!(page2.cursor().after_name(), Some(&b"aaa"[..]));

    // Close directory handle and verify clean disposal.
    db.close_kernel_directory(mount, 1, dir.owner_id()).unwrap();
    db.revoke_kernel_mount(mount).unwrap();
}
