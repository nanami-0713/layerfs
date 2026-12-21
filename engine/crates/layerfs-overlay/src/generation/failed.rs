//! Definite failure resolution and bounded cell/name transfer into active state.
use crate::{
    db::integer,
    inode,
    reclaim::{Item, FOLD, PAGE, RETIRE},
    sql, Capture, Generation, Overlay, OverlayError, OverlayResult, StatementKind,
};

impl Overlay {
    /// Releases an exact capture only after definite nonpublication and caller
    /// fencing. Unknown stage/transition/discard must retain original custody.
    /// This performs fixed metadata work; payload composition is maintained.
    pub fn resolve_failed_capture(&self, capture: Capture) -> OverlayResult<()> {
        self.atomic_cleanup(|| {
            self.checked_capture(capture)?;
            if self.state()?.closed {
                return Err(OverlayError::Closed);
            };
            self.change_state(|state| {
                state.consolidating = state.captured;
                state.captured = None;
                state.captured_revision = None;
                Ok(())
            })?;
            self.wake_orphan_sources(capture.generation.0)?;
            self.enqueue(FOLD, 0, capture.generation.0)
        })
    }
    pub(crate) fn fold_namespace(&self, item: &Item) -> OverlayResult<(u64, u64, bool)> {
        let state = self.state()?;
        if state.closed {
            self.hold_item(item)?;
            return Ok((0, 0, false));
        }
        if state.consolidating != Some(Generation(item.target)) {
            return Err(OverlayError::Stale);
        }
        if item.phase == 0 {
            let row = self
                .query(
                    StatementKind::Reclaim,
                    "SELECT parent,name,inode,inherited FROM fs_entry INDEXED BY fs_entry_capture
                WHERE generation=?1 AND (parent,name)>(?2,?3) ORDER BY parent,name LIMIT 1",
                    &[&item.target, &item.cursor, &item.name],
                    24 + item.name.len() as u64,
                    |r| {
                        Ok((
                            r.get::<_, i64>(0)?,
                            r.get::<_, Vec<u8>>(1)?,
                            r.get::<_, Option<i64>>(2)?,
                            r.get::<_, bool>(3)?,
                        ))
                    },
                )?
                .pop();
            if let Some((parent, name, serial, inherited)) = row {
                let active = self
                    .query(
                        StatementKind::DirectoryEntry,
                        sql::DIRECTORY_ENTRY_ACTIVE,
                        &[&parent, &name, &state.active.0],
                        24 + name.len() as u64,
                        |r| r.get::<_, Option<i64>>(0),
                    )?
                    .pop();
                let final_serial = active.unwrap_or(serial);
                let delta = if final_serial.is_some() || inherited {
                    self.execute(
                        StatementKind::DirectoryEntry,
                        sql::DIRECTORY_ENTRY_PUT,
                        &[&parent, &name, &state.active.0, &final_serial, &inherited],
                        33 + name.len() as u64,
                    )?;
                    i64::from(active.is_none())
                } else if active.is_some() {
                    self.execute(
                        StatementKind::DirectoryEntry,
                        sql::DIRECTORY_ENTRY_DROP,
                        &[&parent, &name, &state.active.0],
                        24 + name.len() as u64,
                    )?;
                    -1
                } else {
                    0
                };
                if delta != 0 {
                    self.dirty_counts(0, delta)?;
                }
                self.execute(
                    StatementKind::Reclaim,
                    sql::DIRECTORY_ENTRY_DROP,
                    &[&parent, &name, &item.target],
                    24 + name.len() as u64,
                )?;
                self.advance_item(item, 0, parent, -1, &name)?;
                return Ok((1, name.len() as u64, false));
            }
            self.advance_item(item, 1, 0, -1, &[])?;
            return Ok((0, 0, false));
        }
        let lower=self.query(StatementKind::Inode,
            "SELECT inode,kind,mode,mtime_seconds,mtime_nanoseconds,nlink,size,inherited_cutoff,born,entries,subdirs
             FROM fs_inode INDEXED BY fs_inode_capture WHERE generation=?1 AND inode>=?2 ORDER BY inode LIMIT 1",
            &[&item.target,&item.cursor],24,inode::decode)?.pop();
        let Some(lower) = lower else {
            self.change_state(|state| {
                state.consolidating = None;
                Ok(())
            })?;
            self.enqueue(RETIRE, 0, item.target)?;
            self.finish_item(item)?;
            return Ok((0, 0, true));
        };
        let serial = integer(lower.serial)?;
        if self.orphan_holds(serial, item.target)? {
            // The independent orphan retains bytes; the namespace still needs
            // its zero-reference metadata over an unchanged immutable base.
            if lower.nlink == 0
                && self
                    .layers(serial, state.active.0, state.active.0 - 1)?
                    .is_empty()
            {
                self.put_inode(&state, &lower)?;
                self.dirty_counts(1, 0)?;
            }
            if let Some(next) = serial.checked_add(1) {
                self.advance_item(item, 1, next, -1, &[])?;
                return Ok((1, 0, false));
            }
            // The maximum representable serial is already the last key.
            self.change_state(|state| {
                state.consolidating = None;
                Ok(())
            })?;
            self.enqueue(RETIRE, 0, item.target)?;
            self.finish_item(item)?;
            return Ok((1, 0, true));
        }
        let layers = self.layers(serial, state.active.0, state.installed)?;
        let bottom = layers
            .iter()
            .find(|layer| layer.gen == item.target)
            .ok_or(OverlayError::Stale)?;
        let top = match layers.first().filter(|layer| layer.gen == state.active.0) {
            Some(layer) => *layer,
            None => {
                let (_, layer) = self.put_inode(&state, &lower)?;
                self.dirty_counts(1, 0)?;
                layer
            }
        };
        let cell = self
            .query(
                StatementKind::Reclaim,
                "SELECT cell_offset FROM fs_data
            WHERE inode=?1 AND generation=?2 AND cell_offset>?3 ORDER BY cell_offset LIMIT 1",
                &[
                    &serial,
                    &item.target,
                    &if serial == item.cursor { item.aux } else { -1 },
                ],
                32,
                |r| r.get::<_, i64>(0),
            )?
            .pop();
        if let Some(cell) = cell {
            // One row a step: it moves, or its effective bytes are merged
            // below the active ones, and it leaves the folded layer.
            let bytes = if top.nlink == 0 {
                self.execute(
                    StatementKind::Reclaim,
                    sql::CELL_DROP,
                    &[&serial, &item.target, &cell],
                    32,
                )?;
                0
            } else {
                self.transfer_row(serial, bottom, &top, cell)?
            };
            self.advance_item(item, 1, serial, cell, &[])?;
            return Ok((1, bytes, false));
        }
        // Its cells have left the folded layer: its pieces follow, one step
        // each, or go with a file the active generation has unlinked.
        if bottom.referenced {
            let moved = if top.nlink == 0 {
                self.drop_pieces(serial, item.target, PAGE.rows)? != 0
            } else {
                self.transfer_piece(serial, bottom, &top)?
            };
            if moved {
                return Ok((1, 0, false));
            }
        }
        self.execute(
            StatementKind::Inode,
            "UPDATE fs_inode SET inherited_cutoff=min(inherited_cutoff,?3)
            WHERE inode=?1 AND generation=?2",
            &[&serial, &top.gen, &integer(bottom.cutoff)?],
            32,
        )?;
        self.drop_inode(StatementKind::Reclaim, serial, item.target)?;
        self.advance_item(item, 1, serial, -1, &[])?;
        Ok((1, 0, false))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Binding, Changes, ClaimedRange, DirectoryEntryChange, Inode, InodeKind, MaintenanceCursor,
        PayloadWrite, ProfileConfig, WriteClaims, CELL_BYTES,
    };
    use std::{
        path::PathBuf,
        sync::{
            atomic::{AtomicU64, Ordering},
            Arc,
        },
    };

    struct TempDb(PathBuf);
    impl TempDb {
        fn new(tag: &str) -> (Self, Overlay) {
            static NEXT: AtomicU64 = AtomicU64::new(1);
            let dir = std::env::temp_dir().join(format!(
                "layerfs-unit-failed-{tag}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir(&dir).unwrap();
            let db =
                Overlay::create(&dir.join("overlay.sqlite"), ProfileConfig::default()).unwrap();
            db.open_workspace([21; 32]).unwrap();
            (Self(dir), db)
        }
    }
    impl Drop for TempDb {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn file_inode(serial: u64, nlink: u64, size: u64, cutoff: u64) -> Inode {
        Inode {
            serial,
            kind: InodeKind::File,
            mode: 0o644,
            mtime_seconds: 1,
            mtime_nanoseconds: 2,
            nlink,
            size,
            inherited_cutoff: cutoff,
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
    fn fold_namespace_transfers_entries_inodes_cells_and_pieces_and_honors_active_overrides() {
        let (_dir, db) = TempDb::new("fold-full");
        let src = db.acquire_base_source(1).unwrap();
        let data_block = vec![0xAB; CELL_BYTES * 2];

        // Generation 1: three files + directory entries (one inherited tombstone, one new, one overridden).
        let p1 = db
            .apply(
                src,
                &Changes {
                    inodes: vec![
                        file_inode(10, 1, (CELL_BYTES * 2) as u64, 0),
                        file_inode(11, 1, 16, 16),
                        file_inode(12, 1, 8, 8),
                    ],
                    directory_entries: vec![
                        DirectoryEntryChange {
                            parent: 1,
                            name: b"keep".to_vec(),
                            binding: Binding::Bound {
                                serial: 10,
                                inherited: false,
                            },
                        },
                        DirectoryEntryChange {
                            parent: 1,
                            name: b"drop_non_inherited".to_vec(),
                            binding: Binding::Bound {
                                serial: 11,
                                inherited: false,
                            },
                        },
                    ],
                    write: Some(PayloadWrite {
                        serial: 10,
                        offset: 0,
                        data: Arc::from(data_block.as_slice()),
                    }),
                    claims: Some(Box::new(WriteClaims {
                        source: [99; 32],
                        after: None,
                        ranges: vec![ClaimedRange {
                            offset: 0,
                            length: CELL_BYTES as u64,
                            source_offset: 0,
                        }],
                    })),
                    ..Changes::default()
                },
            )
            .unwrap();
        db.reply_attempted(p1).unwrap();
        let p1b = db
            .apply(
                src,
                &Changes {
                    directory_entries: vec![DirectoryEntryChange {
                        parent: 1,
                        name: b"keep_inherited_tombstone".to_vec(),
                        binding: Binding::Bound {
                            serial: 12,
                            inherited: true,
                        },
                    }],
                    ..Changes::default()
                },
            )
            .unwrap();
        db.reply_attempted(p1b).unwrap();
        db.release_base_source(src).unwrap();

        let capture = db.capture().unwrap();

        // Generation 2 (active): unlink file 11 and tombstone both entries; override part of file 10.
        let src2 = db.acquire_base_source(2).unwrap();
        let p2 = db
            .apply(
                src2,
                &Changes {
                    inodes: vec![
                        file_inode(10, 1, (CELL_BYTES * 2) as u64, 0),
                        file_inode(11, 0, 16, 16),
                        file_inode(12, 0, 8, 8),
                    ],
                    directory_entries: vec![
                        DirectoryEntryChange {
                            parent: 1,
                            name: b"drop_non_inherited".to_vec(),
                            binding: Binding::Removed { inherited: false },
                        },
                        DirectoryEntryChange {
                            parent: 1,
                            name: b"keep_inherited_tombstone".to_vec(),
                            binding: Binding::Removed { inherited: true },
                        },
                    ],
                    write: Some(PayloadWrite {
                        serial: 10,
                        offset: CELL_BYTES as u64,
                        data: Arc::from(&[0xCD; 64][..]),
                    }),
                    ..Changes::default()
                },
            )
            .unwrap();
        db.reply_attempted(p2).unwrap();
        db.release_base_source(src2).unwrap();

        // Fail capture and fold generation 1 into active generation 2.
        db.resolve_failed_capture(capture).unwrap();
        drain(&db);
        assert!(db.maintenance_idle().unwrap());
        assert_eq!(db.state().unwrap().consolidating, None);

        // Verify directory entries after fold:
        // "keep" transferred to active; "drop_non_inherited" removed completely;
        // "keep_inherited_tombstone" retained as tombstone (serial: None).
        assert_eq!(
            db.directory_entry(1, b"keep").unwrap().map(|e| e.serial),
            Some(Some(10))
        );
        assert_eq!(db.directory_entry(1, b"drop_non_inherited").unwrap(), None);
        assert_eq!(
            db.directory_entry(1, b"keep_inherited_tombstone")
                .unwrap()
                .map(|e| e.serial),
            Some(None)
        );

        // Verify file 10 retains both the folded piece/cell and the active override.
        let src3 = db.acquire_base_source(3).unwrap();
        let read = db
            .source_read(src3, 10, CELL_BYTES as u64, 64)
            .unwrap()
            .unwrap();
        assert_eq!(read.data, vec![0xCD; 64]);
        db.release_base_source(src3).unwrap();
    }

    #[test]
    fn fold_namespace_rejects_stale_generation_and_holds_when_closed() {
        let (_dir, db) = TempDb::new("fold-edge");
        let stale_item = Item {
            kind: FOLD,
            resource: 0,
            target: 999,
            phase: 0,
            cursor: 0,
            aux: -1,
            name: Vec::new(),
        };
        let err = db
            .atomic_cleanup(|| db.fold_namespace(&stale_item))
            .unwrap_err();
        assert!(matches!(err, OverlayError::Stale));

        // Closed workspace holds the fold item without advancing it.
        let src = db.acquire_base_source(1).unwrap();
        let p = db
            .apply(
                src,
                &Changes {
                    inodes: vec![file_inode(20, 1, 4, 0)],
                    ..Changes::default()
                },
            )
            .unwrap();
        db.reply_attempted(p).unwrap();
        db.release_base_source(src).unwrap();
        let capture = db.capture().unwrap();
        db.resolve_failed_capture(capture).unwrap();
        db.close().unwrap();

        let item = Item {
            kind: FOLD,
            resource: 0,
            target: capture.generation.0,
            phase: 0,
            cursor: 0,
            aux: -1,
            name: Vec::new(),
        };
        let (rows, bytes, done) = db.atomic_cleanup(|| db.fold_namespace(&item)).unwrap();
        assert_eq!((rows, bytes, done), (0, 0, false));
    }
}
