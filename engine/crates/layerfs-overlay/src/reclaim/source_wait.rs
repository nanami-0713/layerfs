//! Indexed snapshot-source readiness and bounded orphan cell moves.
use super::ready::WAKE_ORPHAN;
use crate::{reclaim::Item, Overlay, OverlayResult, StatementKind};
pub(crate) const GENERATION_WINDOW: &str =
    "SELECT kind,resource FROM cleanup_task INDEXED BY cleanup_task_generation
    WHERE target=?1 AND kind IN(1,3,7) AND (kind,resource)>(?2,?3)
    ORDER BY kind,resource LIMIT 64";
impl Overlay {
    /// Whether an orphan that reads layer `gen` must still wait for it: a
    /// capture has not settled it, or a captured reader holds it. Parking and
    /// waking share this one rule.
    pub(crate) fn orphan_source_awaited(&self, gen: i64) -> OverlayResult<bool> {
        Ok(self.state()?.captured.is_some_and(|g| g.0 == gen) || self.generation_held(gen)?)
    }
    pub(crate) fn wake_orphan_sources(&self, gen: i64) -> OverlayResult<()> {
        // Orphans woken while the layer is awaited wait again at their next
        // turn, and the rows they leave keep this wake pending: the drain after
        // the job that settled the capture never ends. The release that ends
        // the wait wakes them (`wake_generation`).
        if self.orphan_source_awaited(gen)? {
            return Ok(());
        }
        if self
            .open
            .borrow()
            .waits
            .rows
            .range((gen, 0)..=(gen, i64::MAX))
            .next()
            .is_some()
        {
            self.enqueue(WAKE_ORPHAN, 0, gen)?;
        }
        Ok(())
    }
    pub(crate) fn wake_orphan_step(&self, item: &Item) -> OverlayResult<(u64, u64, bool)> {
        let rows = self
            .open
            .borrow()
            .waits
            .rows
            .range((item.target, 0)..=(item.target, i64::MAX))
            .take(64)
            .map(|(key, _)| key.1)
            .collect::<Vec<_>>();
        for serial in &rows {
            self.wake_orphan(*serial)?;
            let mut state = self.open.borrow_mut();
            state.waits.remove((item.target, *serial));
        }
        if rows.is_empty() {
            self.finish_item(item)?;
        }
        Ok((rows.len() as u64, 0, rows.is_empty()))
    }
    pub(crate) fn wake_generation_step(&self, item: &Item) -> OverlayResult<(u64, u64, bool)> {
        let rows = self.query(
            StatementKind::Reclaim,
            GENERATION_WINDOW,
            &[&item.target, &item.cursor, &item.aux],
            32,
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
        )?;
        for (kind, resource) in &rows {
            self.execute(
                StatementKind::Reclaim,
                "UPDATE cleanup_task SET ready=1 WHERE kind=?1 AND resource=?2 AND target=?3",
                &[kind, resource, &item.target],
                32,
            )?;
        }
        if let Some((kind, resource)) = rows.last() {
            self.advance_item(item, 0, *kind, *resource, &[])?;
        } else {
            self.finish_item(item)?;
        }
        Ok((rows.len() as u64, 0, rows.is_empty()))
    }
}

#[cfg(test)]
mod tests {
    use super::super::ready::WAKE_GENERATION;
    use super::*;
    use crate::{
        reclaim::{ORPHAN, RETIRE},
        Changes, Inode, InodeKind, MaintenanceCursor, PayloadWrite, ProfileConfig,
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
                "layerfs-unit-source-wait-{tag}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir(&dir).unwrap();
            let db =
                Overlay::create(&dir.join("overlay.sqlite"), ProfileConfig::default()).unwrap();
            db.open_workspace([11; 32]).unwrap();
            (Self(dir), db)
        }
    }
    impl Drop for TempDb {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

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
    fn orphan_source_awaited_reflects_capture_and_reader_holds() {
        let (_dir, db) = TempDb::new("awaited");
        let source = db.acquire_base_source(1).unwrap();
        let pub1 = db
            .apply(
                source,
                &Changes {
                    inodes: vec![file_inode(7, 1, 4)],
                    write: Some(PayloadWrite {
                        serial: 7,
                        offset: 0,
                        data: Arc::from(&b"abcd"[..]),
                    }),
                    ..Changes::default()
                },
            )
            .unwrap();
        db.reply_attempted(pub1).unwrap();
        db.release_base_source(source).unwrap();

        assert!(!db.orphan_source_awaited(1).unwrap());

        let capture = db.capture().unwrap();
        assert!(db.orphan_source_awaited(capture.generation.0).unwrap());

        let reader = db.acquire_captured_reader(capture, 1).unwrap();
        db.install(capture, [12; 32]).unwrap();
        // Still awaited because captured reader holds the generation.
        assert!(db.orphan_source_awaited(capture.generation.0).unwrap());

        db.release_captured_reader(reader).unwrap();
        assert!(!db.orphan_source_awaited(capture.generation.0).unwrap());
    }

    #[test]
    fn wake_orphan_sources_and_step_drain_parked_waits() {
        let (_dir, db) = TempDb::new("wake-orphan");
        let source = db.acquire_base_source(1).unwrap();
        let pub1 = db
            .apply(
                source,
                &Changes {
                    inodes: vec![file_inode(8, 1, 5)],
                    write: Some(PayloadWrite {
                        serial: 8,
                        offset: 0,
                        data: Arc::from(&b"hello"[..]),
                    }),
                    ..Changes::default()
                },
            )
            .unwrap();
        db.reply_attempted(pub1).unwrap();
        db.release_base_source(source).unwrap();

        let capture = db.capture().unwrap();
        let gen = capture.generation.0;

        // Open and unlink file while capture holds generation 1.
        let src2 = db.acquire_base_source(2).unwrap();
        let open = db.open_file(src2, 1, &file_inode(8, 1, 5), true).unwrap();
        let pub2 = db
            .apply(
                src2,
                &Changes {
                    inodes: vec![file_inode(8, 0, 5)],
                    ..Changes::default()
                },
            )
            .unwrap();
        db.reply_attempted(pub2).unwrap();
        db.release_base_source(src2).unwrap();

        // Drain so the orphan parks in open.waits.
        let mut cursor = MaintenanceCursor::default();
        while let Some(step) = db.maintain(cursor).unwrap() {
            cursor = step.cursor;
        }
        assert!(db.open.borrow().waits.rows.contains_key(&(gen, 8)));

        // Calling wake_orphan_sources while still awaited is a no-op.
        db.atomic_cleanup(|| db.wake_orphan_sources(gen)).unwrap();
        assert!(db.open.borrow().waits.rows.contains_key(&(gen, 8)));

        // Settle capture without reader: wake_orphan_sources enqueues WAKE_ORPHAN.
        db.install(capture, [13; 32]).unwrap();
        // Run wake_orphan_step directly via maintain and verify waits drain to empty.
        let mut cursor = MaintenanceCursor::default();
        while let Some(step) = db.maintain(cursor).unwrap() {
            cursor = step.cursor;
        }
        assert!(db.open.borrow().waits.rows.is_empty());

        db.close_file(open).unwrap();
        let mut cursor = MaintenanceCursor::default();
        while let Some(step) = db.maintain(cursor).unwrap() {
            cursor = step.cursor;
        }
        assert!(db.maintenance_idle().unwrap());
    }

    #[test]
    fn wake_generation_step_marks_held_tasks_ready_and_finishes() {
        let (_dir, db) = TempDb::new("wake-gen");
        db.atomic_cleanup(|| {
            // Insert two held cleanup tasks targeting generation 5 (RETIRE=3) and a WAKE_GENERATION item.
            db.execute(
                StatementKind::Reclaim,
                "INSERT INTO cleanup_task(kind,resource,target,ready) VALUES(?1,10,5,0),(?1,20,5,0)",
                &[&RETIRE],
                16,
            )?;
            // Also insert an unrelated ORPHAN task (kind=2) which must not be touched by GENERATION_WINDOW.
            db.execute(
                StatementKind::Reclaim,
                "INSERT INTO cleanup_task(kind,resource,target,ready) VALUES(?1,30,5,0)",
                &[&ORPHAN],
                16,
            )?;
            db.enqueue(WAKE_GENERATION, 0, 5)?;

            let item = Item {
                kind: WAKE_GENERATION,
                resource: 0,
                target: 5,
                phase: 0,
                cursor: -1,
                aux: -1,
                name: Vec::new(),
            };
            let (rows, _, done) = db.wake_generation_step(&item)?;
            assert_eq!(rows, 2);
            assert!(!done);

            let item2 = Item {
                kind: WAKE_GENERATION,
                resource: 0,
                target: 5,
                phase: 0,
                cursor: RETIRE,
                aux: 20,
                name: Vec::new(),
            };
            let (rows2, _, done2) = db.wake_generation_step(&item2)?;
            assert_eq!(rows2, 0);
            assert!(done2);

            let ready_count: i64 = db.query(
                StatementKind::Reclaim,
                "SELECT COUNT(*) FROM cleanup_task WHERE target=5 AND kind=?1 AND ready=1",
                &[&RETIRE],
                8,
                |r| r.get(0),
            )?[0];
            assert_eq!(ready_count, 2);

            let orphan_ready: i64 = db.query(
                StatementKind::Reclaim,
                "SELECT ready FROM cleanup_task WHERE kind=?1 AND resource=30 AND target=5",
                &[&ORPHAN],
                8,
                |r| r.get(0),
            )?[0];
            assert_eq!(orphan_ready, 0);
            Ok(())
        })
        .unwrap();
    }
}
