//! The SQLite engine behind the shared Metadata, Objects and history seams.
use super::session::transaction::Transaction;
use crate::backend::error::BackendError;
use crate::backend::seam::{Column, Param, Record};
use crate::backend::{HistoryStatements, Mechanics};
use layerfs_content::ObjectId;
use layerfs_storage::{
    location::{InodeValueRow, LocatedObject, ObjectLocation, SignatureRow},
    port::{PersistedPack, PersistenceError},
    StoragePolicy,
};

impl HistoryStatements for Transaction<'_> {
    fn history(&self, key: &str, params: Vec<Param>) -> Result<Vec<Record>, BackendError> {
        Transaction::history(self, key, params)
    }
    fn history_arrays(
        &self,
        key: &str,
        columns: Vec<Column>,
    ) -> Option<Result<Vec<Record>, BackendError>> {
        match (key, columns.as_slice()) {
            ("commit_roots_by_ids", [Column::Bytes(ids)]) => Some(sqlite_batch_bytes(
                self,
                r#"SELECT commit_id, root_id FROM "commit" WHERE commit_id IN"#,
                "",
                ids,
            )),
            ("layer_roots_by_ids", [Column::Bytes(ids)]) => Some(sqlite_batch_bytes(
                self,
                "SELECT layer_id, root_id FROM layer WHERE layer_id IN",
                "",
                ids,
            )),
            ("hint_blocks_of_groups", [Column::I64(groups)]) => Some(sqlite_batch_i64(
                self,
                "SELECT grp, body FROM binding_hint_block WHERE grp IN",
                " ORDER BY grp, seq",
                groups,
            )),
            (
                "operator_snapshot_header",
                [Column::Text(project), Column::Int(limit), Column::Bytes(extra_ids)],
            ) => Some(sqlite_snapshot_header(self, project, *limit, extra_ids)),
            ("operator_project_branches", [Column::Text(project), Column::Bytes(ids)]) => {
                Some(sqlite_project_branches(self, project, ids))
            }
            ("operator_commit_windows", [Column::Bytes(heads), Column::Int(limit)]) => {
                Some(sqlite_commit_windows(self, heads, *limit))
            }
            _ => None,
        }
    }
    fn mechanics(&self) -> &dyn Mechanics {
        self
    }
}

fn sqlite_batch_bytes(
    tx: &Transaction<'_>,
    prefix: &str,
    suffix: &str,
    ids: &[Vec<u8>],
) -> Result<Vec<Record>, BackendError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let chunk = tx.input_limit(1, 128, 2)?;
    let mut rows = Vec::with_capacity(ids.len());
    for page in ids.chunks(chunk) {
        let placeholders = std::iter::repeat_n("?", page.len())
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!("{prefix}({placeholders}){suffix}");
        let params = page.iter().cloned().map(Param::Bytes).collect();
        rows.extend(tx.query(&sql, params)?);
    }
    Ok(rows)
}

fn sqlite_batch_i64(
    tx: &Transaction<'_>,
    prefix: &str,
    suffix: &str,
    values: &[i64],
) -> Result<Vec<Record>, BackendError> {
    if values.is_empty() {
        return Ok(Vec::new());
    }
    let chunk = tx.input_limit(1, 128, 2)?;
    let mut rows = Vec::with_capacity(values.len());
    for page in values.chunks(chunk) {
        let placeholders = std::iter::repeat_n("?", page.len())
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!("{prefix}({placeholders}){suffix}");
        let params = page.iter().copied().map(Param::I64).collect();
        rows.extend(tx.query(&sql, params)?);
    }
    Ok(rows)
}

fn sqlite_snapshot_header(
    tx: &Transaction<'_>,
    project: &str,
    limit: i64,
    extra_ids: &[Vec<u8>],
) -> Result<Vec<Record>, BackendError> {
    let chunk = tx.input_limit(1, 128, 4)?;
    let first_extra = &extra_ids[..extra_ids.len().min(chunk)];
    let mut sql = String::from(
        "WITH s AS (\
         SELECT layer_stack_id, name, scope_id, profile_id, head_layer_id \
         FROM layer_stack \
         WHERE name = ? \
           AND NOT EXISTS (SELECT 1 FROM layer_stack_retired r WHERE r.layer_stack_id = layer_stack.layer_stack_id)\
         ) \
         SELECT 0 AS kind, \
           s.layer_stack_id, s.name, s.scope_id, s.profile_id, s.head_layer_id, \
           NULL, NULL, NULL, NULL, NULL, NULL, \
           NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL \
         FROM s \
         UNION ALL \
         SELECT 1 AS kind, \
           NULL, NULL, NULL, NULL, NULL, \
           b.branch_id, b.layer_stack_id, b.name, b.base_layer_id, b.head_commit_id, b.forked_from_id, \
           NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL \
         FROM (\
           SELECT b.branch_id, b.layer_stack_id, b.name, b.base_layer_id, b.head_commit_id, b.forked_from_id \
           FROM branch b JOIN s ON s.layer_stack_id = b.layer_stack_id \
           WHERE NOT EXISTS (SELECT 1 FROM branch_retired r WHERE r.branch_id = b.branch_id) \
           ORDER BY b.name LIMIT ?\
         ) b",
    );
    let mut params = Vec::with_capacity(2 + first_extra.len());
    params.push(Param::Text(project.to_owned()));
    params.push(Param::I64(limit));
    if !first_extra.is_empty() {
        let placeholders = std::iter::repeat_n("?", first_extra.len())
            .collect::<Vec<_>>()
            .join(",");
        sql.push_str(&format!(
            " UNION ALL \
             SELECT 2 AS kind, \
               NULL, NULL, NULL, NULL, NULL, \
               b.branch_id, b.layer_stack_id, b.name, b.base_layer_id, b.head_commit_id, b.forked_from_id, \
               NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL \
             FROM branch b JOIN s ON s.layer_stack_id = b.layer_stack_id \
             WHERE b.branch_id IN ({placeholders}) \
               AND NOT EXISTS (SELECT 1 FROM branch_retired r WHERE r.branch_id = b.branch_id)"
        ));
        params.extend(first_extra.iter().cloned().map(Param::Bytes));
    }
    sql.push_str(
        " UNION ALL \
         SELECT 3 AS kind, \
           NULL, NULL, NULL, NULL, NULL, \
           NULL, NULL, NULL, NULL, NULL, NULL, \
           t.logical, t.canonical, t.stored, t.metadata, \
           (SELECT page_count FROM pragma_page_count), \
           (SELECT freelist_count FROM pragma_freelist_count), \
           (SELECT page_size FROM pragma_page_size), \
           t.init_entries, t.init_files, t.init_bytes, t.init_canonical, t.init_stored, t.init_metadata, t.init_millis \
         FROM store_totals t \
         WHERE t.id = 1 AND EXISTS (SELECT 1 FROM s) \
         ORDER BY 1, 9",
    );
    let mut rows = tx.query(&sql, params)?;
    if rows.is_empty() || extra_ids.len() <= chunk {
        return Ok(rows);
    }
    for page in extra_ids[chunk..].chunks(chunk) {
        let placeholders = std::iter::repeat_n("?", page.len())
            .collect::<Vec<_>>()
            .join(",");
        let overflow_sql = format!(
            "SELECT 2 AS kind, \
               NULL, NULL, NULL, NULL, NULL, \
               b.branch_id, b.layer_stack_id, b.name, b.base_layer_id, b.head_commit_id, b.forked_from_id, \
               NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL \
             FROM layer_stack s \
             JOIN branch b ON b.layer_stack_id = s.layer_stack_id \
             WHERE s.name = ? \
               AND NOT EXISTS (SELECT 1 FROM layer_stack_retired d WHERE d.layer_stack_id = s.layer_stack_id) \
               AND b.branch_id IN ({placeholders}) \
               AND NOT EXISTS (SELECT 1 FROM branch_retired r WHERE r.branch_id = b.branch_id) \
             ORDER BY b.name"
        );
        let mut overflow_params = Vec::with_capacity(1 + page.len());
        overflow_params.push(Param::Text(project.to_owned()));
        overflow_params.extend(page.iter().cloned().map(Param::Bytes));
        rows.extend(tx.query(&overflow_sql, overflow_params)?);
    }
    Ok(rows)
}

fn sqlite_project_branches(
    tx: &Transaction<'_>,
    project: &str,
    ids: &[Vec<u8>],
) -> Result<Vec<Record>, BackendError> {
    let chunk = tx.input_limit(1, 128, 2)?;
    let first = &ids[..ids.len().min(chunk)];
    let mut sql = String::from(
        "WITH s AS (\
         SELECT layer_stack_id, name, scope_id, profile_id, head_layer_id \
         FROM layer_stack \
         WHERE name = ? \
           AND NOT EXISTS (SELECT 1 FROM layer_stack_retired r WHERE r.layer_stack_id = layer_stack.layer_stack_id)\
         ) \
         SELECT 0 AS kind, \
           s.layer_stack_id, s.name, s.scope_id, s.profile_id, s.head_layer_id, \
           NULL, NULL, NULL, NULL, NULL, NULL \
         FROM s",
    );
    let mut params = Vec::with_capacity(1 + first.len());
    params.push(Param::Text(project.to_owned()));
    if !first.is_empty() {
        let placeholders = std::iter::repeat_n("?", first.len())
            .collect::<Vec<_>>()
            .join(",");
        sql.push_str(&format!(
            " UNION ALL \
             SELECT 1 AS kind, \
               NULL, NULL, NULL, NULL, NULL, \
               b.branch_id, b.layer_stack_id, b.name, b.base_layer_id, b.head_commit_id, b.forked_from_id \
             FROM branch b JOIN s ON s.layer_stack_id = b.layer_stack_id \
             WHERE b.branch_id IN ({placeholders}) \
               AND NOT EXISTS (SELECT 1 FROM branch_retired r WHERE r.branch_id = b.branch_id)"
        ));
        params.extend(first.iter().cloned().map(Param::Bytes));
    }
    sql.push_str(" ORDER BY 1, 9");
    let mut rows = tx.query(&sql, params)?;
    if rows.is_empty() || ids.len() <= chunk {
        return Ok(rows);
    }
    for page in ids[chunk..].chunks(chunk) {
        let placeholders = std::iter::repeat_n("?", page.len())
            .collect::<Vec<_>>()
            .join(",");
        let overflow_sql = format!(
            "SELECT 1 AS kind, \
               NULL, NULL, NULL, NULL, NULL, \
               b.branch_id, b.layer_stack_id, b.name, b.base_layer_id, b.head_commit_id, b.forked_from_id \
             FROM layer_stack s \
             JOIN branch b ON b.layer_stack_id = s.layer_stack_id \
             WHERE s.name = ? \
               AND NOT EXISTS (SELECT 1 FROM layer_stack_retired d WHERE d.layer_stack_id = s.layer_stack_id) \
               AND b.branch_id IN ({placeholders}) \
               AND NOT EXISTS (SELECT 1 FROM branch_retired r WHERE r.branch_id = b.branch_id) \
             ORDER BY b.name"
        );
        let mut overflow_params = Vec::with_capacity(1 + page.len());
        overflow_params.push(Param::Text(project.to_owned()));
        overflow_params.extend(page.iter().cloned().map(Param::Bytes));
        rows.extend(tx.query(&overflow_sql, overflow_params)?);
    }
    Ok(rows)
}

fn sqlite_commit_windows(
    tx: &Transaction<'_>,
    heads: &[Vec<u8>],
    limit: i64,
) -> Result<Vec<Record>, BackendError> {
    if heads.is_empty() || limit <= 0 {
        return Ok(Vec::new());
    }
    let chunk = tx.input_limit(1, 128, 2)?;
    let mut rows = Vec::new();
    for page in heads.chunks(chunk) {
        let placeholders = std::iter::repeat_n("?", page.len())
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "WITH RECURSIVE seg(head_id, n, run, top, want) AS (\
               SELECT l.commit_id, 0, l.run, l.depth, ? \
               FROM commit_lineage l \
               WHERE l.commit_id IN ({placeholders}) \
               UNION ALL \
               SELECT seg.head_id, seg.n + 1, p.run, p.depth, seg.want - (seg.top - b.depth + 1) \
               FROM seg \
               JOIN commit_lineage b ON b.commit_id = seg.run \
               JOIN \"commit\" o ON o.commit_id = b.commit_id \
               JOIN commit_lineage p ON p.commit_id = o.parent_commit_id \
               WHERE seg.want > seg.top - b.depth + 1\
             ) \
             SELECT seg.head_id, \
               c.commit_id, c.layer_stack_id, c.root_id, c.parent_commit_id, c.base_layer_id, \
               c.second_parent_id, c.branch_id, c.via, c.message, c.merged_from_id, c.created_ms, \
               c.logical, c.new_canonical, c.new_stored, c.new_metadata, c.lww, c.displaced_id, \
               c.attempt, c.caller, \
               seg.n, l.depth \
             FROM seg \
             JOIN commit_lineage l \
               ON l.run = seg.run AND l.depth <= seg.top AND l.depth > seg.top - seg.want \
             JOIN \"commit\" c ON c.commit_id = l.commit_id \
             ORDER BY seg.head_id, seg.n, l.depth DESC"
        );
        let mut params = Vec::with_capacity(1 + page.len());
        params.push(Param::I64(limit));
        params.extend(page.iter().cloned().map(Param::Bytes));
        rows.extend(tx.query(&sql, params)?);
    }
    Ok(rows)
}

impl Mechanics for Transaction<'_> {
    fn policy(&self) -> Result<StoragePolicy, PersistenceError> {
        super::metadata::policy::read(self)
    }
    fn allocation_cursor(&self) -> Result<(i64, i64), BackendError> {
        super::metadata::allocation::cursor(self)
    }
    fn advance_allocation(&self, pack: i64, ordinal: i64) -> Result<(), BackendError> {
        super::metadata::allocation::advance(self, pack, ordinal)
    }
    fn locate(
        &self,
        ids: &[ObjectId],
        out: &mut Vec<LocatedObject>,
    ) -> Result<(), PersistenceError> {
        super::metadata::locations::read(self, ids, out)
    }
    fn locations_after(
        &self,
        after: Option<&ObjectId>,
        limit: usize,
        out: &mut Vec<ObjectLocation>,
    ) -> Result<(), PersistenceError> {
        super::metadata::locations::after(self, after, limit, out)
    }
    fn location(&self, id: &ObjectId) -> Result<Option<ObjectLocation>, PersistenceError> {
        super::metadata::locations::one(self, id)
    }
    fn location_after(
        &self,
        after: Option<&ObjectId>,
        id: &ObjectId,
    ) -> Result<Option<crate::backend::Ranked>, PersistenceError> {
        super::metadata::locations::ranked(self, after, id).map(Some)
    }
    fn closure_in_batches(&self) -> bool {
        // Temporary storage is memory on this connection (`temp_store`), so
        // one recursive statement over the history would hold all of it.
        true
    }
    fn scratch_directory(&self) -> std::path::PathBuf {
        // Beside the Store: the file system that holds the Store and its
        // rebuild has the room, and a temporary directory may be memory.
        self.store_directory()
    }
    fn inode_values(
        &self,
        ordinals: &[u32],
        out: &mut Vec<InodeValueRow>,
    ) -> Result<(), PersistenceError> {
        super::metadata::values::read(self, ordinals, out)
    }
    fn inode_values_ahead(
        &self,
        ordinals: &[u32],
        _ahead: u32,
        out: &mut Vec<InodeValueRow>,
    ) -> Result<(), PersistenceError> {
        // Nothing is read past the asked blocks: only their other values,
        // which the read decoded anyway, come along.
        super::metadata::values::read_blocks(self, ordinals, out)
    }
    fn signatures(&self, out: &mut Vec<SignatureRow>) -> Result<(), PersistenceError> {
        super::metadata::signatures::read(self, out)
    }
    fn read_packs(
        &self,
        ids: &[i64],
        out: &mut Vec<PersistedPack>,
    ) -> Result<(), PersistenceError> {
        super::objects::read::read(self, ids, out)
    }
    fn pack_prefix(
        &self,
        id: i64,
        limit: usize,
    ) -> Result<Option<(usize, Vec<u8>)>, PersistenceError> {
        super::objects::read::prefix(self, id, limit)
    }
    fn pack_prefixes(
        &self,
        ids: &[i64],
        limit: usize,
        out: &mut Vec<(usize, Vec<u8>)>,
    ) -> Result<(), PersistenceError> {
        super::objects::read::prefixes(self, ids, limit, out)
    }
    fn pack_ranges(
        &self,
        requests: &[(i64, Vec<layerfs_storage::port::PackRange>)],
        out: &mut Vec<Vec<Vec<u8>>>,
    ) -> Result<(), PersistenceError> {
        if self.layout().uses_units() {
            // Group rows are separate BLOBs: the scoped read maps offsets to
            // them, one pack at a time.
            return crate::backend::seam::ranges_by_acquisition(self, requests, out);
        }
        super::objects::read::ranges(self, requests, out)
    }
    fn pack_range_fill(&self) -> usize {
        // Group rows are separate BLOBs: a range is mapped to the rows it
        // covers, and nothing between two ranges is free.
        if self.layout().uses_units() {
            0
        } else {
            super::objects::read::RANGE_FILL_BYTES
        }
    }
    fn read_scoped_pack(
        &self,
        id: i64,
        plan: &mut dyn layerfs_storage::port::PackReadPlan,
    ) -> Result<layerfs_storage::port::AcquiredPackRead, PersistenceError> {
        super::objects::selection::read_scoped(self, id, plan)
    }
}
