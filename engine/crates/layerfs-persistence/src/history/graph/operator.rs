//! Batched operator snapshot reads for both SQLite and PostgreSQL.
use super::super::counters::facts::decode_statistics;
use super::super::params;
use super::super::statement::rows::{
    branch_row_at, cell, commit_column, commit_row_at, layer_row, name_column, required,
    stack_row_at,
};
use super::super::statement::transaction::Transaction;
use crate::backend::Column;
use layerfs_history::catalog::query;
use layerfs_history::error::{HistoryError, HistoryResult};
use layerfs_history::identity::{BranchId, CommitId, HistoryName, LayerId};
use layerfs_history::records::{BranchRecord, CommitRecord, LayerStackRecord};
use layerfs_history::{LayerChainEntry, ProjectSnapshotHeader};
use std::collections::BTreeMap;

const SNAPSHOT_HEADER: &str = "operator_snapshot_header";
const PROJECT_BRANCHES: &str = "operator_project_branches";
const LAYER_CHAIN_WINDOW: &str = "operator_layer_chain_window";
const COMMIT_WINDOWS: &str = "operator_commit_windows";

/// Reads one project's header state (stack, first `branch_limit` visible
/// Branches + `more_branches`, requested extra visible Branches, and Store
/// statistics) in one statement.
pub(crate) fn snapshot_header(
    tx: &Transaction<'_>,
    project: &HistoryName,
    branch_limit: u16,
    extra_branches: &[BranchId],
) -> HistoryResult<Option<ProjectSnapshotHeader>> {
    let capacity = query::capacity(branch_limit, BranchRecord::MAXIMUM_ENCODED_BYTES)?;
    let window = capacity as i64 + 1;
    let mut extra: Vec<BranchId> = extra_branches.to_vec();
    extra.sort_unstable();
    extra.dedup();
    let extra_bytes: Vec<Vec<u8>> = extra.iter().map(|id| id.as_slice().to_vec()).collect();
    let rows = tx
        .arrays(
            SNAPSHOT_HEADER,
            vec![
                Column::Text(project.as_str().to_owned()),
                Column::Int(window),
                Column::Bytes(extra_bytes),
            ],
        )
        .ok_or(HistoryError::Integrity("operator snapshot header"))??;
    if rows.is_empty() {
        return Ok(None);
    }
    let mut stack = None;
    let mut branches = Vec::new();
    let mut extra_found = Vec::new();
    let mut statistics = None;
    for row in &rows {
        if row.cells.len() != 26 {
            return Err(HistoryError::Integrity("catalog row"));
        }
        match cell::<i64>(row, 0)? {
            0 => {
                if stack.is_some() {
                    return Err(HistoryError::Integrity("catalog row count"));
                }
                stack = Some(stack_row_at(row, 1)?);
            }
            1 => branches.push(branch_row_at(row, 6)?),
            2 => extra_found.push(branch_row_at(row, 6)?),
            3 => {
                if statistics.is_some() {
                    return Err(HistoryError::Integrity("Store totals"));
                }
                statistics = Some(decode_statistics(row, 12)?);
            }
            _ => return Err(HistoryError::Integrity("catalog row")),
        }
    }
    let Some(stack) = stack else {
        return Ok(None);
    };
    let statistics = statistics.ok_or(HistoryError::Integrity("Store totals"))?;
    let more_branches = branches.len() > capacity;
    if more_branches {
        branches.truncate(capacity);
    }
    Ok(Some(ProjectSnapshotHeader {
        stack,
        branches,
        more_branches,
        extra_branches: extra_found,
        statistics,
    }))
}

/// Reads one named stack and all visible Branches in `ids` belonging to it in
/// one batched statement.
pub(crate) fn project_branches(
    tx: &Transaction<'_>,
    project: &HistoryName,
    ids: &[BranchId],
) -> HistoryResult<Option<(LayerStackRecord, Vec<BranchRecord>)>> {
    let mut unique: Vec<BranchId> = ids.to_vec();
    unique.sort_unstable();
    unique.dedup();
    let id_bytes: Vec<Vec<u8>> = unique.iter().map(|id| id.as_slice().to_vec()).collect();
    let rows = tx
        .arrays(
            PROJECT_BRANCHES,
            vec![
                Column::Text(project.as_str().to_owned()),
                Column::Bytes(id_bytes),
            ],
        )
        .ok_or(HistoryError::Integrity("operator project branches"))??;
    if rows.is_empty() {
        return Ok(None);
    }
    let mut stack = None;
    let mut branches = Vec::new();
    for row in &rows {
        if row.cells.len() != 12 {
            return Err(HistoryError::Integrity("catalog row"));
        }
        match cell::<i64>(row, 0)? {
            0 => {
                if stack.is_some() {
                    return Err(HistoryError::Integrity("catalog row count"));
                }
                stack = Some(stack_row_at(row, 1)?);
            }
            1 => branches.push(branch_row_at(row, 6)?),
            _ => return Err(HistoryError::Integrity("catalog row")),
        }
    }
    Ok(stack.map(|s| (s, branches)))
}

/// Reads up to `limit` Layers descending from `head` along `layer_lineage`
/// with their `source_branch` names (including retired Branches).
pub(crate) fn layer_chain_window(
    tx: &Transaction<'_>,
    head: LayerId,
    limit: u16,
) -> HistoryResult<Vec<LayerChainEntry>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let rows = tx.query(
        LAYER_CHAIN_WINDOW,
        params![head.as_slice(), i64::from(limit)],
    )?;
    let mut entries = Vec::with_capacity(rows.len());
    for row in &rows {
        let record = layer_row(row)?;
        let source_branch_name = match cell::<Option<String>>(row, 8)? {
            Some(_) => Some(name_column(row, 8)?),
            None => None,
        };
        entries.push(LayerChainEntry {
            record,
            source_branch_name,
        });
    }
    Ok(entries)
}

/// Reads up to `per_head_limit` first-parent Commits newest first for each
/// distinct head in `heads`, in one batched `commit_lineage` query.
pub(crate) fn commit_windows(
    tx: &Transaction<'_>,
    heads: &[CommitId],
    per_head_limit: u16,
) -> HistoryResult<BTreeMap<CommitId, Vec<CommitRecord>>> {
    if heads.is_empty() || per_head_limit == 0 {
        return Ok(BTreeMap::new());
    }
    let mut unique: Vec<CommitId> = heads.to_vec();
    unique.sort_unstable();
    unique.dedup();
    let head_bytes: Vec<Vec<u8>> = unique.iter().map(|id| id.as_slice().to_vec()).collect();
    let limit = usize::from(per_head_limit);
    let rows = tx
        .arrays(
            COMMIT_WINDOWS,
            vec![Column::Bytes(head_bytes), Column::Int(limit as i64)],
        )
        .ok_or(HistoryError::Integrity("operator commit windows"))??;
    type WindowEntry = ((i64, std::cmp::Reverse<i64>), CommitRecord);
    let mut grouped: BTreeMap<CommitId, Vec<WindowEntry>> = BTreeMap::new();
    for row in &rows {
        if row.cells.len() != 22 {
            return Err(HistoryError::Integrity("catalog row"));
        }
        let head = required(commit_column(row, 0)?, "Commit identity")?;
        let record = commit_row_at(row, 1)?;
        let seg = cell::<i64>(row, 20)?;
        let depth = cell::<i64>(row, 21)?;
        grouped
            .entry(head)
            .or_default()
            .push(((seg, std::cmp::Reverse(depth)), record));
    }
    let mut out = BTreeMap::new();
    for head in unique {
        let mut chain = Vec::new();
        if let Some(mut items) = grouped.remove(&head) {
            items.sort_by_key(|(key, _)| *key);
            let mut expected = Some(head);
            for (_, record) in items {
                if chain.len() >= limit {
                    break;
                }
                let Some(id) = expected else { break };
                if record.id != id {
                    break;
                }
                expected = record.parent;
                chain.push(record);
            }
        }
        out.insert(head, chain);
    }
    Ok(out)
}
