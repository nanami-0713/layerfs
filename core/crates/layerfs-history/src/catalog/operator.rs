//! Operator polling read-model types and serial fallbacks for [`HistoryCatalog`].
use super::contract::HistoryCatalog;
use crate::error::HistoryResult;
use crate::identity::{BranchId, CommitId, HistoryName, LayerId};
use crate::records::{
    BranchRecord, CommitRecord, LayerRecord, LayerStackRecord, Page, StoreStatistics,
};
use std::collections::{BTreeMap, BTreeSet};

/// Lightweight header state of one project for operator polling
/// ([`HistoryCatalog::project_snapshot_header`]).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProjectSnapshotHeader {
    /// The project's LayerStack record.
    pub stack: LayerStackRecord,
    /// Up to the requested page limit of visible Branches in name order.
    pub branches: Vec<BranchRecord>,
    /// True when more visible Branches exist beyond `branches`.
    pub more_branches: bool,
    /// Additional visible Branches requested by identity (for example,
    /// Branches outside the first page that a Workspace is mounted on).
    pub extra_branches: Vec<BranchRecord>,
    /// Current Store-wide statistics.
    pub statistics: StoreStatistics,
}

/// One Layer in a bounded stack chain with its resolved `source_branch` name
/// ([`HistoryCatalog::layer_chain_window`]).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LayerChainEntry {
    /// The Layer's record.
    pub record: LayerRecord,
    /// Name of `record.source_branch`, including retired Branches.
    pub source_branch_name: Option<HistoryName>,
}

/// [`HistoryCatalog::project_snapshot_header`]'s serial fallback.
pub fn project_snapshot_header_serial<C: HistoryCatalog + ?Sized>(
    catalog: &C,
    project: &HistoryName,
    branch_limit: u16,
    extra_branches: &[BranchId],
) -> HistoryResult<Option<ProjectSnapshotHeader>> {
    let Some(stack) = catalog.layer_stack_named(project)? else {
        return Ok(None);
    };
    let page = catalog.branches(
        stack.id,
        &Page {
            cursor: None,
            limit: branch_limit,
        },
    )?;
    let mut seen = BTreeSet::new();
    let mut extra = Vec::new();
    for &id in extra_branches {
        if !seen.insert(id) {
            continue;
        }
        if let Some(branch) = catalog.branch(id)? {
            if branch.stack == stack.id {
                extra.push(branch);
            }
        }
    }
    let statistics = catalog.statistics()?;
    Ok(Some(ProjectSnapshotHeader {
        stack,
        branches: page.records,
        more_branches: page.continuation.is_some(),
        extra_branches: extra,
        statistics,
    }))
}

/// [`HistoryCatalog::project_branches_by_ids`]'s serial fallback.
pub fn project_branches_by_ids_serial<C: HistoryCatalog + ?Sized>(
    catalog: &C,
    project: &HistoryName,
    ids: &[BranchId],
) -> HistoryResult<Option<(LayerStackRecord, Vec<BranchRecord>)>> {
    let Some(stack) = catalog.layer_stack_named(project)? else {
        return Ok(None);
    };
    let mut seen = BTreeSet::new();
    let mut found = Vec::new();
    for &id in ids {
        if !seen.insert(id) {
            continue;
        }
        if let Some(branch) = catalog.branch(id)? {
            if branch.stack == stack.id {
                found.push(branch);
            }
        }
    }
    Ok(Some((stack, found)))
}

/// [`HistoryCatalog::layer_chain_window`]'s serial fallback.
pub fn layer_chain_window_serial<C: HistoryCatalog + ?Sized>(
    catalog: &C,
    head: LayerId,
    limit: u16,
) -> HistoryResult<Vec<LayerChainEntry>> {
    let mut out = Vec::new();
    let mut next = Some(head);
    while let Some(id) = next.filter(|_| out.len() < usize::from(limit)) {
        let Some(record) = catalog.layer(id)? else {
            break;
        };
        let source_branch_name = match record.source_branch {
            Some(branch_id) => catalog.branch_any(branch_id)?.map(|b| b.name),
            None => None,
        };
        next = record.parent;
        out.push(LayerChainEntry {
            record,
            source_branch_name,
        });
    }
    Ok(out)
}

/// [`HistoryCatalog::commit_windows`]'s serial fallback.
pub fn commit_windows_serial<C: HistoryCatalog + ?Sized>(
    catalog: &C,
    heads: &[CommitId],
    per_head_limit: u16,
) -> HistoryResult<BTreeMap<CommitId, Vec<CommitRecord>>> {
    let mut out = BTreeMap::new();
    let limit = usize::from(per_head_limit);
    for &head in heads {
        if out.contains_key(&head) {
            continue;
        }
        let mut records = Vec::new();
        let mut next = Some(head);
        while let Some(id) = next.filter(|_| records.len() < limit) {
            let Some(record) = catalog.commit(id)? else {
                break;
            };
            next = record.parent;
            records.push(record);
        }
        out.insert(head, records);
    }
    Ok(out)
}
