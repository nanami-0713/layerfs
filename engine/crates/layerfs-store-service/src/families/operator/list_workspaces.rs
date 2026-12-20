//! The read model behind `sandbox.list_workspaces({ project, since? })`.
//!
//! One answer holds the project's Branches, its newest Commits and Layers, and
//! this daemon's Workspaces on the project. `backend.store.project.get_history` is the
//! same answer with no Workspaces, read from the Store with no daemon, so a
//! reader starts no Sandbox to show history. It is not agent-facing. Commits
//! and Layers are newest first within one control record; `more` gives the
//! cursor `commit.list` continues each Branch from, and `moreLayers`
//! says older Layers were left out. `version` is a digest of the answer, so a
//! caller polling with `since` gets `unchanged` until something it shows
//! changes: a Commit, merge, publish, fork, mount, unmount or Workspace write.
//!
//! A daemon asked with `history: false` answers the Workspace half alone
//! ([`workspaces`]): `{ kind, version, workspaces }`, for a caller that polls
//! it and shows no history (`sandbox.get`, layerfs-project#181).
use crate::history::MAIN;
use crate::lookup::{self as args, commit_value, hex, layer_value, Answer};
use crate::store::Store;
use layerfs_history::{
    BranchId, BranchRecord, BranchSnapshot, CommitId, CommitRecord, HistoryName, LayerId,
    LayerStackRecord, NodeId, ProjectSnapshotHeader, StoreStatistics, MAXIMUM_PAGE_RECORDS,
};
use layerfs_protocol::sdk::SdkValue;
use std::collections::{BTreeMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

/// Encoded bytes the answer may use, below one control record.
const BUDGET: usize = 56 * 1024;
/// Bytes the Layers may use.
const LAYER_BUDGET: usize = 12 * 1024;
/// Estimated bytes of one Commit value, for page sizes.
const COMMIT_COST: usize = 5400;
/// Bounded Layer chain window: minimum encoded cost per Layer exceeds 230
/// bytes, so 64 rows always cover `LAYER_BUDGET` plus lookahead.
const LAYER_WINDOW: u16 = 64;

/// One Workspace this daemon holds, copied from its control registry.
pub struct WorkspaceView {
    pub workspace: String,
    pub namespace: i64,
    pub binding: BranchSnapshot,
    pub activity: &'static str,
    pub mounted: bool,
    pub directory: Option<String>,
    /// Changed inodes and names not yet captured, when observed.
    pub dirty: Option<(u64, u64)>,
    pub pending_merge: bool,
    pub revision: Option<i64>,
}

/// Encoded size estimate of one value.
fn cost(value: &SdkValue) -> usize {
    match value {
        SdkValue::Null | SdkValue::Bool(_) => 1,
        SdkValue::Int(_) => 9,
        SdkValue::Text(text) => text.len() + 5,
        SdkValue::Bytes(bytes) => bytes.len() + 5,
        SdkValue::List(items) => 5 + items.iter().map(cost).sum::<usize>(),
        SdkValue::Map(fields) => {
            5 + fields
                .iter()
                .map(|(name, value)| name.len() + 2 + cost(value))
                .sum::<usize>()
        }
    }
}

fn workspace_value(
    view: &WorkspaceView,
    names: &BTreeMap<BranchId, (String, Option<CommitId>)>,
) -> SdkValue {
    let binding = &view.binding;
    let (name, head) = names
        .get(&binding.branch.id)
        .map_or((None, None), |(name, head)| {
            (Some(name.clone()), Some(*head))
        });
    SdkValue::map([
        ("workspace", SdkValue::text(view.workspace.as_str())),
        ("namespace", SdkValue::Int(view.namespace)),
        ("branch", SdkValue::opt_text(name)),
        (
            "base",
            SdkValue::opt_text(binding.branch.head_commit.map(|id| hex(id.as_slice()))),
        ),
        (
            "baseLayer",
            SdkValue::text(hex(binding.branch.base_layer.as_slice())),
        ),
        (
            "root",
            SdkValue::text(hex(binding.effective_root.as_bytes())),
        ),
        ("activity", SdkValue::text(view.activity)),
        ("mounted", SdkValue::Bool(view.mounted)),
        ("directory", SdkValue::opt_text(view.directory.clone())),
        (
            "headMovedSinceMount",
            head.map_or(SdkValue::Null, |head| {
                SdkValue::Bool(head != binding.branch.head_commit)
            }),
        ),
        (
            "dirty",
            view.dirty.map_or(SdkValue::Null, |(inodes, entries)| {
                SdkValue::map([
                    ("inodes", SdkValue::Int(inodes as i64)),
                    ("entries", SdkValue::Int(entries as i64)),
                ])
            }),
        ),
        ("pendingMerge", SdkValue::Bool(view.pending_merge)),
        (
            "revision",
            view.revision.map_or(SdkValue::Null, SdkValue::Int),
        ),
    ])
}

/// Deterministic fingerprint of all header inputs that determine a snapshot
/// answer. Layers and Commits are immutable once written, so any visible change
/// (Commit, merge, publish, fork, Branch removal, mount, unmount, Workspace
/// write, or Store statistics change) changes this digest.
fn snapshot_version(
    stack: &LayerStackRecord,
    more_branches: bool,
    branches: &[BranchRecord],
    names: &BTreeMap<BranchId, (String, Option<CommitId>)>,
    stats: &StoreStatistics,
    views: &[&WorkspaceView],
) -> String {
    let mut hasher = DefaultHasher::new();
    "snapshot-header-v1".hash(&mut hasher);
    stack.id.as_slice().hash(&mut hasher);
    stack.name.as_str().hash(&mut hasher);
    stack.head_layer.as_slice().hash(&mut hasher);
    more_branches.hash(&mut hasher);
    branches.len().hash(&mut hasher);
    for branch in branches {
        branch.id.as_slice().hash(&mut hasher);
        branch.name.as_str().hash(&mut hasher);
        branch.base_layer.as_slice().hash(&mut hasher);
        branch
            .head_commit
            .as_ref()
            .map(|id| id.as_slice())
            .hash(&mut hasher);
        branch
            .forked_from
            .as_ref()
            .map(|node| node.as_slice())
            .hash(&mut hasher);
    }
    names.len().hash(&mut hasher);
    for (id, (name, head)) in names {
        id.as_slice().hash(&mut hasher);
        name.hash(&mut hasher);
        head.as_ref().map(|c| c.as_slice()).hash(&mut hasher);
    }
    stats.logical.hash(&mut hasher);
    stats.canonical.hash(&mut hasher);
    stats.stored.hash(&mut hasher);
    stats.metadata.hash(&mut hasher);
    stats.file.hash(&mut hasher);
    stats.free.hash(&mut hasher);
    stats
        .init
        .map(|init| {
            (
                init.entries,
                init.files,
                init.bytes,
                init.canonical,
                init.stored,
                init.metadata,
                init.millis,
            )
        })
        .hash(&mut hasher);
    views.len().hash(&mut hasher);
    for view in views {
        view.workspace.hash(&mut hasher);
        view.namespace.hash(&mut hasher);
        view.binding.branch.id.as_slice().hash(&mut hasher);
        view.binding
            .branch
            .head_commit
            .as_ref()
            .map(|id| id.as_slice())
            .hash(&mut hasher);
        view.binding.branch.base_layer.as_slice().hash(&mut hasher);
        view.binding.effective_root.as_bytes().hash(&mut hasher);
        view.activity.hash(&mut hasher);
        view.mounted.hash(&mut hasher);
        view.directory.hash(&mut hasher);
        view.dirty.hash(&mut hasher);
        view.pending_merge.hash(&mut hasher);
        view.revision.hash(&mut hasher);
    }
    format!("{:016x}", hasher.finish())
}

fn project_name(args: &SdkValue) -> Result<(&str, HistoryName), layerfs_protocol::sdk::SdkRefusal> {
    let wanted = super::super::args::text(args, "project")?;
    let name = HistoryName::new(wanted).map_err(|_| args::no_project(wanted))?;
    Ok((wanted, name))
}

fn unique_branch_ids(views: &[WorkspaceView]) -> Vec<BranchId> {
    let mut ids: Vec<BranchId> = views.iter().map(|view| view.binding.branch.id).collect();
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// The snapshot answer, or `unchanged` when `since` names its version.
pub fn snapshot(store: &Arc<Store>, args: &SdkValue, views: &[WorkspaceView]) -> Answer {
    let (wanted, project) = project_name(args)?;
    let extra_ids = unique_branch_ids(views);
    let ProjectSnapshotHeader {
        stack,
        branches: raw_branches,
        more_branches,
        extra_branches,
        statistics,
    } = store
        .history()
        .project_snapshot_header(&project, 64, &extra_ids)
        .map_err(args::history)?
        .ok_or_else(|| args::no_project(wanted))?;
    let branches = raw_branches
        .into_iter()
        .filter(|branch| branch.name.as_str() != MAIN)
        .collect::<Vec<_>>();
    let mut names = branches
        .iter()
        .map(|branch| {
            (
                branch.id,
                (branch.name.as_str().to_owned(), branch.head_commit),
            )
        })
        .collect::<BTreeMap<_, _>>();
    for branch in extra_branches {
        names
            .entry(branch.id)
            .or_insert_with(|| (branch.name.as_str().to_owned(), branch.head_commit));
    }
    let stack_views = views
        .iter()
        .filter(|view| view.binding.branch.stack == stack.id)
        .collect::<Vec<_>>();
    let version = snapshot_version(
        &stack,
        more_branches,
        &branches,
        &names,
        &statistics,
        &stack_views,
    );
    if args.get_text("since") == Some(version.as_str()) {
        return Ok(SdkValue::map([
            ("kind", SdkValue::text("unchanged")),
            ("version", SdkValue::Text(version)),
        ]));
    }
    let mut spent = 0usize;
    let mut take = |value: SdkValue| {
        spent += cost(&value);
        value
    };
    let mut branch_items = vec![take(SdkValue::map([
        ("name", SdkValue::text(MAIN)),
        ("base", SdkValue::text(hex(stack.head_layer.as_slice()))),
        ("head", SdkValue::Null),
    ]))];
    for branch in &branches {
        branch_items.push(take(SdkValue::map([
            ("name", SdkValue::text(branch.name.as_str())),
            (
                "forkedFrom",
                branch
                    .forked_from
                    .map_or(SdkValue::Null, |node| SdkValue::text(args::node_text(node))),
            ),
            ("base", SdkValue::text(hex(branch.base_layer.as_slice()))),
            (
                "head",
                SdkValue::opt_text(branch.head_commit.map(|id| hex(id.as_slice()))),
            ),
        ])));
    }
    let workspaces = stack_views
        .iter()
        .map(|view| take(workspace_value(view, &names)))
        .collect::<Vec<_>>();
    let chain = store
        .history()
        .layer_chain_window(stack.head_layer, LAYER_WINDOW)
        .map_err(args::history)?;
    if chain
        .first()
        .is_none_or(|entry| entry.record.id != stack.head_layer)
    {
        return Err(args::absent(NodeId::Layer(stack.head_layer)));
    }
    let mut layers = Vec::new();
    let mut layer_spent = 0usize;
    let mut next: Option<LayerId> = Some(stack.head_layer);
    for entry in chain {
        let Some(expected) = next else { break };
        if entry.record.id != expected {
            break;
        }
        let source = match entry.record.source_branch {
            Some(branch) => names
                .get(&branch)
                .map(|(name, _)| name.as_str())
                .or_else(|| entry.source_branch_name.as_ref().map(|n| n.as_str())),
            None => None,
        };
        let value = layer_value(&entry.record, source);
        if layer_spent + cost(&value) > LAYER_BUDGET {
            break;
        }
        layer_spent += cost(&value);
        layers.push(value);
        next = entry.record.parent;
    }
    let more_layers = next.is_some();
    spent += layer_spent;
    let commit_page_cap = layerfs_history::catalog::query::capacity(
        MAXIMUM_PAGE_RECORDS,
        CommitRecord::MAXIMUM_ENCODED_BYTES,
    )
    .map_err(args::history)?;
    let initial_room = BUDGET.saturating_sub(spent) / COMMIT_COST;
    let windows = if initial_room > 0 {
        let active_heads: Vec<CommitId> = branches
            .iter()
            .filter_map(|branch| branch.head_commit)
            .collect();
        if active_heads.is_empty() {
            BTreeMap::new()
        } else {
            store
                .history()
                .commit_windows(&active_heads, (commit_page_cap + 1) as u16)
                .map_err(args::history)?
        }
    } else {
        BTreeMap::new()
    };
    let mut commits = Vec::new();
    let mut seen = HashSet::new();
    let mut more = Vec::new();
    for branch in &branches {
        let Some(head) = branch.head_commit else {
            continue;
        };
        let room = BUDGET.saturating_sub(spent) / COMMIT_COST;
        if room == 0 {
            more.push((branch.name.as_str().to_owned(), SdkValue::Null));
            continue;
        }
        let cap = layerfs_history::catalog::query::capacity(
            room.min(usize::from(MAXIMUM_PAGE_RECORDS)) as u16,
            CommitRecord::MAXIMUM_ENCODED_BYTES,
        )
        .map_err(args::history)?;
        let window = windows.get(&head).map(Vec::as_slice).unwrap_or(&[]);
        let has_more = window.len() > cap;
        let delivered = &window[..window.len().min(cap)];
        let mut hit_budget = false;
        for record in delivered {
            if seen.insert(record.id) {
                let name = record
                    .meta
                    .branch
                    .and_then(|id| names.get(&id))
                    .map(|n| n.0.as_str());
                let value = commit_value(record, name);
                if spent + cost(&value) > BUDGET {
                    more.push((branch.name.as_str().to_owned(), SdkValue::Null));
                    hit_budget = true;
                    break;
                }
                spent += cost(&value);
                commits.push(value);
            }
        }
        if !hit_budget && has_more {
            if let Some(last) = delivered.last() {
                let cursor = store
                    .history()
                    .commit_history_cursor(branch.id, head, last.id)
                    .map_err(args::history)?;
                more.push((
                    branch.name.as_str().to_owned(),
                    SdkValue::text(hex(&cursor)),
                ));
            }
        }
    }
    Ok(SdkValue::Map(vec![
        ("kind".to_owned(), SdkValue::text("ok")),
        ("version".to_owned(), SdkValue::Text(version)),
        (
            "store".to_owned(),
            SdkValue::map([("stats", super::storage::format_stats(&statistics))]),
        ),
        ("project".to_owned(), SdkValue::text(stack.name.as_str())),
        ("branches".to_owned(), SdkValue::List(branch_items)),
        ("moreBranches".to_owned(), SdkValue::Bool(more_branches)),
        ("commits".to_owned(), SdkValue::List(commits)),
        ("more".to_owned(), SdkValue::Map(more)),
        ("layers".to_owned(), SdkValue::List(layers)),
        ("moreLayers".to_owned(), SdkValue::Bool(more_layers)),
        ("workspaces".to_owned(), SdkValue::List(workspaces)),
    ]))
}

/// The Workspace half alone, for a caller that asked with `history: false`:
/// this daemon's Workspaces on the project, each exactly as [`snapshot`]
/// lists it. It reads the project's stack and all unique mounted Branch
/// records in one batched lookup: no Branch page, Layer chain, Commit or
/// Store statistic. `version` is a digest of the Workspaces alone.
pub fn workspaces(store: &Arc<Store>, args: &SdkValue, views: &[WorkspaceView]) -> Answer {
    let (wanted, project) = project_name(args)?;
    let unique_ids = unique_branch_ids(views);
    let (stack, branches) = store
        .history()
        .project_branches_by_ids(&project, &unique_ids)
        .map_err(args::history)?
        .ok_or_else(|| args::no_project(wanted))?;
    let names = branches
        .into_iter()
        .map(|branch| {
            (
                branch.id,
                (branch.name.as_str().to_owned(), branch.head_commit),
            )
        })
        .collect::<BTreeMap<_, _>>();
    let items = views
        .iter()
        .filter(|view| view.binding.branch.stack == stack.id)
        .map(|view| workspace_value(view, &names))
        .collect::<Vec<_>>();
    let body = vec![("workspaces".to_owned(), SdkValue::List(items))];
    Ok(versioned(args, body))
}

/// `body` under its `kind` and `version` (a digest of it), or `unchanged`
/// when `since` names that version.
fn versioned(args: &SdkValue, body: Vec<(String, SdkValue)>) -> SdkValue {
    let mut hasher = DefaultHasher::new();
    body.hash(&mut hasher);
    let version = format!("{:016x}", hasher.finish());
    if args.get_text("since") == Some(version.as_str()) {
        return SdkValue::map([
            ("kind", SdkValue::text("unchanged")),
            ("version", SdkValue::Text(version)),
        ]);
    }
    let mut fields = vec![
        ("kind".to_owned(), SdkValue::text("ok")),
        ("version".to_owned(), SdkValue::Text(version)),
    ];
    fields.extend(body);
    SdkValue::Map(fields)
}
