//! The history catalog: its provider contract, path grammar and bounded queries.
//!
//! Entry module: declarations and re-exports only.

mod batch;
pub mod contract;
pub mod operator;
pub mod path;
pub mod query;

pub use contract::{
    first_parent_window_serial, read_context_serial, ChainRow, ContextTarget, HistoryCatalog,
    HistoryCatalogConfig, MountMarkers, NamedSnapshot, NodeRecord, NodeRemovals, PublishLane,
    ReadContext,
};
pub use operator::{
    commit_windows_serial, layer_chain_window_serial, project_branches_by_ids_serial,
    project_snapshot_header_serial, LayerChainEntry, ProjectSnapshotHeader,
};
