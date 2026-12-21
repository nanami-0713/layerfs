//! A Store's own project listing (T4.5c), read with the same
//! `layerfs_project::store::projects` wherever the Store's calls run: in
//! this process for a sqlite Store on this machine and for a PostgreSQL
//! Store, in the machine's worker (`project.list` worker op) for a sqlite
//! Store on another machine, so a project retired in the Store is hidden on
//! every route. Each project comes with main's head Layer, which its stack
//! record holds, and, when asked for, the length that Layer records.
use crate::admin::open::args::OpenArgs;
use crate::admin::open::service;
use crate::data::project::frame::{ListedProject, ListingFrame, ListingReply};
use layerfs_history::{HistoryCatalog, HistoryResult, NodeId};
use layerfs_home::reply::outcome::{refused, Outcome};
use layerfs_protocol::sdk::node_text;
use layerfs_protocol::sdk::SdkRefusal;
use layerfs_store_service::lookup;
use layerfs_store_service::StoreService;
use std::path::Path;

/// The live projects of the open Store `service`, in name order: each with
/// main's head (its stack record holds it) and, when `stats`, the length
/// that head Layer records (one Layer record per project, no tree walk).
pub fn listed(
    service: &StoreService,
    stats: bool,
) -> std::result::Result<Vec<ListedProject>, SdkRefusal> {
    service
        .store
        .published(|history| listed_catalog(history, stats))
        .map_err(lookup::published)
}

pub(super) fn listed_catalog(
    history: &dyn HistoryCatalog,
    stats: bool,
) -> HistoryResult<Vec<ListedProject>> {
    let stacks = layerfs_project::store::projects(history)?;
    let sizes = if stats {
        let heads: Vec<_> = stacks.iter().map(|stack| stack.head_layer).collect();
        history.layer_logical_sizes(&heads)?
    } else {
        std::collections::BTreeMap::new()
    };
    let mut out = Vec::with_capacity(stacks.len());
    for stack in stacks {
        let size = match stats {
            true => sizes
                .get(&stack.head_layer)
                .map(|&logical| i64::try_from(logical).unwrap_or(i64::MAX)),
            false => None,
        };
        out.push(ListedProject {
            name: stack.name.as_str().to_owned(),
            stack: stack.id,
            head: Some(node_text(NodeId::Layer(stack.head_layer))),
            size,
        });
    }
    Ok(out)
}

/// The `project.list` worker op: Store `store`'s live projects, in name
/// order, under `root` (the worker's own root). The caller intersects the
/// answer with its own home entries (`project.list`, `project.get`).
pub fn list_projects(root: &Path, frame: &ListingFrame) -> Outcome {
    let store = frame.store.as_str();
    let store_record = frame
        .store_record
        .clone()
        .ok_or_else(|| refused("InvalidInput", "project.list needs the Store's record"))?;
    let open = OpenArgs::in_root(root, store, Some(store_record));
    let projects = service::with_service(&open, |service| listed(service, frame.stats))?;
    Ok(ListingReply { projects }.encode())
}

#[cfg(test)]
mod tests {
    use super::listed_catalog;
    use layerfs_content::ObjectId;
    use layerfs_history::{
        AddLayerOutcome, AddLayerRequest, BranchId, BranchMergeRequest, BranchRecord,
        BranchSnapshot, CatalogId, CommitHistoryRequest, CommitId, CommitOutcome, CommitRecord,
        CommitRequest, ForkRequest, HistoryCatalog, HistoryCatalogConfig, HistoryName,
        HistoryResult, LayerHistoryRequest, LayerId, LayerRecord, LayerStackId, LayerStackRecord,
        NodeId, Page, PageResult, Reservation, ReserveRequest, StackInitialization,
    };
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Wraps a real `HistoryCatalog` to count `layer()` vs `layer_logical_sizes()` calls.
    struct CountingCatalog<'a> {
        inner: &'a dyn HistoryCatalog,
        layer_calls: AtomicUsize,
        batch_size_calls: AtomicUsize,
    }

    impl<'a> CountingCatalog<'a> {
        fn new(inner: &'a dyn HistoryCatalog) -> Self {
            Self {
                inner,
                layer_calls: AtomicUsize::new(0),
                batch_size_calls: AtomicUsize::new(0),
            }
        }
    }

    impl HistoryCatalog for CountingCatalog<'_> {
        fn catalog_id(&self) -> CatalogId {
            self.inner.catalog_id()
        }
        fn incarnation(&self) -> u64 {
            self.inner.incarnation()
        }
        fn layer_stack(&self, id: LayerStackId) -> HistoryResult<Option<LayerStackRecord>> {
            self.inner.layer_stack(id)
        }
        fn layer_stacks(&self, page: &Page) -> HistoryResult<PageResult<LayerStackRecord>> {
            self.inner.layer_stacks(page)
        }
        fn branch(&self, id: BranchId) -> HistoryResult<Option<BranchRecord>> {
            self.inner.branch(id)
        }
        fn branch_named(
            &self,
            stack: LayerStackId,
            name: &HistoryName,
        ) -> HistoryResult<Option<BranchRecord>> {
            self.inner.branch_named(stack, name)
        }
        fn branch_snapshot(&self, id: BranchId) -> HistoryResult<Option<BranchSnapshot>> {
            self.inner.branch_snapshot(id)
        }
        fn branches(
            &self,
            stack: LayerStackId,
            page: &Page,
        ) -> HistoryResult<PageResult<BranchRecord>> {
            self.inner.branches(stack, page)
        }
        fn commit(&self, id: CommitId) -> HistoryResult<Option<CommitRecord>> {
            self.inner.commit(id)
        }
        fn layer(&self, id: LayerId) -> HistoryResult<Option<LayerRecord>> {
            self.layer_calls.fetch_add(1, Ordering::Relaxed);
            self.inner.layer(id)
        }
        fn layer_logical_sizes(&self, layers: &[LayerId]) -> HistoryResult<BTreeMap<LayerId, u64>> {
            self.batch_size_calls.fetch_add(1, Ordering::Relaxed);
            self.inner.layer_logical_sizes(layers)
        }
        fn commit_history(
            &self,
            request: &CommitHistoryRequest,
        ) -> HistoryResult<PageResult<CommitRecord>> {
            self.inner.commit_history(request)
        }
        fn layer_history(
            &self,
            request: &LayerHistoryRequest,
        ) -> HistoryResult<PageResult<LayerRecord>> {
            self.inner.layer_history(request)
        }
        fn merge_base(&self, left: NodeId, right: NodeId) -> HistoryResult<Option<NodeId>> {
            self.inner.merge_base(left, right)
        }
        fn is_ancestor(&self, ancestor: NodeId, descendant: NodeId) -> HistoryResult<bool> {
            self.inner.is_ancestor(ancestor, descendant)
        }
        fn initialize_layerstack(
            &self,
            request: &StackInitialization,
        ) -> HistoryResult<LayerStackRecord> {
            self.inner.initialize_layerstack(request)
        }
        fn fork(&self, request: &ForkRequest) -> HistoryResult<BranchSnapshot> {
            self.inner.fork(request)
        }
        fn commit_branch(&self, request: &CommitRequest) -> HistoryResult<CommitOutcome> {
            self.inner.commit_branch(request)
        }
        fn add_layer(&self, request: &AddLayerRequest) -> HistoryResult<AddLayerOutcome> {
            self.inner.add_layer(request)
        }
        fn merge_branch(&self, request: &BranchMergeRequest) -> HistoryResult<BranchSnapshot> {
            self.inner.merge_branch(request)
        }
        fn reserve_inodes(&self, request: &ReserveRequest) -> HistoryResult<Reservation> {
            self.inner.reserve_inodes(request)
        }
    }

    #[test]
    fn listed_catalog_with_stats_batches_head_layer_sizes() {
        let dir = std::env::temp_dir().join(format!(
            "layerfs-listed-catalog-batch-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("store.sqlite");
        let handles = layerfs_persistence::SqliteHandles::create(
            layerfs_persistence::PersistenceConfig::sqlite(&path),
            layerfs_storage::StoragePolicy::default(),
            &HistoryCatalogConfig {
                binding_key: b"listed-catalog-batch".to_vec(),
                incarnation: 1,
                cursor_key: [3u8; 32],
            },
        )
        .unwrap();

        for i in 1..=5u8 {
            let stack = LayerStackId::from_authority([i; 16]);
            handles
                .history
                .initialize_layerstack(&StackInitialization {
                    stack,
                    name: HistoryName::new(&format!("proj-{i}")).unwrap(),
                    scope: ObjectId::from_bytes(&[i; 32]).unwrap(),
                    profile: ObjectId::from_bytes(&[i + 10; 32]).unwrap(),
                    genesis_root: ObjectId::from_bytes(&[i + 20; 32]).unwrap(),
                    logical: u64::from(i) * 100,
                })
                .unwrap();
        }

        let counting = CountingCatalog::new(&handles.history);
        let listed = listed_catalog(&counting, true).unwrap();
        assert_eq!(listed.len(), 5);
        assert_eq!(counting.layer_calls.load(Ordering::Relaxed), 0);
        assert_eq!(counting.batch_size_calls.load(Ordering::Relaxed), 1);
        let sizes: Vec<_> = listed.iter().map(|p| (p.name.as_str(), p.size)).collect();
        assert_eq!(
            sizes,
            vec![
                ("proj-1", Some(100)),
                ("proj-2", Some(200)),
                ("proj-3", Some(300)),
                ("proj-4", Some(400)),
                ("proj-5", Some(500)),
            ]
        );

        let counting_no_stats = CountingCatalog::new(&handles.history);
        let listed_no_stats = listed_catalog(&counting_no_stats, false).unwrap();
        assert_eq!(listed_no_stats.len(), 5);
        assert_eq!(counting_no_stats.layer_calls.load(Ordering::Relaxed), 0);
        assert_eq!(
            counting_no_stats.batch_size_calls.load(Ordering::Relaxed),
            0
        );
        assert!(listed_no_stats.iter().all(|p| p.size.is_none()));

        drop(handles);
        let _ = std::fs::remove_dir_all(dir);
    }
}
