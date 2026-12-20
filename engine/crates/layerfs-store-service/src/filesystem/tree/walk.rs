//! Depth-first namespace traversal at immutable roots, in name order, with
//! one memo per walk and, for a glob, only the folders it can match.
//!
//! When backed by [`Cached`], the walk prefetches upcoming unpruned sibling
//! directories in exact depth-first priority order in adaptive batches
//! (`16 -> 64 -> 128 -> WIDE_ROOTS`), reading each batch's directory root
//! pages in one [`Cached::hold_each`] demand, listing them through a dedicated
//! `directories` [`Memo`], and binding listed serials through a separate
//! `inodes` [`Memo`] in waves of up to [`VALUES`] (1,024) serials.
use super::super::{
    cache::{Cached, FULL, WIDE_ROOTS},
    root,
};
use crate::lookup as args;
use crate::store::StorePorts;
use layerfs_content::{
    compare::{memo::Memo, EntryFacts},
    filesystem::{
        limits::MAXIMUM_PAGE_BYTES,
        name::path::PathName,
        tree::{
            directory::read::{list_after, DirectoryReadWork},
            pages::DirectoryRoot,
        },
    },
    object::{
        inode_leaf::{InodeKind, InodeValue},
        ObjectLru,
    },
    AuthenticatedObjects, ContentError, ContentResult, ObjectId,
};
use layerfs_protocol::sdk::SdkRefusal;
use layerfs_storage::policy::{READ_CANONICAL_BYTES_LIMIT, READ_OBJECT_LIMIT};
use std::{
    cell::RefCell,
    collections::{HashMap, HashSet, VecDeque},
};

/// Names and inode demands acquired together, bounded independently of the tree.
const DIRECTORY_WINDOW: usize = 64;
pub(crate) const DIRECTORY_BYTES: usize = 8192;
/// A wide walk's names a page (#818 R6): where the Store pays a round trip
/// per demand (PostgreSQL), `file.grep` and `file.glob` let the page's byte
/// bound decide, up to this many names; `DIRECTORY_BYTES` is unchanged.
pub const WIDE_DIRECTORY_WINDOW: usize = 256;
/// Adaptive lookahead batch sizes for cached DFS traversal: starts small so
/// early-stopping paginated queries do minimal extra work, then ramps up to
/// [`WIDE_ROOTS`] as traversal continues.
const LOOKAHEAD_WIDTHS: [usize; 4] = [16, 64, 128, WIDE_ROOTS];
/// Serials one inode `values` wave binds at most (matching `tree::level`).
const VALUES: usize = 1_024;
const _: () = assert!(
    VALUES <= READ_OBJECT_LIMIT && VALUES * MAXIMUM_PAGE_BYTES <= READ_CANONICAL_BYTES_LIMIT / 4
);
/// Pages each dedicated lookahead memo (`directories` and `inodes`) holds at most.
const MEMO_PAGES: usize = 256;
type Child = (PathName, u64, Option<InodeValue>);
type PrefetchKey = (ObjectId, Option<PathName>);

/// One prefetched directory window, bound and ready to populate a frame.
struct Prefetched {
    entries: Vec<Child>,
    continuation: Option<PathName>,
}

/// Per-object memo adapter for speculative lookahead reads: serves hits from
/// its dedicated 256-page LRU or [`Cached::held_object`], and fetches misses
/// through [`Cached::read_canonical_each`] so an object's own failure on a
/// prefetched sibling is recorded without poisoning [`StorePorts`].
struct EachMemo<'r, 'c> {
    reader: &'r Cached<'c>,
    cache: &'r RefCell<ObjectLru<ObjectId, Vec<u8>>>,
    demand: RefCell<Option<ContentError>>,
}

impl<'r, 'c> EachMemo<'r, 'c> {
    fn new(reader: &'r Cached<'c>, cache: &'r RefCell<ObjectLru<ObjectId, Vec<u8>>>) -> Self {
        Self {
            reader,
            cache,
            demand: RefCell::new(None),
        }
    }
}

impl AuthenticatedObjects for EachMemo<'_, '_> {
    fn read_canonical_batch(&self, ids: &[ObjectId]) -> ContentResult<Vec<Vec<u8>>> {
        let mut hits: Vec<Option<Vec<u8>>> = Vec::with_capacity(ids.len());
        let mut misses: Vec<ObjectId> = Vec::new();
        let mut seen: HashSet<ObjectId> = HashSet::new();
        {
            let mut cache = self.cache.borrow_mut();
            cache.begin();
            let mut held_admit: Vec<(ObjectId, Vec<u8>)> = Vec::new();
            for &id in ids {
                if let Some(bytes) = cache.touch(&id) {
                    hits.push(Some(bytes.clone()));
                } else if let Some(bytes) = self.reader.held_object(id) {
                    held_admit.push((id, bytes.clone()));
                    hits.push(Some(bytes));
                } else {
                    if seen.insert(id) {
                        misses.push(id);
                    }
                    hits.push(None);
                }
            }
            if !held_admit.is_empty() {
                cache.admit(held_admit);
            }
        }
        let mut fetched: HashMap<ObjectId, Vec<u8>> = HashMap::new();
        if !misses.is_empty() {
            if !self.reader.room(misses.len()) {
                return Err(FULL);
            }
            let each = match self.reader.read_canonical_each(&misses) {
                Ok(each) => each,
                Err(error) => {
                    self.demand.replace(Some(error.clone()));
                    return Err(error);
                }
            };
            let mut first_error: Option<ContentError> = None;
            let mut to_admit: Vec<(ObjectId, Vec<u8>)> = Vec::new();
            for (id, result) in misses.into_iter().zip(each) {
                match result {
                    Ok(bytes) => {
                        to_admit.push((id, bytes.clone()));
                        fetched.insert(id, bytes);
                    }
                    Err(error) => {
                        if first_error.is_none() {
                            first_error = Some(error);
                        }
                    }
                }
            }
            if !to_admit.is_empty() {
                self.cache.borrow_mut().admit(to_admit);
            }
            if let Some(error) = first_error {
                return Err(error);
            }
        }
        let mut out = Vec::with_capacity(ids.len());
        for (id, hit) in ids.iter().zip(hits) {
            match hit {
                Some(bytes) => out.push(bytes),
                None => out.push(
                    fetched
                        .get(id)
                        .cloned()
                        .ok_or(ContentError::MissingObject)?,
                ),
            }
        }
        Ok(out)
    }
}

/// Adaptive lookahead state for a [`Cached`]-backed [`Walker`].
struct Lookahead<'a> {
    cached: &'a Cached<'a>,
    /// Directory pages read before, at most 256, kept separate from
    /// [`Self::inodes`] so directory batches never evict upper inode B-tree pages.
    directories: RefCell<ObjectLru<ObjectId, Vec<u8>>>,
    /// Inode tree pages read before, at most 256, separate from [`Self::directories`].
    inodes: RefCell<ObjectLru<ObjectId, Vec<u8>>>,
    /// Prefetched directory windows keyed by `(content_root, after)`,
    /// bounded to at most [`WIDE_ROOTS`] entries.
    prefetched: HashMap<PrefetchKey, Prefetched>,
    /// Insertion order for bounded eviction of [`Self::prefetched`].
    order: VecDeque<PrefetchKey>,
    /// Completed multi-directory lookahead batches, indexing [`LOOKAHEAD_WIDTHS`].
    batches: usize,
}

impl<'a> Lookahead<'a> {
    fn new(cached: &'a Cached<'a>) -> Self {
        Self {
            cached,
            directories: RefCell::new(ObjectLru::new(MEMO_PAGES)),
            inodes: RefCell::new(ObjectLru::new(MEMO_PAGES)),
            prefetched: HashMap::new(),
            order: VecDeque::new(),
            batches: 0,
        }
    }

    fn width(&self) -> usize {
        LOOKAHEAD_WIDTHS[self.batches.min(LOOKAHEAD_WIDTHS.len() - 1)]
    }

    fn take(&mut self, key: &PrefetchKey) -> Option<Prefetched> {
        self.prefetched.remove(key)
    }

    fn insert(&mut self, key: PrefetchKey, value: Prefetched) {
        if self.prefetched.insert(key.clone(), value).is_none() {
            self.order.push_back(key);
        }
        while self.prefetched.len() > WIDE_ROOTS {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.prefetched.remove(&oldest);
        }
    }
}

/// One directory frame retains one bounded window and its next-name boundary.
struct Frame {
    path: String,
    entry: EntryFacts,
    after: Option<PathName>,
    pending: std::vec::IntoIter<Child>,
    exhausted: bool,
}
impl Frame {
    fn new(path: String, entry: EntryFacts) -> Self {
        Self {
            path,
            entry,
            after: None,
            pending: Vec::new().into_iter(),
            exhausted: false,
        }
    }
}

/// The literal leading folders of an anchored glob, such as `a/b/` for
/// `a/b/**/*.js`: every path it matches starts with them. `None` when the
/// pattern is unanchored or starts with a wildcard. Follows the rule syntax
/// of `merge::Rule::glob`: a leading `!` and a trailing `/` are dropped, a
/// `/` anywhere else anchors, and only `*` and `?` are wildcards.
pub fn leading(pattern: &str) -> Option<String> {
    let body = pattern.strip_prefix('!').unwrap_or(pattern);
    let body = body.strip_suffix('/').unwrap_or(body);
    if !body.contains('/') {
        return None;
    }
    let body = body.strip_prefix('/').unwrap_or(body);
    let literal = &body[..body.find(['*', '?']).unwrap_or(body.len())];
    Some(literal[..literal.rfind('/')? + 1].to_owned())
}

/// True when some path below the folder `path` can start with `folders`.
fn agrees(folders: &str, path: &str) -> bool {
    let path = path.trim_start_matches('/');
    let below = if path.is_empty() {
        String::new()
    } else {
        format!("{path}/")
    };
    folders.starts_with(&below) || below.starts_with(folders)
}

pub struct Walker<'a> {
    /// Directory pages and the inode table's upper pages, read once per walk.
    /// When [`Self::lookahead`] is active, this memo holds inode tree pages
    /// only, while [`Lookahead::directories`] holds directory pages separately.
    memo: Memo<'a>,
    snap: &'a root::Snap,
    stack: Vec<Frame>,
    top: Option<(String, EntryFacts)>,
    /// Folders every descended folder agrees with, from [`leading`].
    within: Option<String>,
    /// Names a directory page takes at most.
    window: usize,
    /// Optional adaptive lookahead state when backed by [`Cached`].
    lookahead: Option<Lookahead<'a>>,
}
impl<'a> Walker<'a> {
    pub fn new(
        reader: &'a StorePorts,
        snap: &'a root::Snap,
        path: &str,
    ) -> Result<Self, SdkRefusal> {
        Self::within(reader, snap, path, None)
    }

    /// Resume in component order after a saved path. Ancestor directory frames
    /// start after their cursor component, while the cursor directory itself is
    /// entered before its children. Missing components on one side of a diff do
    /// not require walking that side's earlier siblings.
    pub fn after(
        reader: &'a StorePorts,
        snap: &'a root::Snap,
        path: &str,
        after: Option<&str>,
    ) -> Result<Self, SdkRefusal> {
        let mut walker = Self::new(reader, snap, path)?;
        let Some(after) = after else {
            return Ok(walker);
        };
        let rest = if path == "/" {
            after.strip_prefix('/')
        } else if after == path {
            Some("")
        } else {
            after.strip_prefix(path).and_then(|s| s.strip_prefix('/'))
        }
        .ok_or_else(|| args::invalid("resume path is outside the query path"))?;
        if walker.top.is_some() {
            walker.top = None;
            return Ok(walker);
        }
        let mut current = path.to_owned();
        for component in rest.split('/').filter(|s| !s.is_empty()) {
            let name =
                PathName::new(component).map_err(|_| args::invalid("invalid resume component"))?;
            let Some(frame) = walker.stack.last_mut() else {
                break;
            };
            frame.after = Some(name.clone());
            current = layerfs_content::compare::tree::join(&current, &name);
            let entry = root::find(&walker.memo, &snap.tree, &current)?;
            match entry {
                Some(entry) if entry.value.kind == InodeKind::Directory => {
                    walker.stack.push(Frame::new(current.clone(), entry));
                }
                _ => break,
            }
        }
        Ok(walker)
    }

    /// A walk that descends only into folders that agree with `within`. Its
    /// entries are the full walk's, less those no path starting with
    /// `within` can be, in the same order. A walk from above `within` starts
    /// at `within` itself: the folders on the way are shorter than it.
    /// Lookups, directory pages and inode values are read through `pages`.
    pub fn within(
        pages: &'a dyn AuthenticatedObjects,
        snap: &'a root::Snap,
        path: &str,
        within: Option<String>,
    ) -> Result<Self, SdkRefusal> {
        let memo = Memo::new(pages);
        let entry = root::existing(&memo, snap, path)?;
        Ok(Self::from_entry(memo, snap, path, entry, within))
    }

    /// [`Self::within`] from `path`'s entry, already looked up through
    /// `memo` (#818 R3): the call's one path walk is not repeated, and the
    /// walk reads its pages through the same memo.
    pub fn from_entry(
        memo: Memo<'a>,
        snap: &'a root::Snap,
        path: &str,
        entry: EntryFacts,
        within: Option<String>,
    ) -> Self {
        let (mut stack, mut top) = (Vec::new(), None);
        if entry.value.kind != InodeKind::Directory {
            top = Some((path.to_owned(), entry));
        } else {
            match within.as_deref() {
                None => stack.push(Frame::new(path.to_owned(), entry)),
                Some(folders) if !agrees(folders, path) => {}
                Some(folders) => {
                    let deeper = format!("/{}", folders.trim_end_matches('/'));
                    let start = if deeper.len() > path.len() {
                        // A name the lookup refuses cannot be walked into.
                        root::find(&memo, &snap.tree, &deeper)
                            .ok()
                            .flatten()
                            .filter(|entry| entry.value.kind == InodeKind::Directory)
                            .map(|entry| (deeper, entry))
                    } else {
                        Some((path.to_owned(), entry))
                    };
                    stack.extend(start.map(|(path, entry)| Frame::new(path, entry)));
                }
            }
        }
        Self {
            memo,
            snap,
            stack,
            top,
            within,
            window: DIRECTORY_WINDOW,
            lookahead: None,
        }
    }

    /// [`Self::within`] backed by [`Cached`] with adaptive lookahead
    /// prefetching and separate directory/inode memos.
    pub fn within_cached(
        cached: &'a Cached<'a>,
        snap: &'a root::Snap,
        path: &str,
        within: Option<String>,
    ) -> Result<Self, SdkRefusal> {
        let memo = Memo::new(cached);
        let entry = root::existing(&memo, snap, path)?;
        let mut walker = Self::from_entry(memo, snap, path, entry, within);
        walker.lookahead = Some(Lookahead::new(cached));
        Ok(walker)
    }

    /// [`Self::after`] backed by [`Cached`] with adaptive lookahead
    /// prefetching and separate directory/inode memos.
    pub fn after_cached(
        cached: &'a Cached<'a>,
        snap: &'a root::Snap,
        path: &str,
        after: Option<&str>,
    ) -> Result<Self, SdkRefusal> {
        let memo = Memo::new(cached);
        let entry = root::existing(&memo, snap, path)?;
        Self::from_entry_after_cached(cached, memo, snap, path, entry, None, after, false)
    }

    /// [`Self::from_entry_after`] backed by [`Cached`] with adaptive lookahead
    /// prefetching and separate directory/inode memos.
    #[allow(clippy::too_many_arguments)]
    pub fn from_entry_after_cached(
        cached: &'a Cached<'a>,
        memo: Memo<'a>,
        snap: &'a root::Snap,
        path: &str,
        entry: EntryFacts,
        within: Option<String>,
        after: Option<&str>,
        inclusive: bool,
    ) -> Result<Self, SdkRefusal> {
        let mut walker = Self::from_entry_after(memo, snap, path, entry, within, after, inclusive)?;
        walker.lookahead = Some(Lookahead::new(cached));
        Ok(walker)
    }

    /// Uses [`WIDE_DIRECTORY_WINDOW`] names per directory page.
    pub fn set_wide(&mut self) {
        self.window = WIDE_DIRECTORY_WINDOW;
    }

    /// [`Self::from_entry`] resumed at `after` in component order (`inclusive`
    /// re-emits `after` itself when it is a non-directory entry so callers like
    /// `file.grep` can resume mid-file; `!inclusive` resumes strictly after
    /// `after`, entering `after`'s children first if `after` is a directory).
    pub fn from_entry_after(
        memo: Memo<'a>,
        snap: &'a root::Snap,
        path: &str,
        entry: EntryFacts,
        within: Option<String>,
        after: Option<&str>,
        inclusive: bool,
    ) -> Result<Self, SdkRefusal> {
        let mut walker = Self::from_entry(memo, snap, path, entry, within);
        let Some(after) = after else {
            return Ok(walker);
        };
        if let Some((ref top_path, _)) = walker.top {
            if !inclusive || top_path != after {
                walker.top = None;
            }
            return Ok(walker);
        }
        let Some(start_path) = walker.stack.first().map(|frame| frame.path.clone()) else {
            return Ok(walker);
        };
        let rest = if start_path == "/" {
            after.strip_prefix('/')
        } else if after == start_path {
            Some("")
        } else {
            after
                .strip_prefix(&start_path)
                .and_then(|s| s.strip_prefix('/'))
        }
        .ok_or_else(|| args::invalid("resume path is outside the query path"))?;
        let components: Vec<&str> = rest.split('/').filter(|s| !s.is_empty()).collect();
        let last_idx = components.len().saturating_sub(1);
        let mut current = start_path;
        for (idx, component) in components.iter().enumerate() {
            let name =
                PathName::new(component).map_err(|_| args::invalid("invalid resume component"))?;
            let Some(frame) = walker.stack.last_mut() else {
                break;
            };
            frame.after = Some(name.clone());
            current = layerfs_content::compare::tree::join(&current, &name);
            let found = root::find(&walker.memo, &snap.tree, &current)?;
            if idx == last_idx && inclusive {
                if let Some(entry) = found {
                    if entry.value.kind != InodeKind::Directory {
                        walker.top = Some((current, entry));
                    } else if walker.within.as_deref().is_none_or(|w| agrees(w, &current)) {
                        walker.stack.push(Frame::new(current, entry));
                    }
                }
                break;
            }
            match found {
                Some(entry)
                    if entry.value.kind == InodeKind::Directory
                        && walker.within.as_deref().is_none_or(|w| agrees(w, &current)) =>
                {
                    walker.stack.push(Frame::new(current.clone(), entry));
                }
                _ => break,
            }
        }
        Ok(walker)
    }

    /// Does not descend into the folder `path`, the entry [`Self::next`]
    /// just answered: a folder a search leaves out is not read.
    pub fn skip(&mut self, path: &str) {
        if self.stack.last().is_some_and(|frame| frame.path == path) {
            self.stack.pop();
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<(String, EntryFacts)>, SdkRefusal> {
        self.next_excluding(&|_| false)
    }

    /// Advances the walk in strict pre-order depth-first lexical order. When
    /// backed by [`Cached`], evaluates `within` and `excluded` before adding
    /// upcoming sibling directories to an adaptive prefetch batch so pruned
    /// subtrees trigger zero storage reads.
    pub fn next_excluding(
        &mut self,
        excluded: &impl Fn(&str) -> bool,
    ) -> Result<Option<(String, EntryFacts)>, SdkRefusal> {
        if let Some(top) = self.top.take() {
            return Ok(Some(top));
        }
        loop {
            let needs_fill = match self.stack.last() {
                None => return Ok(None),
                Some(frame) => frame.pending.len() == 0 && !frame.exhausted,
            };
            if needs_fill {
                if self.lookahead.is_some() {
                    self.fill_top_with_lookahead(excluded)?;
                } else {
                    self.fill_top_unbatched()?;
                }
            }
            let frame = self.stack.last_mut().expect("stack non-empty");
            let Some((name, serial, value)) = frame.pending.next() else {
                self.stack.pop();
                continue;
            };
            let path = layerfs_content::compare::tree::join(&frame.path, &name);
            let value = value.ok_or_else(|| args::failed("missing bound inode"))?;
            let entry = EntryFacts { serial, value };
            if value.kind == InodeKind::Directory
                && self.within.as_deref().is_none_or(|w| agrees(w, &path))
            {
                self.stack.push(Frame::new(path.clone(), entry));
            }
            return Ok(Some((path, entry)));
        }
    }

    fn fill_top_unbatched(&mut self) -> Result<(), SdkRefusal> {
        let frame = self.stack.last_mut().expect("stack non-empty");
        let page = list_after(
            &self.memo,
            DirectoryRoot(frame.entry.value.content_root),
            frame.after.as_ref(),
            self.window,
            DIRECTORY_BYTES,
            &mut DirectoryReadWork::default(),
        )
        .map_err(args::content)?;
        frame.exhausted = page.continuation.is_none();
        frame.after = page.continuation;
        let serials = page
            .entries
            .iter()
            .map(|(_, serial)| *serial)
            .collect::<Vec<_>>();
        let values = self
            .snap
            .tree
            .values(&self.memo, &serials)
            .map_err(args::content)?;
        frame.pending = page
            .entries
            .into_iter()
            .zip(values)
            .map(|((name, serial), value)| (name, serial, value))
            .collect::<Vec<_>>()
            .into_iter();
        Ok(())
    }

    fn fill_top_with_lookahead(
        &mut self,
        excluded: &impl Fn(&str) -> bool,
    ) -> Result<(), SdkRefusal> {
        let top_key = {
            let frame = self.stack.last().expect("stack non-empty");
            (frame.entry.value.content_root, frame.after.clone())
        };
        if let Some(prefetched) = self.lookahead.as_mut().expect("lookahead").take(&top_key) {
            let frame = self.stack.last_mut().expect("stack non-empty");
            frame.exhausted = prefetched.continuation.is_none();
            frame.after = prefetched.continuation;
            frame.pending = prefetched.entries.into_iter();
            return Ok(());
        }

        // Collect upcoming unexpanded directories in exact DFS priority order:
        // top frame first, then remaining children of ancestor frames from
        // deepest to shallowest.
        let width = self.lookahead.as_ref().expect("lookahead").width();
        let mut batch: Vec<PrefetchKey> = Vec::with_capacity(width.min(16));
        let mut seen: HashSet<PrefetchKey> = HashSet::new();
        seen.insert(top_key.clone());
        batch.push(top_key.clone());
        {
            let prefetched = &self.lookahead.as_ref().expect("lookahead").prefetched;
            'collect: for ancestor in self.stack.iter().rev().skip(1) {
                for (name, _serial, value) in ancestor.pending.as_slice() {
                    if batch.len() >= width {
                        break 'collect;
                    }
                    let Some(value) = value else {
                        continue;
                    };
                    if value.kind != InodeKind::Directory {
                        continue;
                    }
                    let child_path = layerfs_content::compare::tree::join(&ancestor.path, name);
                    if self
                        .within
                        .as_deref()
                        .is_some_and(|w| !agrees(w, &child_path))
                    {
                        continue;
                    }
                    if excluded(&child_path) {
                        continue;
                    }
                    let key = (value.content_root, None);
                    if prefetched.contains_key(&key) || !seen.insert(key.clone()) {
                        continue;
                    }
                    batch.push(key);
                }
            }
        }

        let (top_page, listed_siblings) = {
            let lookahead = self.lookahead.as_mut().expect("lookahead");
            let mut listed_siblings = Vec::new();
            if batch.len() > 1 {
                lookahead.batches = lookahead.batches.saturating_add(1);
                let roots: Vec<ObjectId> = batch.iter().map(|(root, _)| *root).collect();
                lookahead.cached.hold_each(&roots).map_err(args::content)?;
                let top_dirs = EachMemo::new(lookahead.cached, &lookahead.directories);
                let top_page = list_after(
                    &top_dirs,
                    DirectoryRoot(top_key.0),
                    top_key.1.as_ref(),
                    self.window,
                    DIRECTORY_BYTES,
                    &mut DirectoryReadWork::default(),
                );
                let top_page = match top_page {
                    Ok(page) => page,
                    Err(err) if err == FULL => {
                        let page = list_after(
                            &self.memo,
                            DirectoryRoot(top_key.0),
                            top_key.1.as_ref(),
                            self.window,
                            DIRECTORY_BYTES,
                            &mut DirectoryReadWork::default(),
                        );
                        match page {
                            Ok(page) => page,
                            Err(err) => {
                                lookahead.cached.release_held();
                                return Err(args::content(err));
                            }
                        }
                    }
                    Err(err) => {
                        lookahead.cached.release_held();
                        return Err(args::content(err));
                    }
                };
                for key in batch.into_iter().skip(1) {
                    if !lookahead.cached.is_held(key.0) {
                        continue;
                    }
                    let sib_dirs = EachMemo::new(lookahead.cached, &lookahead.directories);
                    match list_after(
                        &sib_dirs,
                        DirectoryRoot(key.0),
                        key.1.as_ref(),
                        self.window,
                        DIRECTORY_BYTES,
                        &mut DirectoryReadWork::default(),
                    ) {
                        Ok(page) => listed_siblings.push((key, page)),
                        Err(_) => {
                            if let Some(failure) = sib_dirs.demand.into_inner() {
                                lookahead.cached.release_held();
                                return Err(args::content(failure));
                            }
                        }
                    }
                }
                lookahead.cached.release_held();
                (top_page, listed_siblings)
            } else {
                let top_dirs = EachMemo::new(lookahead.cached, &lookahead.directories);
                let top_page = match list_after(
                    &top_dirs,
                    DirectoryRoot(top_key.0),
                    top_key.1.as_ref(),
                    self.window,
                    DIRECTORY_BYTES,
                    &mut DirectoryReadWork::default(),
                ) {
                    Ok(page) => page,
                    Err(err) if err == FULL => list_after(
                        &self.memo,
                        DirectoryRoot(top_key.0),
                        top_key.1.as_ref(),
                        self.window,
                        DIRECTORY_BYTES,
                        &mut DirectoryReadWork::default(),
                    )
                    .map_err(args::content)?,
                    Err(err) => return Err(args::content(err)),
                };
                (top_page, listed_siblings)
            }
        };

        // Bind listed serials through the dedicated `inodes` memo
        // (`lookahead.inodes`) in waves of up to `VALUES` (1,024) serials.
        let top_len = top_page.entries.len();
        let total_serials: usize = top_len
            + listed_siblings
                .iter()
                .map(|(_, page)| page.entries.len())
                .sum::<usize>();
        let mut all_serials: Vec<u64> = Vec::with_capacity(total_serials);
        all_serials.extend(top_page.entries.iter().map(|(_, serial)| *serial));
        for (_, page) in &listed_siblings {
            all_serials.extend(page.entries.iter().map(|(_, serial)| *serial));
        }
        let mut bound_values: Vec<Option<InodeValue>> = Vec::with_capacity(total_serials);
        let mut wave_start = 0;
        {
            let lookahead = self.lookahead.as_ref().expect("lookahead");
            while wave_start < all_serials.len() {
                let wave_end = (wave_start + VALUES).min(all_serials.len());
                let wave_inodes = EachMemo::new(lookahead.cached, &lookahead.inodes);
                match self
                    .snap
                    .tree
                    .values(&wave_inodes, &all_serials[wave_start..wave_end])
                {
                    Ok(values) => {
                        bound_values.extend(values);
                        wave_start = wave_end;
                    }
                    Err(err) => {
                        // Propagate demand-level (transport/session) failures immediately.
                        if let Some(failure) = wave_inodes.demand.into_inner() {
                            return Err(args::content(failure));
                        }
                        if listed_siblings.is_empty() {
                            if err == FULL {
                                let values = self
                                    .snap
                                    .tree
                                    .values(&self.memo, &all_serials[wave_start..wave_end])
                                    .map_err(args::content)?;
                                bound_values.extend(values);
                                wave_start = wave_end;
                                continue;
                            }
                            return Err(args::content(err));
                        }
                        // An object-level error (or FULL) in a multi-directory wave may
                        // belong to a speculative sibling; bind only the active top
                        // frame's remaining serials and leave unbound siblings unprefetched.
                        if wave_start < top_len {
                            let top_inodes = EachMemo::new(lookahead.cached, &lookahead.inodes);
                            let top_rest = match self
                                .snap
                                .tree
                                .values(&top_inodes, &all_serials[wave_start..top_len])
                            {
                                Ok(values) => values,
                                Err(top_err) if top_err == FULL => self
                                    .snap
                                    .tree
                                    .values(&self.memo, &all_serials[wave_start..top_len])
                                    .map_err(args::content)?,
                                Err(top_err) => return Err(args::content(top_err)),
                            };
                            bound_values.extend(top_rest);
                        }
                        break;
                    }
                }
            }
        }

        let mut values_iter = bound_values.into_iter();
        let top_entries: Vec<Child> = top_page
            .entries
            .into_iter()
            .zip(values_iter.by_ref().take(top_len))
            .map(|((name, serial), value)| (name, serial, value))
            .collect();
        {
            let frame = self.stack.last_mut().expect("stack non-empty");
            frame.exhausted = top_page.continuation.is_none();
            frame.after = top_page.continuation;
            frame.pending = top_entries.into_iter();
        }

        let lookahead = self.lookahead.as_mut().expect("lookahead");
        for (key, page) in listed_siblings {
            let needed = page.entries.len();
            if values_iter.len() < needed {
                break;
            }
            let entries: Vec<Child> = page
                .entries
                .into_iter()
                .zip(values_iter.by_ref().take(needed))
                .map(|((name, serial), value)| (name, serial, value))
                .collect();
            lookahead.insert(
                key,
                Prefetched {
                    entries,
                    continuation: page.continuation,
                },
            );
        }
        Ok(())
    }
}

pub fn walk(
    reader: &StorePorts,
    snap: &root::Snap,
    path: &str,
    visit: impl FnMut(&str, EntryFacts) -> Result<bool, SdkRefusal>,
) -> Result<(), SdkRefusal> {
    walk_within(reader, snap, path, None, visit)
}

/// [`walk_within`] from `path`'s entry, looked up through `memo`
/// ([`Walker::from_entry`]), leaving out every path `excluded` says, and
/// not descending into an excluded folder; its directory pages take at most
/// [`WIDE_DIRECTORY_WINDOW`] names when `wide` (#818 R6).
#[allow(clippy::too_many_arguments)]
pub fn walk_excluding<'a>(
    memo: Memo<'a>,
    snap: &'a root::Snap,
    path: &str,
    entry: EntryFacts,
    within: Option<String>,
    wide: bool,
    excluded: impl Fn(&str) -> bool,
    visit: impl FnMut(&str, EntryFacts) -> Result<bool, SdkRefusal>,
) -> Result<(), SdkRefusal> {
    walk_excluding_after(
        memo, snap, path, entry, within, wide, None, false, excluded, visit,
    )
}

/// [`walk_excluding`] resumed from `after` in component order (see
/// [`Walker::from_entry_after`]).
#[allow(clippy::too_many_arguments)]
pub fn walk_excluding_after<'a>(
    memo: Memo<'a>,
    snap: &'a root::Snap,
    path: &str,
    entry: EntryFacts,
    within: Option<String>,
    wide: bool,
    after: Option<&str>,
    inclusive: bool,
    excluded: impl Fn(&str) -> bool,
    mut visit: impl FnMut(&str, EntryFacts) -> Result<bool, SdkRefusal>,
) -> Result<(), SdkRefusal> {
    let mut walker = Walker::from_entry_after(memo, snap, path, entry, within, after, inclusive)?;
    if wide {
        walker.window = WIDE_DIRECTORY_WINDOW;
    }
    if walker
        .stack
        .last()
        .is_some_and(|frame| excluded(&frame.path))
    {
        walker.stack.pop();
    }
    while let Some((path, entry)) = walker.next()? {
        if excluded(&path) {
            walker.skip(&path);
            continue;
        }
        if !visit(&path, entry)? {
            break;
        }
    }
    Ok(())
}

/// [`walk_excluding_after`] backed by [`Cached`] with adaptive lookahead
/// prefetching and separate directory/inode memos.
#[allow(clippy::too_many_arguments)]
pub fn walk_excluding_after_cached<'a>(
    cached: &'a Cached<'a>,
    memo: Memo<'a>,
    snap: &'a root::Snap,
    path: &str,
    entry: EntryFacts,
    within: Option<String>,
    wide: bool,
    after: Option<&str>,
    inclusive: bool,
    excluded: impl Fn(&str) -> bool,
    mut visit: impl FnMut(&str, EntryFacts) -> Result<bool, SdkRefusal>,
) -> Result<(), SdkRefusal> {
    let mut walker =
        Walker::from_entry_after_cached(cached, memo, snap, path, entry, within, after, inclusive)?;
    if wide {
        walker.set_wide();
    }
    if walker
        .stack
        .last()
        .is_some_and(|frame| excluded(&frame.path))
    {
        walker.stack.pop();
    }
    while let Some((path, entry)) = walker.next_excluding(&excluded)? {
        if excluded(&path) {
            walker.skip(&path);
            continue;
        }
        if !visit(&path, entry)? {
            break;
        }
    }
    Ok(())
}

/// [`walk`] through a [`Walker::within`].
pub fn walk_within(
    pages: &dyn AuthenticatedObjects,
    snap: &root::Snap,
    path: &str,
    within: Option<String>,
    mut visit: impl FnMut(&str, EntryFacts) -> Result<bool, SdkRefusal>,
) -> Result<(), SdkRefusal> {
    let mut walker = Walker::within(pages, snap, path, within)?;
    while let Some((path, entry)) = walker.next()? {
        if !visit(&path, entry)? {
            break;
        }
    }
    Ok(())
}
