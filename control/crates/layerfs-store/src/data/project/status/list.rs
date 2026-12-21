//! `project.list` (call surface 2.0): one page of the home's projects, each
//! answered as [`super::get`] answers one, Store by Store in name order.
//! Candidate Stores are probed in ordered windows bounded by the remaining
//! page budget, grouped by the server their probes wait on, up to [`AT_ONCE`]
//! servers at a time; a server that did not answer is not asked again for
//! its other Stores.
use crate::admin::record::store::{StoreRecord, StoreRef};
use crate::admin::status::formats;
use crate::admin::status::state::{self as store_state, Machines};
use crate::data::project::frame::ListedProject;
use crate::data::project::record::project::ProjectRecord;
use crate::data::project::status::live;
use crate::data::project::status::state::{self, Listing};
use layerfs_home::disk::paths;
use layerfs_home::names::StoreName;
use layerfs_home::reply::cursor;
use layerfs_home::reply::outcome::{failed, refused, Outcome};
use layerfs_home::reply::state::State;
use layerfs_protocol::sdk::{SdkRefusal, SdkValue};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::get::{row, says};

type Result<T> = std::result::Result<T, SdkRefusal>;

/// The call a `project.list` cursor belongs to.
const LIST: &str = "project.list";
/// The most bytes of rows one page holds before it ends early with a cursor.
const PAGE_BYTES: usize = layerfs_home::log::calls::PAGE_BYTES;
/// The most servers probed at the same time: each holds one thread and at
/// most one connection to its server.
const AT_ONCE: usize = 8;
/// A conservative lower bound on one serialized row's byte length, used to
/// bound the Store probe window when `PAGE_BYTES` is nearly full.
const MIN_ROW_BYTES: usize = 32;

type StoreLive = Option<std::result::Result<Vec<ListedProject>, &'static str>>;

struct Candidate {
    store: String,
    record: StoreRecord,
    names: Vec<String>,
}

struct ProbeGroup {
    server: Option<String>,
    stores: Vec<usize>,
}

/// `project.list({ store, limit, cursor, with: stats })`.
#[derive(Clone, Debug, Default)]
pub struct ProjectList {
    /// The one Store it lists.
    pub store: Option<StoreName>,
    /// The most rows in one page.
    pub limit: Option<i64>,
    /// The `next_cursor` of the page before; it carries the filters only.
    pub cursor: Option<String>,
    /// Whether each row carries `size` (`--with stats`).
    pub stats: bool,
}

/// The Stores a listing reads, in name order: the one named, else every
/// Store the home records from `from` on.
fn stores(home: &Path, named: Option<&str>, from: &str) -> Result<Vec<(String, StoreRecord)>> {
    if let Some(store) = named {
        // a named listing agrees with every Store call: a Store the home
        // does not record is `NoSuchStore`
        let record = StoreRecord::read(home, store)?
            .ok_or_else(|| refused("NoSuchStore", format!("no Store named {store}")))?;
        return Ok(vec![(store.to_owned(), record)]);
    }
    let mut records = Vec::new();
    for store in paths::names(&home.join("store")).map_err(failed)? {
        if store.as_str() < from {
            continue;
        }
        if let Some(record) = StoreRecord::read(home, &store)? {
            records.push((store, record));
        }
    }
    Ok(records)
}

/// The block Store `record` puts on its projects, caching each machine's
/// records-only state once in `derived`.
fn store_block_cached(
    home: &Path,
    record: &StoreRecord,
    machines: Machines,
    derived: &mut BTreeMap<String, State>,
) -> Result<Option<State>> {
    let under = match store_state::placed(record) {
        Some(on) => {
            if !derived.contains_key(on) {
                derived.insert(on.to_owned(), machines(home, on)?);
            }
            derived.get(on)
        }
        None => None,
    };
    let state = store_state::recorded_under(record, under)?;
    Ok(state.blocks("store", record.name()))
}

/// Whether `refusal` means the server or worker did not answer at all, so
/// sibling Stores on the same server should be short-circuited without
/// waiting again. Store-level refusals (authentication failure, missing
/// database, outdated schema, `Busy`, etc.) return `false`.
fn short_circuits(record: &StoreRecord, refusal: &SdkRefusal) -> bool {
    match record.store_ref() {
        Ok(StoreRef::Postgres { .. }) => {
            crate::backend::postgresql::open::not_connected(&refusal.message)
        }
        Ok(StoreRef::Sqlite { .. }) => {
            matches!(refusal.code.as_str(), "Unavailable" | "Unknown")
        }
        Err(_) => false,
    }
}

/// Probes unblocked Stores in `window`, grouped by server, up to [`AT_ONCE`]
/// server groups concurrently. Servers that did not answer are recorded in
/// `dead_servers` for any later windows in the same `project.list` call.
fn probe_window(
    home: &Path,
    window: &[Candidate],
    blocks: &[Option<State>],
    stats: bool,
    dead_servers: &mut BTreeMap<String, &'static str>,
) -> Vec<StoreLive> {
    let mut lives: Vec<StoreLive> = vec![None; window.len()];
    let mut groups: Vec<ProbeGroup> = Vec::new();
    let mut of_server: BTreeMap<String, usize> = BTreeMap::new();
    for (at, (candidate, block)) in window.iter().zip(blocks).enumerate() {
        if block.is_some() {
            continue;
        }
        let server = formats::server(&candidate.record);
        if let Some(reason) = server.as_deref().and_then(|s| dead_servers.get(s).copied()) {
            lives[at] = Some(Err(reason));
            continue;
        }
        match server {
            Some(server) => {
                let idx = *of_server.entry(server.clone()).or_insert_with(|| {
                    let idx = groups.len();
                    groups.push(ProbeGroup {
                        server: Some(server),
                        stores: Vec::new(),
                    });
                    idx
                });
                groups[idx].stores.push(at);
            }
            None => groups.push(ProbeGroup {
                server: None,
                stores: vec![at],
            }),
        }
    }
    if groups.is_empty() {
        return lives;
    }
    let next = AtomicUsize::new(0);
    // a probe thread works for this thread's home: a worker call made there
    // sends this thread's home id (`disk::guest`), which a new thread does
    // not have of its own
    let home_id = layerfs_home::disk::guest::current_id();
    let take = || {
        let _home = layerfs_home::disk::guest::sent(home_id.as_deref());
        let mut done = Vec::new();
        while let Some(group) = groups.get(next.fetch_add(1, Ordering::Relaxed)) {
            done.push(probe_group(home, window, group, stats));
        }
        done
    };
    let done = std::thread::scope(|scope| {
        let helpers: Vec<_> = (1..groups.len().min(AT_ONCE))
            .filter_map(|_| {
                std::thread::Builder::new()
                    .name("layerfs-project-list".into())
                    .spawn_scoped(scope, take)
                    .ok()
            })
            .collect();
        let mut done = take();
        for helper in helpers {
            match helper.join() {
                Ok(more) => done.extend(more),
                Err(panic) => std::panic::resume_unwind(panic),
            }
        }
        done
    });
    for (answers, dead) in done {
        for (at, answer) in answers {
            lives[at] = Some(answer);
        }
        if let Some((server, reason)) = dead {
            dead_servers.insert(server, reason);
        }
    }
    lives
}

/// Probes one server group's Stores in turn, short-circuiting the rest of the
/// group if the server or worker did not answer.
fn probe_group(
    home: &Path,
    window: &[Candidate],
    group: &ProbeGroup,
    stats: bool,
) -> (
    Vec<(usize, std::result::Result<Vec<ListedProject>, &'static str>)>,
    Option<(String, &'static str)>,
) {
    let mut answers = Vec::with_capacity(group.stores.len());
    let mut short_circuit: Option<&'static str> = None;
    for &at in &group.stores {
        if let Some(reason) = short_circuit {
            answers.push((at, Err(reason)));
            continue;
        }
        let candidate = &window[at];
        match live::projects(home, &candidate.store, &candidate.record, stats) {
            Ok(projects) => answers.push((at, Ok(projects))),
            Err(refusal) => {
                let reason = state::unread(&refusal);
                if short_circuits(&candidate.record, &refusal) {
                    short_circuit = Some(reason);
                }
                answers.push((at, Err(reason)));
            }
        }
    }
    let dead = short_circuit.and_then(|reason| group.server.clone().map(|s| (s, reason)));
    (answers, dead)
}

/// `project.list({ store, limit, cursor, with: stats })`: one page of the
/// home's projects by Store, then name. A project of a Store that cannot
/// be opened is listed `blocked`; one the Store does not list is hidden. A
/// page ends at `limit` rows, or early past 64 KiB of rows, with
/// `next_cursor`; the cursor carries the `store` filter only.
pub fn list(home: &Path, request: &ProjectList, machines: Machines) -> Outcome {
    let limit = cursor::limit(LIST, request.limit, cursor::DEFAULT_LIMIT)? as usize;
    let given = request.store.as_ref().map(StoreName::as_str);
    let filters = [("store", SdkValue::opt_text(given))];
    let carried = (request.cursor.as_deref())
        .map(|made| cursor::resume(LIST, made, &filters))
        .transpose()?;
    let named = match &carried {
        Some(carried) => carried.text("store").map(str::to_owned),
        None => given.map(str::to_owned),
    };
    // where the page before ended: its last project, `<store>/<name>`
    let after = match carried.as_ref().map(|carried| carried.place()) {
        Some(SdkValue::Text(at)) => Some(at.clone()),
        _ => None,
    };
    let (after_store, after_name) = match after.as_deref().and_then(|at| at.split_once('/')) {
        Some((store, name)) => (store.to_owned(), Some(name.to_owned())),
        None => (String::new(), None),
    };
    let mut candidates = Vec::new();
    for (store, record) in stores(home, named.as_deref(), &after_store)? {
        let dir = paths::store_dir(home, &store).join("project");
        let mut names = paths::names(&dir).map_err(failed)?;
        if let (true, Some(after)) = (store == after_store, &after_name) {
            names.retain(|name| name > after);
        }
        if names.is_empty() {
            continue;
        }
        candidates.push(Candidate {
            store,
            record,
            names,
        });
    }
    let mut derived: BTreeMap<String, State> = BTreeMap::new();
    let mut dead_servers: BTreeMap<String, &'static str> = BTreeMap::new();
    let mut items: Vec<SdkValue> = Vec::new();
    let (mut spent, mut next) = (0usize, None);
    let mut start = 0usize;
    'windows: while start < candidates.len() {
        let row_budget = (limit + 1).saturating_sub(items.len());
        let byte_budget = PAGE_BYTES.saturating_sub(spent) / MIN_ROW_BYTES + 2;
        let budget = row_budget.min(byte_budget).max(1);
        let mut end = start;
        let mut potential = 0usize;
        while end < candidates.len() && (end == start || potential < budget) {
            potential = potential.saturating_add(candidates[end].names.len());
            end += 1;
        }
        let window = &candidates[start..end];
        let mut blocks = Vec::with_capacity(window.len());
        for candidate in window {
            blocks.push(store_block_cached(
                home,
                &candidate.record,
                machines,
                &mut derived,
            )?);
        }
        let lives = probe_window(home, window, &blocks, request.stats, &mut dead_servers);
        for ((candidate, block), live) in window.iter().zip(&blocks).zip(&lives) {
            for name in &candidate.names {
                let Some(entry) = ProjectRecord::read(home, &candidate.store, name)? else {
                    continue;
                };
                let said = says(live, &entry, name);
                let Some(state) =
                    state::derive(home, &candidate.record, name, &entry, block.as_ref(), said)
                else {
                    continue;
                };
                let listed = match said {
                    Listing::Listed(listed) => Some(listed),
                    _ => None,
                };
                let item = row(&entry, &candidate.record, &state, listed, request.stats);
                let cost = layerfs_home::json::print(&item).len();
                if items.len() == limit || (!items.is_empty() && spent + cost > PAGE_BYTES) {
                    next = items
                        .last()
                        .and_then(|last| last.get_text("project").map(str::to_owned));
                    break 'windows;
                }
                spent += cost;
                items.push(item);
            }
        }
        start = end;
    }
    // the next page's cursor carries the filter this page ran with
    let carry = [("store", SdkValue::opt_text(named))];
    let next_cursor = next.map(|at| SdkValue::Text(cursor::make(LIST, SdkValue::Text(at), &carry)));
    Ok(SdkValue::map([
        ("items", SdkValue::List(items)),
        ("next_cursor", next_cursor.unwrap_or_default()),
    ]))
}
