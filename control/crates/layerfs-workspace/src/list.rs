//! `workspace.list` (call surface 2.0): every mounted Workspace, or one
//! Sandbox's, from Workspace records alone; it asks no daemon. A Sandbox on
//! `native` or reached directly keeps its Workspace records in the home
//! (`sandbox/<name>/workspace/<id>.json`); every other Sandbox's are kept
//! by its machine's worker, asked once per ready machine with the names of
//! that machine's Sandboxes ([`OP`], [`in_worker`]). A machine that is not
//! ready is not contacted: its Sandboxes are named in `not_listed` with
//! `blocked_by`, as is a Sandbox that is not ready itself (with `--project`
//! or `--by`, only one that may hold a Workspace they select: not one
//! whose records, kept in the home, all belong to others); a worker that
//! does not answer names them with `reason` (`timeout`, `busy`, `lost`, or
//! `refused` with its refusal in `message`). Rows are ordered by Sandbox,
//! then name, and paged by cursor: a cursor carries the `--sandbox` filter
//! and the last row's place.
mod index;

use layerfs_home::disk::paths;
use layerfs_home::json;
use layerfs_home::reply::outcome::{refused, Outcome};
use layerfs_home::reply::state::State;
use layerfs_protocol::sdk::{SdkRefusal, SdkValue};
use layerfs_sandbox::record::discovery;
use layerfs_sandbox::record::{sandboxes, SandboxRecord, WorkspaceRecord};
use layerfs_store::admin::route::executor::{self, Executor};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

type Result<T> = std::result::Result<T, SdkRefusal>;

/// The worker operation that lists the Workspace records of named Sandboxes.
pub const OP: &str = "workspace.list";
/// The most remote machines asked at the same time: each holds one thread
/// and at most one connection to its worker.
const AT_ONCE: usize = 8;
/// Rows in a page when the caller names no limit.
const DEFAULT_LIMIT: i64 = 100;
/// The most rows in one page.
const MAX_LIMIT: i64 = 1000;
/// A page ends early, with a cursor, past this many bytes of rows.
const PAGE_BYTES: usize = 65536;
/// What a cursor of this call says it is for.
const CURSOR_FOR: &str = "workspace.list";

/// `workspace.list({ sandbox, project, by, limit, cursor })`.
#[derive(Clone, Debug, Default)]
pub struct ListRequest {
    /// Only this Sandbox's Workspaces.
    pub sandbox: Option<String>,
    /// Only Workspaces of this project, `<store>/<project>`.
    pub project: Option<String>,
    /// Only Workspaces these callers mounted, comma-separated: the whole
    /// caller, or a prefix ending in `_` which also matches the bare name.
    pub by: Option<String>,
    /// The most rows in one page, 1 to 1000.
    pub limit: Option<i64>,
    /// The `next_cursor` of the page before.
    pub cursor: Option<String>,
}

/// The rows `--project` and `--by` select, filtered before the page budget
/// at each record owner.
struct Select<'a> {
    project: Option<&'a str>,
    by: Option<&'a str>,
}

impl Select<'_> {
    fn record(&self, record: &WorkspaceRecord) -> bool {
        if let Some(project) = self.project {
            if record.qualified().as_deref() != Some(project) {
                return false;
            }
        }
        if let Some(by) = self.by {
            if !layerfs_home::log::calls::by_matches(by, record.caller()) {
                return false;
            }
        }
        true
    }

    /// Whether `--project` or `--by` was given.
    fn filters(&self) -> bool {
        self.project.is_some() || self.by.is_some()
    }

    /// The same test on a row's value form, as a worker of an earlier
    /// build sends it (no `caller` key: its rows match no `--by`).
    fn value(&self, value: &SdkValue) -> bool {
        if let Some(project) = self.project {
            if value.get_text("project") != Some(project) {
                return false;
            }
        }
        if let Some(by) = self.by {
            if !layerfs_home::log::calls::by_matches(by, value.get_text("caller")) {
                return false;
            }
        }
        true
    }
}

/// One Workspace row: its Sandbox, name and record.
struct Row {
    sandbox: String,
    name: String,
    item: SdkValue,
}

/// The row of Workspace record `record` of Sandbox `sandbox` (of project
/// `project`). A record from before every Workspace had a name is ordered
/// by its path, as the page index keys it, and shown by its id, the handle
/// its unmount takes (`<sandbox>:<id>`), or by its path when the worker
/// that kept it sent no id (an earlier build).
fn row(sandbox: &str, record: &SdkValue) -> Row {
    // records layout 4: each Workspace names its own project
    let project = record.get_text("project");
    let name = (record.get_text("name").or(record.get_text("path")))
        .unwrap_or("")
        .to_owned();
    let handle = (record.get_text("name"))
        .or(record.get_text("id"))
        .unwrap_or(&name);
    let mounted = record.get_int("created").map_or(SdkValue::Null, |ms| {
        SdkValue::Text(layerfs_home::reply::time::iso(ms))
    });
    let copied = |name: &str| record.get(name).cloned().unwrap_or_default();
    let item = SdkValue::map([
        ("workspace", SdkValue::Text(format!("{sandbox}:{handle}"))),
        ("branch", record.get("branch").cloned().unwrap_or_default()),
        ("sandbox", SdkValue::text(sandbox)),
        ("project", SdkValue::opt_text(project)),
        ("path", record.get("path").cloned().unwrap_or_default()),
        ("mounted_at", mounted),
        ("caller", copied("caller")),
        ("running", copied("running")),
        ("commands", copied("commands")),
        ("id", copied("id")),
    ]);
    Row {
        sandbox: sandbox.to_owned(),
        name,
        item,
    }
}

/// A source contributes its ordered prefix and whether it saw another row.
/// The same byte accounting is used in the record owner and in the caller.
struct Page {
    limit: usize,
    bytes: usize,
    rows: Vec<Row>,
    more: bool,
}

impl Page {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            bytes: 0,
            rows: Vec::new(),
            more: false,
        }
    }

    fn push(&mut self, row: Row) -> bool {
        if self.rows.len() == self.limit || self.bytes > PAGE_BYTES {
            self.more = true;
            return false;
        }
        self.bytes += json::print(&row.item).len();
        self.rows.push(row);
        true
    }

    fn sandbox(
        &mut self,
        name: &str,
        dir: &Path,
        after: Option<&(String, String)>,
        select: &Select<'_>,
    ) -> Result<()> {
        if self.more || after.is_some_and(|(at, _)| name < at.as_str()) {
            return Ok(());
        }
        let key = after
            .filter(|(at, _)| at == name)
            .map(|(_, key)| key.as_str());
        let remaining = if self.bytes > PAGE_BYTES {
            1
        } else {
            self.limit - self.rows.len() + 1
        };
        // the Sandbox's running commands, read once: each Workspace row
        // names its own (`None` when unreadable: unknown); filtered rows
        // cost no page budget
        let live = layerfs_sandbox::record::exec::running(dir);
        let filtered = |record: &WorkspaceRecord| select.record(record);
        index::visit(dir, key, remaining, &filtered, |record| {
            if !select.record(&record) {
                return true;
            }
            self.push(row(name, &shown(&record, live.as_deref())))
        })
    }

    fn merge(&mut self, mut other: Vec<Row>, more: bool) {
        other.append(&mut self.rows);
        other.sort_unstable_by(|a, b| (&a.sandbox, &a.name).cmp(&(&b.sandbox, &b.name)));
        self.bytes = 0;
        self.more |= more;
        for row in other {
            if !self.push(row) {
                break;
            }
        }
    }
}

/// The records a Sandbox folder `dir` holds, each `{ name, id, project,
/// branch, path, created, caller, running, commands }`.
fn records_in(dir: &Path) -> Result<Vec<SdkValue>> {
    let found = discovery::workspaces(dir)?;
    let live = layerfs_sandbox::record::exec::running(dir);
    Ok((found.iter())
        .map(|(_, record)| shown(record, live.as_deref()))
        .collect())
}

/// `running` and `commands` are null (unknown) when the Sandbox's exec
/// records could not be read (`live` is `None`), as in `sandbox.get`.
fn shown(
    record: &WorkspaceRecord,
    live: Option<&[layerfs_sandbox::record::exec::ExecRecord]>,
) -> SdkValue {
    let Some(live) = live else {
        return fields(record, SdkValue::Null, SdkValue::Null);
    };
    let mine: Vec<&layerfs_sandbox::record::exec::ExecRecord> = (live.iter())
        .filter(|command| Some(command.workspace.as_str()) == record.id())
        .collect();
    let running = SdkValue::List(
        (mine.iter())
            .map(|command| SdkValue::text(&command.id))
            .collect(),
    );
    let commands = SdkValue::List(
        (mine.iter())
            .map(|command| {
                SdkValue::map([
                    ("exec", SdkValue::text(&command.id)),
                    (
                        "started_at",
                        SdkValue::text(layerfs_home::reply::time::iso(command.started)),
                    ),
                    ("program", SdkValue::opt_text(command.program.clone())),
                    ("tag", SdkValue::opt_text(command.tag.clone())),
                    ("caller", SdkValue::opt_text(command.caller.clone())),
                ])
            })
            .collect(),
    );
    fields(record, running, commands)
}

fn fields(record: &WorkspaceRecord, running: SdkValue, commands: SdkValue) -> SdkValue {
    SdkValue::map([
        ("name", SdkValue::opt_text(record.name())),
        ("id", SdkValue::opt_text(record.id())),
        ("project", SdkValue::opt_text(record.qualified())),
        ("branch", SdkValue::opt_text(record.branch())),
        ("path", SdkValue::opt_text(record.path())),
        (
            "created",
            record.created().map_or(SdkValue::Null, SdkValue::Int),
        ),
        ("caller", SdkValue::opt_text(record.caller())),
        ("running", running),
        ("commands", commands),
    ])
}

/// Answers an ordered group of Sandboxes from this worker's records. A paged
/// request carries the exclusive cursor and row budget; an earlier caller
/// that sends only Sandbox names receives the original grouped record reply.
pub fn in_worker(root: &Path, args: &SdkValue) -> Outcome {
    let names = match args.get("sandboxes") {
        Some(SdkValue::List(names)) => names.clone(),
        _ => {
            return Err(refused(
                "InvalidInput",
                "workspace.list names its Sandboxes",
            ))
        }
    };
    // A worker paired with an earlier caller keeps its original reply shape.
    if let Some(limit) = args.get_int("limit") {
        if !(1..=MAX_LIMIT).contains(&limit) {
            return Err(refused(
                "InvalidInput",
                "workspace.list: invalid worker page limit",
            ));
        }
        let mut page = Page::new(limit as usize);
        let after = match (args.get_text("after_sandbox"), args.get_text("after_name")) {
            (Some(s), Some(n)) => Some((s.to_owned(), n.to_owned())),
            (None, None) => None,
            _ => {
                return Err(refused(
                    "InvalidInput",
                    "workspace.list: incomplete worker cursor",
                ))
            }
        };
        let select = Select {
            project: args.get_text("project"),
            by: args.get_text("by"),
        };
        // The caller groups its globally sorted Sandbox inventory by machine.
        for name in names {
            let SdkValue::Text(name) = name else { continue };
            let checked = layerfs_home::names::SandboxName::parse(&name)?;
            page.sandbox(
                &name,
                &paths::sandbox_dir(root, &checked),
                after.as_ref(),
                &select,
            )?;
            if page.more {
                break;
            }
        }
        return Ok(SdkValue::map([
            (
                "items",
                SdkValue::List(page.rows.into_iter().map(|row| row.item).collect()),
            ),
            ("more", SdkValue::Bool(page.more)),
        ]));
    }
    let mut answered = Vec::new();
    for name in names {
        let SdkValue::Text(name) = name else { continue };
        let name = layerfs_home::names::SandboxName::parse(&name)?;
        let dir = paths::sandbox_dir(root, &name);
        answered.push(SdkValue::map([
            ("sandbox", SdkValue::text(name.as_str())),
            ("workspaces", SdkValue::List(records_in(&dir)?)),
        ]));
    }
    Ok(SdkValue::map([("sandboxes", SdkValue::List(answered))]))
}

/// Per-call cache of machine state and read route resolution, keyed by
/// unique machine name so each machine is read once across classification,
/// `may_hold`, and remote worker dispatch.
struct MachineCache<S, E> {
    states: BTreeMap<String, State>,
    executors: BTreeMap<String, Result<Executor>>,
    read_state: S,
    read_executor: E,
}

impl<S, E> MachineCache<S, E>
where
    S: FnMut(&Path, &str) -> Result<State>,
    E: FnMut(&Path, &str) -> Result<Executor>,
{
    fn new(read_state: S, read_executor: E) -> Self {
        Self {
            states: BTreeMap::new(),
            executors: BTreeMap::new(),
            read_state,
            read_executor,
        }
    }

    fn state(&mut self, home: &Path, machine: &str) -> Result<&State> {
        if !self.states.contains_key(machine) {
            let state = (self.read_state)(home, machine)?;
            self.states.insert(machine.to_owned(), state);
        }
        Ok(&self.states[machine])
    }

    fn is_local(&mut self, home: &Path, machine: &str) -> bool {
        if !self.executors.contains_key(machine) {
            let route = (self.read_executor)(home, machine);
            self.executors.insert(machine.to_owned(), route);
        }
        matches!(self.executors.get(machine), Some(Ok(Executor::Local)))
    }

    fn take_executor(&mut self, home: &Path, machine: &str) -> Result<Executor> {
        match self.executors.remove(machine) {
            Some(route) => route,
            None => (self.read_executor)(home, machine),
        }
    }
}

type RemoteCall = (Result<Executor>, SdkValue);
type RemoteAnswer = std::result::Result<SdkValue, executor::ReadFailure>;

/// Executes one remote machine's `workspace.list` RPC from its resolved route.
fn run_remote(route: Result<Executor>, args: SdkValue) -> RemoteAnswer {
    match route {
        Ok(Executor::Worker(mut worker)) => worker.read_observed(OP, args, executor::READ),
        Ok(Executor::Local) => Err(executor::ReadFailure::route(refused(
            "Failed",
            "the machine runs here",
        ))),
        Err(refusal) => Err(executor::ReadFailure::route(refusal)),
    }
}

/// Runs each remote machine's `workspace.list` RPC on up to [`AT_ONCE`]
/// threads (the calling thread among them), returning outcomes in the input
/// slice's deterministic order.
fn fetch_remote(calls: Vec<RemoteCall>) -> Vec<RemoteAnswer> {
    let count = calls.len();
    if count == 0 {
        return Vec::new();
    }
    let slots: Vec<Mutex<Option<RemoteCall>>> = calls
        .into_iter()
        .map(|call| Mutex::new(Some(call)))
        .collect();
    let next = AtomicUsize::new(0);
    // A worker thread acts for this thread's home: `route::request` sends
    // this thread's home id (`disk::guest`), which a new thread does not
    // have of its own.
    let home_id = layerfs_home::disk::guest::current_id();
    let take = || {
        let _home = layerfs_home::disk::guest::sent(home_id.as_deref());
        let mut done = Vec::new();
        loop {
            let at = next.fetch_add(1, Ordering::Relaxed);
            let Some(slot) = slots.get(at) else {
                break;
            };
            let call = slot.lock().unwrap_or_else(|e| e.into_inner()).take();
            let Some((route, args)) = call else {
                continue;
            };
            done.push((at, run_remote(route, args)));
        }
        done
    };
    let done = std::thread::scope(|scope| {
        // A thread the OS refuses narrows the overlap and loses no machine.
        let helpers: Vec<_> = (1..count.min(AT_ONCE))
            .filter_map(|_| {
                std::thread::Builder::new()
                    .name("layerfs-workspace-list".into())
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
    let mut answers: Vec<Option<RemoteAnswer>> = (0..count).map(|_| None).collect();
    for (at, answer) in done {
        answers[at] = Some(answer);
    }
    answers
        .into_iter()
        .map(|answer| answer.expect("every remote machine slot is answered"))
        .collect()
}

/// Whether Sandbox `record`, which is not ready, may hold a Workspace
/// `select` takes: false only when its Workspace records are kept in the
/// home (a Sandbox on this host or reached directly), were read, and none
/// matches. A worker keeps the others' records, and a Sandbox that is not
/// ready is not asked, so those may.
fn may_hold<S, E>(
    home: &Path,
    record: &SandboxRecord,
    select: &Select<'_>,
    cache: &mut MachineCache<S, E>,
) -> bool
where
    S: FnMut(&Path, &str) -> Result<State>,
    E: FnMut(&Path, &str) -> Result<Executor>,
{
    let local =
        layerfs_sandbox::route::direct::forwarded(record) || cache.is_local(home, record.machine());
    if !local {
        return true;
    }
    match discovery::workspaces(&record.dir(home)) {
        Ok(found) => found.iter().any(|(_, kept)| select.record(kept)),
        Err(_) => true,
    }
}

/// One `not_listed` entry: `{ sandbox, blocked_by, reason, message }`.
fn not_listed(
    sandbox: &str,
    by: Option<SdkValue>,
    reason: Option<&str>,
    message: String,
) -> SdkValue {
    SdkValue::map([
        ("sandbox", SdkValue::text(sandbox)),
        ("blocked_by", by.unwrap_or_default()),
        ("reason", SdkValue::opt_text(reason)),
        ("message", SdkValue::Text(message)),
    ])
}

/// The cursor after row `(sandbox, name)` of a call with these filters.
fn cursor(filters: &Filters<'_>, last: &Row) -> String {
    let mut fields = vec![
        ("for".to_owned(), SdkValue::text(CURSOR_FOR)),
        (
            "after".to_owned(),
            SdkValue::List(vec![
                SdkValue::text(&last.sandbox),
                SdkValue::text(&last.name),
            ]),
        ),
    ];
    fields.extend(
        filters
            .sandbox
            .map(|sandbox| ("sandbox".to_owned(), SdkValue::text(sandbox))),
    );
    fields.extend(
        filters
            .project
            .map(|project| ("project".to_owned(), SdkValue::text(project))),
    );
    fields.extend(filters.by.map(|by| ("by".to_owned(), SdkValue::text(by))));
    json::base64(json::print(&SdkValue::Map(fields)).as_bytes())
        .trim_end_matches('=')
        .to_owned()
}

/// The filters a cursor carries and the call was given: `--sandbox`,
/// `--project` and `--by`. A filter left off continues as the cursor
/// carries it; one given again must be the same.
#[derive(Clone, Copy, Debug, Default)]
struct Filters<'a> {
    sandbox: Option<&'a str>,
    project: Option<&'a str>,
    by: Option<&'a str>,
}

/// A cursor's place, `(sandbox, workspace-name)`, and the filters it carries,
/// `(sandbox, project, by)`.
type CursorPlace = (String, String);
type CarriedFilters = (Option<String>, Option<String>, Option<String>);

/// The place `text` names and the filters it carries; refused
/// `InvalidInput` when it is no cursor of this call or a filter given
/// differs from the one it carries.
fn resume(text: &str, given: &Filters<'_>) -> Result<(CursorPlace, CarriedFilters)> {
    let wrong = || {
        refused(
            "InvalidInput",
            "workspace.list: `cursor` is not the `next_cursor` of a workspace.list page",
        )
    };
    let padded = format!("{text}{}", "=".repeat((4 - text.len() % 4) % 4));
    let made = json::unbase64(&padded)
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .and_then(|text| json::parse(&text).ok())
        .filter(|value| value.get_text("for") == Some(CURSOR_FOR))
        .ok_or_else(wrong)?;
    let carried = |name: &str| made.get_text(name).map(str::to_owned);
    let (sandbox, project, by) = (carried("sandbox"), carried("project"), carried("by"));
    for (name, carried) in [("sandbox", &sandbox), ("project", &project), ("by", &by)] {
        let given = match name {
            "sandbox" => given.sandbox,
            "project" => given.project,
            _ => given.by,
        };
        if given.is_some() && given != carried.as_deref() {
            return Err(refused(
                "InvalidInput",
                format!("workspace.list: the cursor was made with another --{name}"),
            ));
        }
    }
    let place = match made.get("after") {
        Some(SdkValue::List(pair)) => match pair.as_slice() {
            [SdkValue::Text(sandbox), SdkValue::Text(name)] => (sandbox.clone(), name.clone()),
            _ => return Err(wrong()),
        },
        _ => return Err(wrong()),
    };
    Ok((place, (sandbox, project, by)))
}

/// `workspace.list`: `{ items, next_cursor, not_listed }`.
pub fn list(home: &Path, request: &ListRequest) -> Outcome {
    list_with(
        home,
        request,
        layerfs_sandbox::status::state::machine_state,
        executor::on_machine_read,
    )
}

fn list_with<S, E>(home: &Path, request: &ListRequest, read_state: S, read_executor: E) -> Outcome
where
    S: FnMut(&Path, &str) -> Result<State>,
    E: FnMut(&Path, &str) -> Result<Executor>,
{
    let limit = request.limit.unwrap_or(DEFAULT_LIMIT);
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(refused(
            "InvalidInput",
            format!("workspace.list: `limit` is 1 to {MAX_LIMIT}"),
        ));
    }
    let by = match request.by.as_deref() {
        Some(by) => Some(layerfs_home::log::calls::checked_by(by)?),
        None => None,
    };
    let given = Filters {
        sandbox: request.sandbox.as_deref(),
        project: request.project.as_deref(),
        by: by.as_deref(),
    };
    let (after, carried) = match request.cursor.as_deref() {
        Some(text) => {
            let (place, carried) = resume(text, &given)?;
            (Some(place), carried)
        }
        None => (
            None,
            (request.sandbox.clone(), request.project.clone(), by.clone()),
        ),
    };
    let filters = Filters {
        sandbox: carried.0.as_deref(),
        project: carried.1.as_deref(),
        by: carried.2.as_deref(),
    };
    let select = Select {
        project: filters.project,
        by: filters.by,
    };
    let filter = filters.sandbox.map(str::to_owned);
    let mut records = match &filter {
        Some(name) => vec![layerfs_sandbox::family::sandbox_of(home, name)?],
        None => sandboxes(home)?,
    };
    records.sort_by(|a, b| a.name().cmp(b.name()));
    records.retain(|record| {
        after
            .as_ref()
            .is_none_or(|(sandbox, _)| record.name() >= sandbox.as_str())
    });
    let mut page = Page::new(limit as usize);
    let mut skipped: Vec<(String, SdkValue)> = Vec::new();
    let mut cache = MachineCache::new(read_state, read_executor);
    // the Sandboxes each ready machine's worker is asked for
    let mut asked: BTreeMap<String, Vec<&SandboxRecord>> = BTreeMap::new();
    for record in &records {
        let (name, machine) = (record.name(), record.machine());
        let blocked = cache
            .state(home, machine)?
            .blocks("machine", machine)
            .or_else(|| record.status(&State::Ready).blocks("sandbox", name));
        if let Some(State::Blocked(by)) = blocked {
            // a list filtered by project or caller names a Sandbox it
            // cannot read only when it may hold a Workspace the filter
            // selects: another caller's lost Sandbox is not this list's
            if select.filters() && !may_hold(home, record, &select, &mut cache) {
                continue;
            }
            let message = format!("{} {} is {}", by.thing, by.handle, by.reason);
            skipped.push((
                name.to_owned(),
                not_listed(name, Some(by.to_sdk()), None, message),
            ));
            continue;
        }
        let local =
            layerfs_sandbox::route::direct::forwarded(record) || cache.is_local(home, machine);
        if local {
            page.sandbox(name, &record.dir(home), after.as_ref(), &select)?;
        } else {
            asked.entry(machine.to_owned()).or_default().push(record);
        }
    }
    let mut held_groups: Vec<Vec<&SandboxRecord>> = Vec::with_capacity(asked.len());
    let mut remote_calls: Vec<(Result<Executor>, SdkValue)> = Vec::with_capacity(asked.len());
    for (machine, held) in asked {
        let names = held
            .iter()
            .map(|record| SdkValue::text(record.name()))
            .collect();
        let mut fields = vec![
            ("sandboxes".to_owned(), SdkValue::List(names)),
            ("limit".to_owned(), SdkValue::Int(limit)),
        ];
        if let Some((sandbox, name)) = &after {
            fields.push(("after_sandbox".to_owned(), SdkValue::text(sandbox)));
            fields.push(("after_name".to_owned(), SdkValue::text(name)));
        }
        fields.extend(
            filters
                .project
                .map(|project| ("project".to_owned(), SdkValue::text(project))),
        );
        fields.extend(filters.by.map(|by| ("by".to_owned(), SdkValue::text(by))));
        let args = SdkValue::Map(fields);
        let route = cache.take_executor(home, &machine);
        held_groups.push(held);
        remote_calls.push((route, args));
    }
    let answers = fetch_remote(remote_calls);
    for (held, answer) in held_groups.into_iter().zip(answers) {
        let answer = match answer {
            Ok(answer) => answer,
            Err(failure) => {
                let reason = failure.reason();
                for record in held {
                    let entry = not_listed(
                        record.name(),
                        None,
                        Some(reason),
                        failure.refusal.message.clone(),
                    );
                    skipped.push((record.name().to_owned(), entry));
                }
                continue;
            }
        };
        let owns = |name: &str| held.binary_search_by(|r| r.name().cmp(name)).is_ok();
        let mut rows = Vec::new();
        if let Some(SdkValue::List(items)) = answer.get("items") {
            for item in items {
                let sandbox = item.get_text("sandbox").unwrap_or("");
                if !owns(sandbox) {
                    continue;
                }
                let name = item
                    .get_text("workspace")
                    .and_then(|w| w.strip_prefix(sandbox))
                    .and_then(|suffix| suffix.strip_prefix(':'))
                    .ok_or_else(|| {
                        refused("Failed", "workspace.list: missing worker row handle")
                    })?;
                rows.push(Row {
                    sandbox: sandbox.to_owned(),
                    name: name.to_owned(),
                    item: item.clone(),
                });
            }
        } else if let Some(SdkValue::List(listed)) = answer.get("sandboxes") {
            // A worker from before record pagination answers with its full inventory.
            for group in listed {
                let sandbox = group.get_text("sandbox").unwrap_or("");
                if !owns(sandbox) {
                    continue;
                }
                if let Some(SdkValue::List(values)) = group.get("workspaces") {
                    rows.extend(values.iter().map(|value| row(sandbox, value)));
                }
            }
        }
        rows.retain(|r| {
            after
                .as_ref()
                .is_none_or(|(s, n)| (&r.sandbox, &r.name) > (s, n))
        });
        rows.retain(|r| select.value(&r.item));
        page.merge(rows, answer.get("more") == Some(&SdkValue::Bool(true)));
    }
    let Page {
        rows: page, more, ..
    } = page;
    let next = match (more, page.last()) {
        (true, Some(last)) => SdkValue::Text(cursor(&filters, last)),
        _ => SdkValue::Null,
    };
    // the Sandboxes this page reaches: all of them once it is the last
    let reached = |sandbox: &str| match (more, page.last()) {
        (true, Some(last)) => sandbox <= last.sandbox.as_str(),
        _ => true,
    };
    let skipped = (skipped.into_iter())
        .filter(|(sandbox, _)| reached(sandbox))
        .filter(|(sandbox, _)| {
            after
                .as_ref()
                .is_none_or(|(at, _)| sandbox.as_str() >= at.as_str())
        })
        .map(|(_, entry)| entry)
        .collect();
    Ok(SdkValue::map([
        (
            "items",
            SdkValue::List(page.into_iter().map(|row| row.item).collect()),
        ),
        ("next_cursor", next),
        ("not_listed", SdkValue::List(skipped)),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use layerfs_home::disk::{write_entity, write_record};
    use std::path::PathBuf;

    struct TempHome(PathBuf);

    impl TempHome {
        fn new(case: &str) -> Self {
            let dir = std::env::temp_dir()
                .join(format!("layerfs-list-unit-{case}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir(&dir).unwrap();
            layerfs_home::disk::open(&dir).unwrap();
            Self(dir)
        }

        fn sandbox(&self, name: &str, machine: &str, reason: Option<&str>) {
            let mut fields = vec![
                ("name".to_owned(), SdkValue::text(name)),
                ("machine".to_owned(), SdkValue::text(machine)),
                ("id".to_owned(), SdkValue::text("runtime")),
            ];
            if let Some(reason) = reason {
                fields.push(("reason".to_owned(), SdkValue::text(reason)));
            }
            write_entity(
                &paths::sandbox_record(&self.0, name),
                &SdkValue::Map(fields),
            )
            .unwrap();
        }

        fn workspace(&self, sandbox: &str, id: usize, name: &str) {
            let file = paths::workspace_dir(&self.0, sandbox).join(format!("{id:064x}.json"));
            WorkspaceRecord::mounted(
                format!("{id:064x}"),
                Some(name),
                ("project", "store"),
                ("dev", "/w"),
                id as i64,
            )
            .write(&file)
            .unwrap();
        }
    }

    impl Drop for TempHome {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn machine_state_and_on_machine_read_are_cached_per_unique_machine() {
        let fx = TempHome::new("cache-counts");
        let host = layerfs_home::names::HOST_MACHINE;
        // Multiple local Sandboxes (both ready and blocked) sharing `native`.
        fx.sandbox("a-local-1", host, None);
        fx.sandbox("a-local-2", host, None);
        fx.sandbox("a-local-lost", host, Some("lost"));
        fx.workspace("a-local-1", 1, "w1");
        fx.workspace("a-local-2", 2, "w2");

        // Multiple remote Sandboxes sharing `box-refused`, whose route lookup fails.
        write_record(
            &paths::machine_record(&fx.0, "box-refused"),
            &SdkValue::map([
                ("name", SdkValue::text("box-refused")),
                ("platform", SdkValue::text("lima")),
                ("vm_name", SdkValue::text("layerfs-00000000-box-refused")),
                ("state", SdkValue::text("running")),
            ]),
        )
        .unwrap();
        fx.sandbox("b-remote-1", "box-refused", None);
        fx.sandbox("b-remote-2", "box-refused", None);
        fx.sandbox("b-remote-lost", "box-refused", Some("lost"));

        // Multiple Sandboxes on a stopped machine (blocked by machine state;
        // `may_hold` checks `on_machine_read` once under `--project`).
        write_entity(
            &paths::machine_record(&fx.0, "box-stopped"),
            &SdkValue::map([
                ("name", SdkValue::text("box-stopped")),
                ("platform", SdkValue::text("lima")),
                ("vm_name", SdkValue::text("layerfs-00000000-box-stopped")),
                ("state", SdkValue::text("stopped")),
            ]),
        )
        .unwrap();
        fx.sandbox("c-stopped-1", "box-stopped", None);
        fx.sandbox("c-stopped-2", "box-stopped", None);

        let mut state_calls: BTreeMap<String, usize> = BTreeMap::new();
        let mut exec_calls: BTreeMap<String, usize> = BTreeMap::new();

        let answer = list_with(
            &fx.0,
            &ListRequest {
                project: Some("store/project".to_owned()),
                ..Default::default()
            },
            |home, machine| {
                *state_calls.entry(machine.to_owned()).or_default() += 1;
                layerfs_sandbox::status::state::machine_state(home, machine)
            },
            |home, machine| {
                *exec_calls.entry(machine.to_owned()).or_default() += 1;
                if machine == "box-refused" {
                    return Err(refused("Failed", "synthetic route refusal"));
                }
                executor::on_machine_read(home, machine)
            },
        )
        .unwrap();

        // Each unique machine's state and route are queried exactly once.
        assert_eq!(state_calls.get(host), Some(&1));
        assert_eq!(state_calls.get("box-refused"), Some(&1));
        assert_eq!(state_calls.get("box-stopped"), Some(&1));
        assert_eq!(exec_calls.get(host), Some(&1));
        assert_eq!(exec_calls.get("box-refused"), Some(&1));
        assert_eq!(exec_calls.get("box-stopped"), Some(&1));

        // Local workspaces are listed.
        let Some(SdkValue::List(items)) = answer.get("items") else {
            panic!("missing items: {answer:?}");
        };
        let workspaces: Vec<_> = items
            .iter()
            .map(|item| item.get_text("workspace").unwrap())
            .collect();
        assert_eq!(workspaces, ["a-local-1:w1", "a-local-2:w2"]);

        // Route refusal did not abort `list`: `box-refused`'s ready Sandboxes
        // appear in `not_listed` via `ReadFailure::route` alongside blocked ones.
        let Some(SdkValue::List(not_listed)) = answer.get("not_listed") else {
            panic!("missing not_listed: {answer:?}");
        };
        let skipped: Vec<_> = not_listed
            .iter()
            .map(|e| {
                (
                    e.get_text("sandbox").unwrap(),
                    e.get_text("reason"),
                    e.get_text("message").unwrap(),
                )
            })
            .collect();
        assert_eq!(
            skipped,
            vec![
                ("b-remote-lost", None, "sandbox b-remote-lost is lost"),
                ("c-stopped-1", None, "machine box-stopped is stopped"),
                ("c-stopped-2", None, "machine box-stopped is stopped"),
                ("b-remote-1", Some("refused"), "synthetic route refusal"),
                ("b-remote-2", Some("refused"), "synthetic route refusal"),
            ]
        );
    }
}
