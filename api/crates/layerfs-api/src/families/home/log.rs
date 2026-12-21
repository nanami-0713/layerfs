//! `home.log`: the calls made against this home, newest first.
use crate::dispatch::table::Kind::{Bool, Int, Name, Project, Text};
use crate::dispatch::table::{call, opt, Call};
use crate::dispatch::{Context, Form, Paging, Part};
use layerfs_home::log::calls::Filter;
use layerfs_home::reply::outcome::Outcome;
use layerfs_protocol::sdk::SdkValue;

/// One logged call.
const ROW: Form = Form::of(
    &["call", "outcome", "logged_at", "caller"],
    &["project", "error"],
    &[
        "call",
        "outcome",
        "logged_at",
        "caller",
        "project",
        "error",
        "duration_ms",
        "client",
        "argv",
        "commit",
        "tag",
        "workspace",
        "workspace_id",
        "sandbox",
        "exit_code",
        "fast_forward",
    ],
);
const FORM: Form = Form::of(
    &["items"],
    &["next_cursor"],
    &["items", "next_cursor", "skipped"],
)
.parts(&[("items", Part::Rows(&ROW))]);

/// Its table entry: a read a UI polls, so it writes no log line.
pub(crate) const CALL: Call = call(
    "home",
    "log",
    &[],
    &[
        opt("call", Text, "only this call: a family alone (`file`), or `family.call` (`file.write`)"),
        opt("project", Project, "only calls that named this project as a word of the call"),
        opt("client", Name, "only calls from this front end: cli, node, python or rust"),
        opt("tag", Text, "only calls made with this log tag: the whole tag, or a prefix that ends in `:`"),
        opt("store", Name, "only calls that named this Store: one of its projects (<store>/<name>), the Store argument of a store or backup call, or the value of --store; a removed project still counts"),
        opt("outcome", Text, "only calls with this outcome word or refusal code"),
        opt("by", Text, "only calls made by these callers: a whole caller, a prefix ending in `_` that also matches the bare name, or a comma list"),
        opt("workspace", Text, "only calls that named this Workspace, by handle or 64-hex id"),
        opt("not_by", Text, "leave out calls by these callers, each matched as `by` matches; a comma list, and repeatable; a line with no caller stays").repeat(),
        opt("not_tag", Text, "leave out calls made with this log tag: the whole tag, or a prefix that ends in `:`; repeatable; a line with no tag stays").repeat(),
        opt("untagged", Bool, "only calls made with no log tag; refused with `tag`"),
        opt("writes", Bool, "only calls of the write class (the row's `writes`), whatever their outcome; a call this build does not know is left out"),
        opt("since", Int, "only calls at or after this time, in milliseconds since 1970, as today"),
        opt("limit", Int, "the most lines in one page, 1 to 1000; a page ends early, with a next_cursor, only past 1 MiB of stored lines"),
        opt("cursor", Text, "the `next_cursor` of the page before; it carries the filters").redact(),
    ],
    "the calls made against this home, newest first",
    run,
)
.reads()
.quiet()
.form(&FORM)
.paged(Paging::Cursor);

/// The texts of a repeatable text option: one text, or a list of them.
fn texts(args: &SdkValue, name: &str) -> Vec<String> {
    match args.get(name) {
        Some(SdkValue::Text(text)) => vec![text.clone()],
        Some(SdkValue::List(items)) => (items.iter())
            .filter_map(|item| match item {
                SdkValue::Text(text) => Some(text.clone()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// Whether call `name` (`family.call`) is of the write class; a call this
/// build does not know is not.
fn writes(name: &str) -> bool {
    crate::find(name).is_some_and(|call| call.writes)
}

/// Runs `home.log`.
fn run(context: &mut Context<'_>, args: &SdkValue) -> Outcome {
    use layerfs_home::log::calls::checked_by;
    let text = |name: &str| args.get_text(name).map(str::to_owned);
    let not_by = texts(args, "not_by");
    let filter = Filter {
        call: text("call"),
        project: text("project"),
        client: text("client"),
        tag: text("tag"),
        store: text("store"),
        outcome: text("outcome"),
        by: match args.get_text("by") {
            Some(by) => Some(checked_by(by)?),
            None => None,
        },
        workspace: text("workspace"),
        not_by: match not_by.is_empty() {
            true => None,
            false => Some(checked_by(&not_by.join(","))?),
        },
        not_tag: texts(args, "not_tag"),
        untagged: args.get_bool("untagged"),
        writes: args.get_bool("writes"),
        since: args.get_int("since"),
    };
    layerfs_home::log::calls::page(
        &context.home,
        &filter,
        args.get_text("cursor"),
        args.get_int("limit"),
        writes,
    )
}
