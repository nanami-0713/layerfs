//! `workspace.list`: every mounted Workspace, or one Sandbox's, from
//! Workspace records (call surface 2.0); it asks no daemon.
use crate::dispatch::table::Kind::{Int, Name, Project, Text};
use crate::dispatch::table::{call, opt, Call};
use crate::dispatch::{Context, Form, Paging, Part};
use layerfs_home::reply::outcome::Outcome;
use layerfs_protocol::sdk::SdkValue;
use layerfs_workspace::list::{list, ListRequest};

/// One Workspace: its handle and Branch.
const ITEM: Form = Form::of(
    &["workspace", "branch"],
    &["caller", "running"],
    &[
        "workspace",
        "branch",
        "sandbox",
        "project",
        "path",
        "mounted_at",
        "caller",
        "running",
        "commands",
        "id",
    ],
);
/// A Sandbox the list could not include.
const NOT_LISTED: Form = Form::of(
    &["sandbox", "message"],
    &["blocked_by", "reason"],
    &["sandbox", "blocked_by", "reason", "message"],
);
const FORM: Form = Form::of(
    &["items"],
    &["next_cursor", "not_listed"],
    &["items", "next_cursor", "not_listed"],
)
.parts(&[
    ("items", Part::Rows(&ITEM)),
    ("not_listed", Part::Rows(&NOT_LISTED)),
]);

/// Its table entry.
pub(crate) const CALL: Call = call(
    "workspace",
    "list",
    &[],
    &[
        opt("sandbox", Name, "list only this Sandbox's Workspaces"),
        opt("project", Project, "list only this project's Workspaces"),
        opt("by", Text, "list only Workspaces mounted by these callers: a whole caller, a prefix ending in `_` that also matches the bare name, or a comma list"),
        opt("limit", Int, "the most rows in one page, 1 to 1000"),
        opt("cursor", Text, "the `next_cursor` of the page before; it carries the filters").redact(),
    ],
    "every mounted Workspace, or one Sandbox's",
    run,
)
.reads()
.form(&FORM)
.paged(Paging::Cursor)
.agent();

/// Runs `workspace.list`.
fn run(context: &mut Context<'_>, args: &SdkValue) -> Outcome {
    let request = ListRequest {
        sandbox: args.get_text("sandbox").map(str::to_owned),
        project: args.get_text("project").map(str::to_owned),
        by: args.get_text("by").map(str::to_owned),
        limit: args.get_int("limit"),
        cursor: args.get_text("cursor").map(str::to_owned),
    };
    list(&context.home, &request)
}
