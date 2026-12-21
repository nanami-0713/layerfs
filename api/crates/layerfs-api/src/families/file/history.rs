//! `file.history`: the Commits that changed one path, newest first (was
//! `file.revision`).
use super::text;
use crate::dispatch::guard::scope::Rule;
use crate::dispatch::table::Kind::{Int, Name, Project, Text};
use crate::dispatch::table::{a, call, opt, Call};
use crate::dispatch::{Context, Form, Paging, Part};
use layerfs_home::reply::outcome::Outcome;
use layerfs_protocol::sdk::SdkValue;
use layerfs_store::data::file::{history, FileHistory};

/// One Commit that changed the path; `type`, `size` and `mode` are the
/// path's after it. A publication on main has no `message` or `created_at`.
const ROW: Form = Form::of(
    &["commit", "change"],
    &["message"],
    &[
        "commit",
        "change",
        "message",
        "parent",
        "created_at",
        "type",
        "size",
        "mode",
        "content",
        "metadata",
        "identity",
    ],
);
const FORM: Form = Form::of(
    &["items"],
    &["next_cursor"],
    &["items", "next_cursor", "commit", "root", "path"],
)
.parts(&[("items", Part::Rows(&ROW))]);

/// Its table entry.
pub(crate) const CALL: Call = call(
    "file",
    "history",
    &[
        a("project", Project, "the project, as <store>/<project>"),
        a("branch", Name, "the Branch name"),
        a("path", Text, "the absolute path within the Branch").redact_path(),
    ],
    &[
        opt("at", Name, "start at this Commit instead of the Branch's head: a full id, or a prefix of 8 or more characters").commit_id(),
        opt("traversal", Text, "`provenance` follows the path into the Branches it came from; `branch` stays on this Branch's own Commits"),
        opt("limit", Int, "the most rows in one page, 1 to 1000"),
        opt("cursor", Text, "the `next_cursor` of the page before; it carries the pinned Commit and the filters").redact(),
    ],
    "the Commits that changed one path, newest first",
    run,
)
.reads()
.scoped(Rule::History)
.form(&FORM)
.paged(Paging::Cursor);

/// Runs `file.history`.
fn run(context: &mut Context<'_>, args: &SdkValue) -> Outcome {
    let request = FileHistory {
        project: text(args, "project").unwrap_or_default(),
        branch: text(args, "branch").unwrap_or_default(),
        path: text(args, "path").unwrap_or_default(),
        at: text(args, "at"),
        traversal: text(args, "traversal"),
        limit: args.get_int("limit"),
        cursor: text(args, "cursor"),
    };
    let (home, events) = context.parts();
    history(home, events, &request)
}
