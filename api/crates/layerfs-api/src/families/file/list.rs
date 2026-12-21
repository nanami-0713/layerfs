//! `file.list`: a folder's entries.
use super::text;
use crate::dispatch::guard::scope::Rule;
use crate::dispatch::table::Kind::{Int, Name, Project, Text};
use crate::dispatch::table::{a, call, opt, Call};
use crate::dispatch::{Context, Form, Paging, Part};
use layerfs_home::reply::outcome::Outcome;
use layerfs_protocol::sdk::SdkValue;
use layerfs_store::data::file::{list, FileList};

/// One entry: no size or mode (the listing reads neither).
const ROW: Form = Form::of(&["path", "type"], &[], &["path", "type", "inode"]);
/// `skipped_hidden` counts the entries `project hide-path` hides.
const FORM: Form = Form::of(
    &["items"],
    &["next_cursor"],
    &[
        "items",
        "next_cursor",
        "commit",
        "root",
        "path",
        "skipped_hidden",
    ],
)
.parts(&[("items", Part::Rows(&ROW))]);

/// Its table entry.
pub(crate) const CALL: Call = call(
    "file",
    "list",
    &[
        a("project", Project, "the project, as <store>/<project>"),
        a("branch", Name, "the Branch name"),
        a("path", Text, "the absolute path within the Branch").redact_path(),
    ],
    &[
        opt(
            "at",
            Name,
            "read as of this Commit: a full id, or a prefix of 8 or more characters",
        )
        .commit_id(),
        opt("limit", Int, "the most rows in one page, 1 to 1000"),
        opt(
            "cursor",
            Text,
            "the `next_cursor` of the page before; it carries the pinned Commit and the filters",
        )
        .redact(),
    ],
    "a folder's entries",
    run,
)
.reads()
.scoped(Rule::File(&["path"]))
.form(&FORM)
.paged(Paging::Cursor)
.agent();

/// Runs `file.list`.
fn run(context: &mut Context<'_>, args: &SdkValue) -> Outcome {
    let request = FileList {
        project: text(args, "project").unwrap_or_default(),
        branch: text(args, "branch").unwrap_or_default(),
        at: text(args, "at"),
        path: text(args, "path").unwrap_or_default(),
        limit: args.get_int("limit"),
        cursor: text(args, "cursor"),
    };
    let (home, events) = context.parts();
    list(home, events, &request)
}
