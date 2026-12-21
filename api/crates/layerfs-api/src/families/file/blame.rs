//! `file.blame`: the Commit that last changed each line of a text file.
use super::text;
use crate::dispatch::guard::scope::Rule;
use crate::dispatch::table::Kind::{Int, Name, Project, Text};
use crate::dispatch::table::{a, call, opt, Call};
use crate::dispatch::{Context, Form, Paging, Part};
use layerfs_home::reply::outcome::Outcome;
use layerfs_protocol::sdk::SdkValue;
use layerfs_store::data::file::{blame, FileBlame};

/// A run of lines with one owner; one without `commit` has none found.
const RANGE: Form = Form::of(&["start", "end"], &["commit"], &["start", "end", "commit"]);
/// Each owner once.
const OWNER: Form = Form::of(
    &["commit"],
    &["message"],
    &["commit", "message", "created_at"],
);
/// `partial` when the history budget ran out or a line was cut.
const FORM: Form = Form::of(
    &["ranges", "commits"],
    &["next_line", "partial"],
    &[
        "ranges",
        "commits",
        "next_line",
        "partial",
        "commit",
        "root",
        "path",
    ],
)
.parts(&[
    ("ranges", Part::Rows(&RANGE)),
    ("commits", Part::Rows(&OWNER)),
]);

/// Its table entry.
pub(crate) const CALL: Call = call(
    "file",
    "blame",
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
        opt("line", Int, "the first line, 1-based"),
        opt("limit", Int, "the most lines, 1 to 2000"),
    ],
    "the Commit that last changed each line of a text file",
    run,
)
.reads()
.scoped(Rule::File(&["path"]))
.form(&FORM)
.paged(Paging::Line);

/// Runs `file.blame`.
fn run(context: &mut Context<'_>, args: &SdkValue) -> Outcome {
    let request = FileBlame {
        project: text(args, "project").unwrap_or_default(),
        branch: text(args, "branch").unwrap_or_default(),
        at: text(args, "at"),
        path: text(args, "path").unwrap_or_default(),
        line: args.get_int("line"),
        limit: args.get_int("limit"),
    };
    let (home, events) = context.parts();
    blame(home, events, &request)
}
