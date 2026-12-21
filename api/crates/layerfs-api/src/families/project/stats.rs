//! `project.stats`: entry counts and size of the tree at a Branch's head or
//! a Commit.
use crate::dispatch::table::Kind::{Name, Project, Text};
use crate::dispatch::table::{a, call, opt, Call};
use crate::dispatch::{Context, Form};
use layerfs_home::reply::outcome::Outcome;
use layerfs_protocol::sdk::SdkValue;
use layerfs_store::data::project::status::stats::{stats, ProjectStats};

/// The counts and size; `partial` when the count stopped at its work
/// bound; the counted `commit` and its `root` in the long form.
const FORM: Form = Form::of(
    &["file_count", "dir_count", "symlink_count", "size"],
    &["partial"],
    &[
        "file_count",
        "dir_count",
        "symlink_count",
        "size",
        "partial",
        "commit",
        "root",
    ],
);

/// Its table entry.
pub(crate) const CALL: Call = call(
    "project",
    "stats",
    &[a("project", Project, "the project, as <store>/<project>")],
    &[
        opt("branch", Name, "the Branch counted"),
        opt("at", Name, "read as of this Commit: a full id, or a prefix of 8 or more characters").commit_id(),
        opt("path", Text, "count only what is below this folder, or this one file or symlink: an absolute path in the project; size is then the summed length of its files").redact_path(),
    ],
    "entry counts and size of the tree at a Branch's head or a Commit",
    run,
)
.reads()
.form(&FORM);

/// Runs `project.stats`.
fn run(context: &mut Context<'_>, args: &SdkValue) -> Outcome {
    let request = ProjectStats {
        project: args.get_text("project").unwrap_or("").to_owned(),
        branch: args.get_text("branch").unwrap_or("main").to_owned(),
        at: args.get_text("at").map(str::to_owned),
        path: args.get_text("path").map(str::to_owned),
    };
    let (home, events) = context.parts();
    stats(home, events, &request)
}
