//! `file.write`: write a file; one Commit.
use super::{guard, text};
use crate::dispatch::guard::scope::Rule;
use crate::dispatch::table::Kind::{Bool, Content, Name, Project, Text};
use crate::dispatch::table::{a, call, opt, Call, MESSAGE};
use crate::dispatch::{Context, Form, Policy};
use layerfs_home::reply::outcome::Outcome;
use layerfs_protocol::sdk::SdkValue;
use layerfs_store::data::file::{write, FileWrite};
use layerfs_store::data::Content as Body;

/// The answer of every write but `file.edit`: `unchanged` when no Commit
/// was made (`commit` is the head), `merged` when the Branch had moved and
/// the change was merged, and the paths `.lww` rules overwrote.
pub(super) const COMMITTED: Form = Form::of(
    &["commit"],
    &["unchanged", "merged", "overwritten", "overwritten_count"],
    &[
        "commit",
        "unchanged",
        "merged",
        "overwritten",
        "overwritten_count",
        "outcome",
        "branch",
        "parent",
        "root",
        "message",
        "created_at",
    ],
);

/// A write's head guard.
pub(super) const EXPECTED: crate::dispatch::table::Arg = opt(
    "expected",
    Name,
    "refuse `Conflict` unless the Branch's head is this Commit",
)
.commit_id();

/// A write's guard of the paths it changes: each as it was at this Commit.
pub(super) const UNCHANGED_SINCE: crate::dispatch::table::Arg =
    opt("unchanged_since", Name, "refuse `Conflict` if a path this call changes differs at the head from this Commit, an id or a prefix of 8 or more characters in the Branch's history; a path absent at both is unchanged").commit_id();

/// Its table entry.
pub(crate) const CALL: Call = call(
    "file",
    "write",
    &[
        a("project", Project, "the project, as <store>/<project>"),
        a("branch", Name, "the Branch name"),
        a("path", Text, "the absolute path within the Branch").redact_path(),
        a("content", Content, "the file content, as text or bytes"),
    ],
    &[
        opt("mode", Text, "permission bits in octal, such as 0644, spelled as `file stat` answers them; a new file is 0644 and an existing one keeps its mode"),
        opt("create", Bool, "refuse `Conflict` if the path exists at the head: write only a new file"),
        EXPECTED,
        UNCHANGED_SINCE,
        MESSAGE,
    ],
    "write a file; one Commit",
    run,
)
.scoped(Rule::File(&["path"]))
.policy(Policy::Project("project"))
.saves()
.form(&COMMITTED)
.agent();

/// Runs `file.write`.
fn run(context: &mut Context<'_>, args: &SdkValue) -> Outcome {
    let request = FileWrite {
        project: text(args, "project").unwrap_or_default(),
        branch: text(args, "branch").unwrap_or_default(),
        path: text(args, "path").unwrap_or_default(),
        content: match args.get("content") {
            Some(SdkValue::Bytes(bytes)) => Body::Bytes(bytes.clone()),
            _ => Body::Text(text(args, "content").unwrap_or_default()),
        },
        mode: text(args, "mode"),
        create: args.get_bool("create"),
        guard: guard(args),
    };
    let (home, events) = context.parts();
    write(home, events, &request)
}
