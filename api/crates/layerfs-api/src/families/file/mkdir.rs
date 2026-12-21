//! `file.mkdir`: make a folder and its missing parents; one Commit.
use super::write::{COMMITTED, EXPECTED};
use super::{guard, text};
use crate::dispatch::guard::scope::Rule;
use crate::dispatch::table::Kind::{Name, Project, Text};
use crate::dispatch::table::{a, call, opt, Call, MESSAGE};
use crate::dispatch::{Context, Policy};
use layerfs_home::reply::outcome::Outcome;
use layerfs_protocol::sdk::SdkValue;
use layerfs_store::data::file::{mkdir, FileMkdir};

/// Its table entry.
pub(crate) const CALL: Call = call(
    "file",
    "mkdir",
    &[
        a("project", Project, "the project, as <store>/<project>"),
        a("branch", Name, "the Branch name"),
        a("path", Text, "the absolute path within the Branch").redact_path(),
    ],
    &[opt("mode", Text, "permission bits of the folder when it is made, in octal, such as 0755; missing parents get 0755"), EXPECTED, MESSAGE],
    "make a folder and its missing parents; one Commit",
    run,
)
.scoped(Rule::File(&["path"]))
.policy(Policy::Project("project"))
.saves()
.form(&COMMITTED);

/// Runs `file.mkdir`.
fn run(context: &mut Context<'_>, args: &SdkValue) -> Outcome {
    let request = FileMkdir {
        project: text(args, "project").unwrap_or_default(),
        branch: text(args, "branch").unwrap_or_default(),
        path: text(args, "path").unwrap_or_default(),
        mode: text(args, "mode"),
        guard: guard(args),
    };
    let (home, events) = context.parts();
    mkdir(home, events, &request)
}
