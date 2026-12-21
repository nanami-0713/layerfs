//! `file.glob`: paths under a folder that match a glob.
use super::text;
use crate::dispatch::guard::scope::Rule;
use crate::dispatch::table::Kind::{Int, Json, Name, Project, Text};
use crate::dispatch::table::{a, call, opt, Call, JsonShape};
use crate::dispatch::{Context, Form, Paging, Part};
use layerfs_home::reply::outcome::{refused, Outcome};
use layerfs_protocol::sdk::SdkValue;
use layerfs_store::data::file::{glob, FileGlob};

/// One matching path, as `file.list` answers an entry.
const ROW: Form = Form::of(&["path", "type"], &[], &["path", "type", "inode"]);
/// Its rows are the matching paths.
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
    "glob",
    &[
        a("project", Project, "the project, as <store>/<project>"),
        a("branch", Name, "the Branch name"),
        a("pattern", Text, "the glob pattern to match").redact(),
        opt(
            "path",
            Text,
            "the folder path to search under (defaults to /)",
        )
        .redact_path(),
    ],
    &[
        opt(
            "patterns",
            Json,
            "more globs, given as extra positionals in the CLI; a path matches when any glob does",
        )
        .json_shape(JsonShape::StringList)
        .redact(),
        opt(
            "exclude",
            Text,
            "a glob of paths to leave out, such as node_modules",
        )
        .redact(),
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
    "paths under a folder that match a glob",
    run,
)
.reads()
.scoped(Rule::File(&["path"]))
.form(&FORM)
.paged(Paging::Cursor)
.agent();

/// Runs `file.glob`.
fn run(context: &mut Context<'_>, args: &SdkValue) -> Outcome {
    let invalid = || refused("InvalidInput", "patterns must be a list of globs");
    let patterns = match args.get("patterns") {
        None | Some(SdkValue::Null) => Vec::new(),
        Some(SdkValue::List(patterns)) => (patterns.iter())
            .map(|pattern| match pattern {
                SdkValue::Text(pattern) => Ok(pattern.clone()),
                _ => Err(invalid()),
            })
            .collect::<Result<Vec<_>, _>>()?,
        _ => return Err(invalid()),
    };
    let request = FileGlob {
        project: text(args, "project").unwrap_or_default(),
        branch: text(args, "branch").unwrap_or_default(),
        pattern: text(args, "pattern").unwrap_or_default(),
        patterns,
        path: text(args, "path"),
        exclude: text(args, "exclude"),
        at: text(args, "at"),
        limit: args.get_int("limit"),
        cursor: text(args, "cursor"),
        ..FileGlob::default()
    };
    let (home, events) = context.parts();
    glob(home, events, &request)
}
