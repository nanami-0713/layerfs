//! `file.grep`: search lines in several paths at one snapshot.
use super::text;
use crate::dispatch::guard::scope::Rule;
use crate::dispatch::table::Kind::{Bool, Int, Json, Name, Project, Text};
use crate::dispatch::table::{a, call, opt, Call, JsonShape};
use crate::dispatch::{Context, Form, Paging, Part};
use layerfs_home::reply::outcome::{refused, Outcome};
use layerfs_protocol::sdk::SdkValue;
use layerfs_store::data::file::{grep, FileGrep};

/// One matching line.
const ROW: Form = Form::of(
    &["path", "text"],
    &["line", "line_truncated", "context", "count"],
    &["path", "line", "text", "line_truncated", "context", "count"],
);
/// `skipped_binary` counts the files that are not text.
const FORM: Form = Form::of(
    &["items"],
    &["next_cursor"],
    &[
        "items",
        "next_cursor",
        "commit",
        "root",
        "path",
        "skipped_binary",
    ],
)
.parts(&[("items", Part::Rows(&ROW))]);

/// Its table entry.
pub(crate) const CALL: Call = call(
    "file",
    "grep",
    &[
        a("project", Project, "the project, as <store>/<project>"),
        a("branch", Name, "the Branch name"),
        a(
            "pattern",
            Text,
            "the regular expression or literal text to search for",
        )
        .redact(),
        opt(
            "path",
            Text,
            "the file or folder path to search under (defaults to /)",
        )
        .redact_path(),
    ],
    &[
        opt(
            "include",
            Text,
            "search only paths that match this glob, such as *.ts",
        )
        .redact(),
        opt(
            "exclude",
            Text,
            "a glob of paths to leave out, such as node_modules",
        )
        .redact(),
        opt("ignore_case", Bool, "match letters of either case (-i)"),
        opt("fixed", Bool, "match literal text"),
        opt(
            "after_context",
            Int,
            "lines after each match (0 to 2000, -A)",
        ),
        opt(
            "before_context",
            Int,
            "lines before each match (0 to 2000, -B)",
        ),
        opt(
            "context",
            Int,
            "lines on both sides of each match (0 to 2000, -C)",
        ),
        opt("files_only", Bool, "list each matching path once"),
        opt(
            "count",
            Bool,
            "return a count of matching lines per matching path",
        ),
        opt(
            "paths",
            Json,
            "additional absolute roots, given as extra positionals in the CLI",
        )
        .json_shape(JsonShape::StringList)
        .redact(),
        opt(
            "at",
            Name,
            "read as of this Commit: a full id, or a prefix of 8 or more characters",
        )
        .commit_id(),
        opt(
            "limit",
            Int,
            "the most matching lines in one page, 1 to 1000",
        ),
        opt(
            "cursor",
            Text,
            "the `next_cursor` of the page before; it carries the pinned Commit and the filters",
        )
        .redact(),
    ],
    "search files and folders for lines matching a regular expression or literal text",
    run,
)
.reads()
.scoped(Rule::File(&["path", "paths"]))
.form(&FORM)
.paged(Paging::Cursor)
.agent();

/// Runs `file.grep`.
fn run(context: &mut Context<'_>, args: &SdkValue) -> Outcome {
    let paths = match args.get("paths") {
        None => Vec::new(),
        Some(SdkValue::List(paths)) => paths
            .iter()
            .map(|path| match path {
                SdkValue::Text(path) => Ok(path.clone()),
                _ => Err(refused(
                    "InvalidInput",
                    "paths must be a list of absolute paths",
                )),
            })
            .collect::<Result<Vec<_>, _>>()?,
        _ => {
            return Err(refused(
                "InvalidInput",
                "paths must be a list of absolute paths",
            ))
        }
    };
    let request = FileGrep {
        project: text(args, "project").unwrap_or_default(),
        branch: text(args, "branch").unwrap_or_default(),
        pattern: text(args, "pattern").unwrap_or_default(),
        patterns: Vec::new(),
        path: text(args, "path"),
        include: text(args, "include"),
        exclude: text(args, "exclude"),
        ignore_case: args.get_bool("ignore_case"),
        paths,
        fixed: args.get_bool("fixed"),
        before: args
            .get_int("before_context")
            .or_else(|| args.get_int("context")),
        after: args
            .get_int("after_context")
            .or_else(|| args.get_int("context")),
        files_only: args.get_bool("files_only"),
        count: args.get_bool("count"),
        at: text(args, "at"),
        limit: args.get_int("limit"),
        cursor: text(args, "cursor"),
    };
    let (home, events) = context.parts();
    grep(home, events, &request)
}
