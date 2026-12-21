//! `commit.diff`: the paths that differ between two Commits or Branches.
use crate::dispatch::guard::scope::Rule;
use crate::dispatch::table::Kind::{Int, Name, Project, Text};
use crate::dispatch::table::{a, call, opt, Call};
use crate::dispatch::{Context, Form, Paging, Part, Section};
use layerfs_home::reply::outcome::Outcome;
use layerfs_protocol::sdk::SdkValue;
use layerfs_store::data::commit::{diff, CommitDiff};

/// One path that differs; `change` is added, modified, removed, mtime when
/// only the modification time differs (same inode, kind, content, mode), or
/// identity when the same kind, content and mode have a new inode (a file
/// rewritten through a rename, or a folder replaced: its children are listed
/// on their own; its time may differ too).
/// `metadata_fields` names which saved metadata differs (`mode`, `mtime`).
const ROW: Form = Form::of(
    &["path", "change"],
    &[],
    &[
        "path",
        "change",
        "type",
        "content",
        "metadata",
        "metadata_fields",
        "identity",
    ],
)
.parts(&[("metadata_fields", Part::Scalars("field"))]);
/// One line of a `--with patch` hunk list: `op` and `text` in both forms,
/// a blank line's empty `text` too.
const HUNK: Form = Form::of(&["op", "text"], &[], &["op", "text"]);
/// What `--with patch` adds to an item: `no_text` is why a changed file
/// has no lines (`binary`, or `too_large` past 1 MiB); `hunks_omitted`
/// that its lines did not fit the answer.
const PATCH: Form = Form::of(
    &[],
    &["hunks", "hunks_omitted", "no_text"],
    &["hunks", "hunks_omitted", "no_text"],
)
.parts(&[("hunks", Part::Rows(&HUNK))]);
const FORM: Form = Form::of(
    &["items"],
    &["next_cursor"],
    &["items", "next_cursor", "from", "to", "from_root", "to_root"],
)
.parts(&[("items", Part::Rows(&ROW))]);

/// Its table entry.
pub(crate) const CALL: Call = call(
    "commit",
    "diff",
    &[a("project", Project, "the project, as <store>/<project>"), a("ref", Name, "the target Branch name or Commit id to diff").commit_id()],
    &[
        opt("from", Name, "the side compared from: a Branch name, else a Commit id or prefix; the fork point of a Branch or the parent of a Commit when left off").commit_id(),
        opt("path", Text, "only this file, or this folder and what is under it").redact_path(),
        opt("limit", Int, "the most rows in one page, 1 to 1000"),
        opt("cursor", Text, "the `next_cursor` of the page before; it carries both Commits and the filters").redact(),
    ],
    "the paths that differ between two Commits or Branches",
    run,
)
.reads()
.scoped(Rule::History)
.form(&FORM)
.with(&[Section::item("patch", &["hunks", "hunks_omitted", "no_text"]).shaped(&PATCH)])
.paged(Paging::Cursor)
.agent();

/// Runs `commit.diff`: each text file's lines are read only when
/// `--with patch` asks for them.
fn run(context: &mut Context<'_>, args: &SdkValue) -> Outcome {
    let text = |name: &str| args.get_text(name).map(str::to_owned);
    let request = CommitDiff {
        project: text("project").unwrap_or_default(),
        reference: text("ref").unwrap_or_default(),
        from: text("from"),
        path: text("path"),
        patch: context.with("patch"),
        limit: args.get_int("limit"),
        cursor: text("cursor"),
    };
    let (home, events) = context.parts();
    diff(home, events, &request)
}
