//! `branch.list`: a project's Branches, main included, in name order.
use crate::dispatch::guard::scope::Rule;
use crate::dispatch::guard::scope::NAMESPACE;
use crate::dispatch::table::Kind::{Int, Project, Text};
use crate::dispatch::table::{a, call, opt, Call};
use crate::dispatch::{Context, Form, Paging, Part};
use layerfs_home::reply::outcome::Outcome;
use layerfs_protocol::sdk::SdkValue;
use layerfs_store::data::branch::{list, BranchList};

/// One Branch: `commit` is its head, or the Commit it was forked at while
/// it has none of its own; main is a row.
const ROW: Form = Form::of(
    &["branch", "commit"],
    &[],
    &["branch", "commit", "forked_from", "id", "base", "root"],
);
const FORM: Form = Form::of(&["items"], &["next_cursor"], &["items", "next_cursor"])
    .parts(&[("items", Part::Rows(&ROW))]);

/// Its table entry.
pub(crate) const CALL: Call = call(
    "branch",
    "list",
    &[a("project", Project, "the project, as <store>/<project>")],
    &[
        opt(
            "prefix",
            Text,
            "only Branches whose name starts with this text",
        ),
        opt(
            "exclude_prefix",
            Text,
            "leave out Branches whose name starts with this text, such as dsh.",
        ),
        opt("limit", Int, "the most rows in one page, 1 to 1000"),
        opt(
            "cursor",
            Text,
            "the `next_cursor` of the page before; it carries the filters only",
        )
        .redact(),
    ],
    "a project's Branches, main included, in name order",
    run,
)
.reads()
.scoped(Rule::BranchList)
.form(&FORM)
.paged(Paging::Cursor);

/// Runs `branch.list`.
fn run(context: &mut Context<'_>, args: &SdkValue) -> Outcome {
    let text = |name: &str| args.get_text(name).map(str::to_owned);
    let request = BranchList {
        project: text("project").unwrap_or_default(),
        namespace: text(NAMESPACE),
        prefix: text("prefix"),
        exclude_prefix: text("exclude_prefix"),
        limit: args.get_int("limit"),
        cursor: text("cursor"),
    };
    let (home, events) = context.parts();
    list(home, events, &request)
}
