//! `branch.fork`: a new Branch from another Branch's head, or from a Commit.
use crate::dispatch::guard::scope::Rule;
use crate::dispatch::table::Kind::{Name, Project};
use crate::dispatch::table::{a, call, opt, Call};
use crate::dispatch::{Context, Form, Policy};
use layerfs_home::reply::outcome::Outcome;
use layerfs_protocol::sdk::SdkValue;
use layerfs_store::data::branch::{fork, BranchFork};

/// `commit` is the Commit the new Branch starts at.
const FORM: Form = Form::of(
    &["commit"],
    &[],
    &["commit", "outcome", "branch", "base", "root"],
);

/// Its table entry.
pub(crate) const CALL: Call = call(
    "branch",
    "fork",
    &[
        a("project", Project, "the project, as <store>/<project>"),
        a("name", Name, "the new Branch name"),
        opt("from", Name, "the Branch or Commit to fork from (defaults to main)").commit_id(),
    ],
    &[opt("at", Name, "fork at this Commit instead of the head of `from`: a full id, or a prefix of 8 or more characters").commit_id()],
    "a new Branch from another Branch's head, or from a Commit",
    run,
)
.scoped(Rule::BranchFork)
.policy(Policy::Project("project"))
.saves()
.form(&FORM)
.agent();

/// Runs `branch.fork`.
fn run(context: &mut Context<'_>, args: &SdkValue) -> Outcome {
    let text = |name: &str| args.get_text(name).map(str::to_owned);
    let request = BranchFork {
        project: text("project").unwrap_or_default(),
        name: text("name").unwrap_or_default(),
        from: text("from"),
        at: text("at"),
    };
    let (home, events) = context.parts();
    fork(home, events, &request)
}
