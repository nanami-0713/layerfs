//! The `workspace` family: 9 calls, one file each (call surface 2.0;
//! `doctor`, Ephemeral-AI-Lab/layerfs#829).
mod cancel;
mod changes;
mod commit;
mod doctor;
mod exec;
mod list;
mod mount;
mod status;
mod unmount;

use crate::dispatch::guard::scope::{IN_BRANCH, IN_PROJECT};
use crate::dispatch::Calls;
use layerfs_protocol::sdk::SdkValue;
use layerfs_sandbox::route::machine::WorkspaceScope;

/// The scope carried from [`crate::dispatch::guard::scope::Scope::apply`]
/// for a Workspace call, or `None` when unscoped.
pub(super) fn workspace_scope(args: &SdkValue) -> Option<WorkspaceScope> {
    match (args.get_text(IN_PROJECT), args.get_text(IN_BRANCH)) {
        (None, None) => None,
        (project, branch) => Some(WorkspaceScope {
            project: project.unwrap_or_default().to_owned(),
            branch: branch.map(str::to_owned),
        }),
    }
}

/// Its calls, in the order help lists them.
pub(crate) fn calls() -> Calls {
    &[
        list::CALL,
        mount::CALL,
        exec::CALL,
        cancel::CALL,
        commit::CALL,
        unmount::CALL,
        status::CALL,
        changes::CALL,
        doctor::CALL,
    ]
}
