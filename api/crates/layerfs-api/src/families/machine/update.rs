//! `machine.update`: set a machine's image and the Workspaces each daemon
//! of its Sandboxes holds, or a built-in machine's Docker socket and WSL
//! distribution. It sets no daemon: the host machine runs the one of the
//! build its CLI sits in (one root, builds beside their CLI).
use crate::dispatch::table::Kind::{Int, Name, Size, Text};
use crate::dispatch::table::{a, call, opt, Call};
#[cfg(feature = "machine")]
use crate::dispatch::Context;
use crate::dispatch::{Form, Policy};
#[cfg(feature = "machine")]
use layerfs_home::reply::outcome::Outcome;
#[cfg(feature = "machine")]
use layerfs_protocol::sdk::SdkValue;

/// Its answer: `ok`; the long form adds the settings as recorded.
const FORM: Form = Form::of(
    &["ok"],
    &[],
    &[
        "ok",
        "outcome",
        "machine",
        "platform",
        "cpus",
        "memory_bytes",
        "disk_bytes",
        "image",
        "docker",
        "wsl",
        "workspaces",
    ],
);

/// Its table entry.
pub(crate) const CALL: Call = call(
    "machine",
    "update",
    &[a("machine", Name, "the machine name")],
    &[
        opt("cpus", Int, "a VM's processors; refused Unsupported in 2.0"),
        opt("memory", Size, "a VM's memory; refused Unsupported in 2.0"),
        opt("image", Text, "the Sandbox image its Sandboxes run"),
        opt("docker", Text, "the docker machine's Engine socket; \"\" chooses it again at the next start"),
        opt("wsl", Text, "a Windows host's WSL distribution"),
        opt("workspaces", Int, "the Workspaces each daemon of a Sandbox on it holds at most, 1 to 256, for a Sandbox whose create names none"),
    ],
    "set a machine's image and Workspaces per daemon, or a built-in machine's Docker socket and WSL distribution",
    run,
)
.policy(Policy::Machine("machine"))
.form(&FORM);

/// Runs `machine.update`; `workspaces` (K) is checked (1 to
/// `MAX_WORKSPACES`) before any effect.
#[cfg(feature = "machine")]
fn run(context: &mut Context<'_>, args: &SdkValue) -> Outcome {
    let text = |name: &str| args.get_text(name).map(str::to_owned);
    let workspaces = match args.get_int("workspaces") {
        Some(k) => Some(i64::from(layerfs_sandbox::lifecycle::workspaces_bound(k)?)),
        None => None,
    };
    let request = layerfs_machine::MachineUpdate {
        name: text("machine").unwrap_or_default(),
        cpus: args.get_int("cpus"),
        memory: args.get_int("memory"),
        image: text("image"),
        docker: text("docker"),
        wsl: text("wsl"),
        workspaces,
    };
    layerfs_machine::with_users::update(&context.home, &request, &layerfs_sandbox::users::MACHINE)
}

// without the `machine` feature (the guest worker's build) it is
// refused before any effect
crate::dispatch::guard::host_only::host_only!("update");
