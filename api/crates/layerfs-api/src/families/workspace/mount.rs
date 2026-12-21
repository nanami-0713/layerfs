//! `workspace.mount`: mount a project's Branch in a Sandbox, or straight on
//! this host (`--host`, H-2), records layout 4: the mount starts the
//! project's Store daemon there when none runs.
use crate::dispatch::guard::scope::Rule;
use crate::dispatch::table::Kind::{Bool, Name, Project, Text};
use crate::dispatch::table::{a, call, opt, Call};
use crate::dispatch::{Context, Form, Policy};
use layerfs_home::reply::outcome::{refused, Outcome};
use layerfs_protocol::sdk::SdkValue;
use layerfs_workspace::answers::mounted;
use layerfs_workspace::route::send::{mount, MountRequest};

const FORM: Form = Form::of(
    &["workspace", "path"],
    &[],
    &[
        "workspace",
        "path",
        "outcome",
        "branch",
        "commit",
        "base_layer",
        "root",
        "id",
        "namespace",
    ],
);

/// Its table entry.
pub(crate) const CALL: Call = call(
    "workspace",
    "mount",
    &[a("project", Project, "the project, as <store>/<project>"), a("branch", Name, "the Branch name")],
    &[
        opt("sandbox", Name, "the Sandbox it mounts in; the project's Store daemon starts there when none runs. Exactly one of --sandbox and --host"),
        opt("host", Bool, "mount on this host, in the built-in host environment (handles host:<name>), with no sandbox create; its Store daemon runs as you and ends itself after 60 s with no Workspace. Refused Unsupported on Windows and as root"),
        opt("path", Text, "with --host only: an existing empty directory you own, where the Workspace mounts; default <home>/sandbox/host/workspaces/<name>. The call log keeps only its length").redact_path(),
        opt("name", Name, "the Workspace's name within its Sandbox (1 to 63 lowercase letters, digits, `_`, `.` or `-`, starting and ending with a letter or digit); default: the Branch's name made valid: lowercased, each character outside the Workspace name alphabet (lowercase letters, digits, `_`, `.`, `-`) replaced by `-`"),
        opt("writeback", Bool, "mount with the kernel's writeback cache: a `write()` returns once the kernel holds it, and the kernel writes it out to the Workspace later; `close`, `fsync`, a Commit, `workspace status` and a normal unmount write it out first, a discard unmount drops what is not written out, and a write the Workspace refused at write-out is reported at the writer's `close`/`fsync` and refuses the next Commit `Failed`. A merged Commit that changes a file the kernel still references is refused `Busy`. Default: off. Refused `Unsupported` where the Sandbox or host serves Workspaces over NFS (macOS) or the kernel does not offer it"),
        opt("allow_other", Bool, "with --host on Linux only (#1207): mount with FUSE `allow_other`, so identities other than yours enter the mount under the files' owner, group and mode (as Windows programs do through `\\\\wsl.localhost` on WSL2, whose server runs as root and acts as the default user). Needs the line `user_allow_other` in /etc/fuse.conf, which LayerFS never edits. Default: off. Refused InvalidInput without --host, Unsupported on macOS (decided before any effect) and Unsupported when /etc/fuse.conf does not allow it (the daemon's refusal at `attach:allow-other`, before any kernel effect, naming the line)"),
        opt("force", Bool, "end the project's Store's daemon in that Sandbox and close its Workspaces (records removed, overlays discarded, uncommitted changes lost), then start another, when it is busy (it gave no answer in time, or closed the connection before a Hello answered) or, with --host, runs another build and serves Workspaces. Without it such a mount is refused Busy naming them; a gone daemon, and a host daemon of another build that serves none, are replaced without it"),
    ],
    "mount a project's Branch in a Sandbox, or on this host",
    run,
)
.form(&FORM)
.scoped(Rule::WorkspaceMount)
.policy(Policy::Mount("sandbox", "project"));

/// Runs `workspace.mount`: the handle `<sandbox>:<name>` (`host:<name>`
/// on this host), the name the Branch's own made valid when none is
/// given; `writeback` mounts it with the kernel's writeback cache;
/// `allow_other` (#1207) mounts a host Workspace so other identities enter
/// it under kernel permission checks (WSL's `\\wsl.localhost` server, which
/// Windows programs reach it through, among them): Linux only, with
/// `--host`, and the daemon refuses it unless `/etc/fuse.conf` allows it;
/// `force` ends the Store's daemon in that Sandbox, closing its
/// Workspaces, when it gave no answer in time (busy, one-root §3.4a) or,
/// with `--host`, runs another build and serves Workspaces (§3.4).
/// Exactly one of `sandbox` and `host` names where it mounts, and `path`
/// goes only with `host`: each refused `InvalidInput` before any effect.
/// So does `allow_other` without `host`; on a host that serves its
/// Workspaces over NFS (macOS) it is refused `Unsupported`.
fn run(context: &mut Context<'_>, args: &SdkValue) -> Outcome {
    let text = |name: &str| args.get_text(name).map(str::to_owned);
    let (sandbox, host) = (text("sandbox"), args.get_bool("host"));
    let refuse = |why: &str| Err(refused("InvalidInput", why));
    match (&sandbox, host) {
        (Some(_), true) => return refuse("name either --sandbox <sandbox> or --host, not both"),
        (None, false) => {
            return refuse(
                "name where it mounts: --sandbox <sandbox> (from `layerfs sandbox create`), or --host to mount on this host",
            )
        }
        _ => {}
    }
    if !host && text("path").is_some() {
        return refuse("--path names a host mount's folder: it goes with --host");
    }
    let allow_other = args.get_bool("allow_other");
    if allow_other && !host {
        return refuse(
            "--allow-other lets other identities enter a host mount: it goes with --host",
        );
    }
    if allow_other && !cfg!(target_os = "linux") {
        return Err(refused(
            "Unsupported",
            "--allow-other is a host mount option of Linux (and WSL2), whose host mounts are FUSE: mount without it",
        ));
    }
    let request = MountRequest {
        project: text("project").unwrap_or_default(),
        sandbox: sandbox.unwrap_or_default(),
        host,
        path: text("path"),
        branch: text("branch"),
        name: text("name"),
        caller: text(crate::dispatch::CALLER),
        writeback: args.get_bool("writeback"),
        allow_other,
        force: args.get_bool("force"),
    };
    let (home, events) = context.parts();
    Ok(mounted(&mount(home, events, &request)?))
}
