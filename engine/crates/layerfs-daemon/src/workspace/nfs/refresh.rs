//! Post-install NFS cache refresh coordination: tracks `layerfs-nfs-refresh`
//! threads owned by an export so unmount cancels them before `detach_helper`
//! runs and teardown joins any remaining handles after `server.shutdown()`.
use std::{
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Condvar, Mutex,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

/// Stale inodes one install refreshes through the mount point at most.
pub const REFRESHED: usize = 4096;
/// `0` turns the post-install refresh off (see [`super::export::Service::installed_export`]).
pub const REFRESH: &str = "LAYERFS_NFS_REFRESH";
/// Bounded wait for active refresh threads to exit before `detach_helper` runs.
pub(crate) const CANCEL_WAIT: Duration = Duration::from_secs(2);

struct State {
    closed: bool,
    active: usize,
    tasks: Vec<(Arc<AtomicBool>, JoinHandle<()>)>,
}

/// Tracks every post-install `layerfs-nfs-refresh` thread for one serving export.
pub(crate) struct RefreshCoordinator {
    state: Mutex<State>,
    done: Condvar,
}

impl RefreshCoordinator {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(State {
                closed: false,
                active: 0,
                tasks: Vec::new(),
            }),
            done: Condvar::new(),
        }
    }

    /// Spawns a `layerfs-nfs-refresh` thread unless `paths` is empty or the
    /// coordinator has been closed by teardown. Already-finished handles are
    /// reaped before spawning so long-lived exports stay bounded.
    pub(crate) fn spawn(
        self: &Arc<Self>,
        root: PathBuf,
        refresher: layerfs_nfs::Refresher,
        paths: Vec<(u64, PathBuf)>,
    ) {
        if paths.is_empty() {
            return;
        }
        let finished = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.closed {
                return;
            }
            let finished = take_finished(&mut state.tasks);
            let cancelled = Arc::new(AtomicBool::new(false));
            let flag = cancelled.clone();
            let coordinator = Arc::clone(self);
            state.active += 1;
            match thread::Builder::new()
                .name("layerfs-nfs-refresh".into())
                .spawn(move || {
                    let _finish = FinishGuard { coordinator };
                    refresh(&root, &refresher, &paths, &flag);
                }) {
                Ok(handle) => state.tasks.push((cancelled, handle)),
                Err(_) => {
                    state.active = state.active.saturating_sub(1);
                    self.done.notify_all();
                }
            }
            finished
        };
        join_all(finished);
    }

    /// Signals every active refresh thread to stop and waits up to `timeout`
    /// for them to exit. Keeps the coordinator open so a reversible busy
    /// unmount leaves future installs able to refresh. Returns `true` when no
    /// refresh thread remains active.
    pub(crate) fn cancel_and_wait(&self, timeout: Duration) -> bool {
        let (drained, finished) = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            for (cancelled, _) in &state.tasks {
                cancelled.store(true, Ordering::Release);
            }
            let deadline = Instant::now() + timeout;
            while state.active > 0 {
                let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                    break;
                };
                let (guard, wait) = self
                    .done
                    .wait_timeout(state, remaining)
                    .unwrap_or_else(|e| e.into_inner());
                state = guard;
                if wait.timed_out() {
                    break;
                }
            }
            let drained = state.active == 0;
            let finished = if drained {
                std::mem::take(&mut state.tasks)
            } else {
                take_finished(&mut state.tasks)
            };
            (drained, finished)
        };
        join_all(finished);
        drained
    }

    /// Permanently closes the coordinator, cancels any remaining refresh
    /// threads, and joins every remaining handle. Called during teardown after
    /// `server.shutdown()` has unblocked any stalled NFS syscall.
    pub(crate) fn close_and_join(&self) {
        let tasks = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.closed = true;
            for (cancelled, _) in &state.tasks {
                cancelled.store(true, Ordering::Release);
            }
            std::mem::take(&mut state.tasks)
        };
        join_all(tasks);
    }
}

struct FinishGuard {
    coordinator: Arc<RefreshCoordinator>,
}

impl Drop for FinishGuard {
    fn drop(&mut self) {
        let mut state = self
            .coordinator
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        state.active = state.active.saturating_sub(1);
        self.coordinator.done.notify_all();
    }
}

fn take_finished(
    tasks: &mut Vec<(Arc<AtomicBool>, JoinHandle<()>)>,
) -> Vec<(Arc<AtomicBool>, JoinHandle<()>)> {
    let mut finished = Vec::new();
    let mut index = 0;
    while index < tasks.len() {
        if tasks[index].1.is_finished() {
            finished.push(tasks.swap_remove(index));
        } else {
            index += 1;
        }
    }
    finished
}

fn join_all(tasks: Vec<(Arc<AtomicBool>, JoinHandle<()>)>) {
    for (_, handle) in tasks {
        drop(handle.join());
    }
}

/// One mode-preserving chmod of each path below `root`, through the host's
/// NFS client, in order and at most once each. A symbolic link (chmod would
/// follow it), a path that is gone and a path whose inode number is not its
/// serial's `fileid` (it names another inode) are skipped. Each chmod asks
/// the mode the client shows and is marked with exactly that mode first, so
/// the export answers it without a change; a client chmod to another mode is
/// still applied, and stays (see `layerfs_nfs::kernel::refresh`). Stops when
/// cancelled or when the export is gone.
fn refresh(
    root: &Path,
    refresher: &layerfs_nfs::Refresher,
    paths: &[(u64, PathBuf)],
    cancelled: &AtomicBool,
) {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    for (serial, path) in paths {
        if cancelled.load(Ordering::Acquire) {
            return;
        }
        let path = root.join(path);
        let Ok(metadata) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if metadata.file_type().is_symlink() || Some(metadata.ino()) != refresher.fileid(*serial) {
            continue;
        }
        let mode = metadata.mode() & 0o7777;
        if cancelled.load(Ordering::Acquire) || !refresher.arm(*serial, mode) {
            return;
        }
        let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode));
    }
}
