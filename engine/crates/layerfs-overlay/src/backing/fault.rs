//! Thread-local fault injection plan for deterministic overlay error testing.
//! Compiled only under `#[cfg(any(test, feature = "fault-injection"))]`.
#![cfg_attr(not(feature = "fault-injection"), allow(dead_code))]
use crate::{OverlayError, OverlayResult, StatementKind};
use std::{cell::RefCell, collections::VecDeque, io};

/// SQLite error variants injectable at the `metrics::query` statement seam.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqlFault {
    SystemIoFailure,
    DatabaseCorrupt,
    NotADatabase,
    IoErrWrite,
    IoErrTruncate,
    DiskFull,
    SqlError,
}

impl SqlFault {
    fn into_rusqlite(self) -> rusqlite::Error {
        let code = match self {
            Self::SystemIoFailure => rusqlite::ffi::SQLITE_IOERR,
            Self::DatabaseCorrupt => rusqlite::ffi::SQLITE_CORRUPT,
            Self::NotADatabase => rusqlite::ffi::SQLITE_NOTADB,
            Self::IoErrWrite => rusqlite::ffi::SQLITE_IOERR_WRITE,
            Self::IoErrTruncate => rusqlite::ffi::SQLITE_IOERR_TRUNCATE,
            Self::DiskFull => rusqlite::ffi::SQLITE_FULL,
            Self::SqlError => rusqlite::ffi::SQLITE_ERROR,
        };
        rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(code),
            Some(format!("injected fault: {self:?}")),
        )
    }
}

/// Fault rule for `metrics::query` statement execution.
#[derive(Clone, Debug)]
pub struct StatementFault {
    pub kind: Option<StatementKind>,
    pub sql_contains: Option<String>,
    pub skip: usize,
    pub error: SqlFault,
}

/// Fault rule for `Allocation::state`.
#[derive(Clone, Debug)]
pub struct AllocationStateFault {
    pub skip: usize,
    pub message: String,
}

/// Override for `Allocation::device_full`.
#[derive(Clone, Debug)]
pub enum DeviceFullOutcome {
    Full,
    NotFull,
    Error(String),
}

/// Fault rule for `Allocation::device_full`.
#[derive(Clone, Debug)]
pub struct DeviceFullFault {
    pub skip: usize,
    pub outcome: DeviceFullOutcome,
}

/// Fault rule for `Overlay::close_database_file`.
#[derive(Clone, Debug)]
pub struct CloseRefusalFault {
    pub error: SqlFault,
}

#[derive(Default)]
struct Plan {
    statements: VecDeque<StatementFault>,
    allocation_states: VecDeque<AllocationStateFault>,
    device_fulls: VecDeque<DeviceFullFault>,
    sticky_device_full: Option<DeviceFullOutcome>,
    close_refusals: VecDeque<CloseRefusalFault>,
}

thread_local! {
    static PLAN: RefCell<Plan> = RefCell::new(Plan::default());
}

/// RAII guard that clears the thread-local fault plan when dropped.
pub struct FaultGuard {
    _private: (),
}

impl FaultGuard {
    /// Starts a fresh thread-local fault plan, clearing any previous rules.
    pub fn new() -> Self {
        clear();
        Self { _private: () }
    }

    /// Queues a statement fault rule.
    pub fn on_statement(&self, fault: StatementFault) -> &Self {
        PLAN.with(|plan| plan.borrow_mut().statements.push_back(fault));
        self
    }

    /// Queues an `Allocation::state()` error.
    pub fn on_allocation_state(&self, skip: usize, message: impl Into<String>) -> &Self {
        PLAN.with(|plan| {
            plan.borrow_mut()
                .allocation_states
                .push_back(AllocationStateFault {
                    skip,
                    message: message.into(),
                })
        });
        self
    }

    /// Queues an `Allocation::device_full()` override.
    pub fn on_device_full(&self, skip: usize, outcome: DeviceFullOutcome) -> &Self {
        PLAN.with(|plan| {
            plan.borrow_mut()
                .device_fulls
                .push_back(DeviceFullFault { skip, outcome })
        });
        self
    }

    /// Sets a persistent `Allocation::device_full()` override until the guard drops.
    pub fn set_device_full(&self, outcome: DeviceFullOutcome) -> &Self {
        PLAN.with(|plan| {
            plan.borrow_mut().sticky_device_full = Some(outcome);
        });
        self
    }

    /// Queues a `close_database_file` refusal.
    pub fn on_close_refusal(&self, error: SqlFault) -> &Self {
        PLAN.with(|plan| {
            plan.borrow_mut()
                .close_refusals
                .push_back(CloseRefusalFault { error })
        });
        self
    }

    /// Returns true if all queued fault rules have been consumed.
    pub fn is_empty(&self) -> bool {
        PLAN.with(|plan| {
            let plan = plan.borrow();
            plan.statements.is_empty()
                && plan.allocation_states.is_empty()
                && plan.device_fulls.is_empty()
                && plan.close_refusals.is_empty()
        })
    }
}

impl Default for FaultGuard {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for FaultGuard {
    fn drop(&mut self) {
        clear();
    }
}

/// Clears all queued fault rules on the current thread.
pub fn clear() {
    PLAN.with(|plan| {
        let mut plan = plan.borrow_mut();
        plan.statements.clear();
        plan.allocation_states.clear();
        plan.device_fulls.clear();
        plan.sticky_device_full = None;
        plan.close_refusals.clear();
    });
}

pub(crate) fn check_statement(kind: StatementKind, sql: &str) -> OverlayResult<()> {
    PLAN.with(|plan| {
        let mut plan = plan.borrow_mut();
        let mut matched = None;
        for (index, rule) in plan.statements.iter_mut().enumerate() {
            let kind_ok = rule.kind.is_none_or(|expected| expected == kind);
            let sql_ok = rule
                .sql_contains
                .as_deref()
                .is_none_or(|needle| sql.contains(needle));
            if kind_ok && sql_ok {
                if rule.skip > 0 {
                    rule.skip -= 1;
                    return Ok(());
                }
                matched = Some(index);
                break;
            }
        }
        if let Some(index) = matched {
            let rule = plan.statements.remove(index).expect("matched fault rule");
            return Err(OverlayError::Sql(rule.error.into_rusqlite()));
        }
        Ok(())
    })
}

pub(crate) fn check_allocation_state() -> OverlayResult<()> {
    PLAN.with(|plan| {
        let mut plan = plan.borrow_mut();
        let Some(front) = plan.allocation_states.front_mut() else {
            return Ok(());
        };
        if front.skip > 0 {
            front.skip -= 1;
            return Ok(());
        }
        let rule = plan
            .allocation_states
            .pop_front()
            .expect("allocation state fault");
        Err(OverlayError::Io(io::Error::other(rule.message)))
    })
}

pub(crate) fn check_device_full() -> Option<OverlayResult<bool>> {
    PLAN.with(|plan| {
        let mut plan = plan.borrow_mut();
        if let Some(front) = plan.device_fulls.front_mut() {
            if front.skip > 0 {
                front.skip -= 1;
                return None;
            }
            let rule = plan.device_fulls.pop_front().expect("device full fault");
            return Some(match rule.outcome {
                DeviceFullOutcome::Full => Ok(true),
                DeviceFullOutcome::NotFull => Ok(false),
                DeviceFullOutcome::Error(message) => {
                    Err(OverlayError::Io(io::Error::other(message)))
                }
            });
        }
        plan.sticky_device_full
            .as_ref()
            .map(|outcome| match outcome {
                DeviceFullOutcome::Full => Ok(true),
                DeviceFullOutcome::NotFull => Ok(false),
                DeviceFullOutcome::Error(message) => {
                    Err(OverlayError::Io(io::Error::other(message.clone())))
                }
            })
    })
}

pub(crate) fn check_close_refusal() -> Option<rusqlite::Error> {
    PLAN.with(|plan| {
        plan.borrow_mut()
            .close_refusals
            .pop_front()
            .map(|rule| rule.error.into_rusqlite())
    })
}
