//! Responsibility-scoped implementation modules and reexports.
pub(crate) mod connection;
pub(crate) mod profile;
pub(crate) mod startup;
pub(crate) mod statements;

pub(crate) mod physical;

pub(crate) mod accounting;
pub(crate) mod batch;
pub(crate) mod close;
pub(crate) mod explain;
#[cfg(any(test, feature = "fault-injection"))]
pub mod fault;
pub(crate) mod metrics;
pub(crate) mod workspace;
