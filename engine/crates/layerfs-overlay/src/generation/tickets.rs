//! Reply tickets of published jobs in one Workspace's engine. A publishing job
//! issues a ticket; its request's one reply attempt settles it without an owner
//! turn. Capture and terminal cleanup wait for this engine's pending tickets.
use crate::{Generation, OverlayError, OverlayResult, Publication};
use std::{
    collections::BTreeMap,
    ops::Bound,
    sync::{Mutex, MutexGuard},
};

/// What one recorded reply attempt left behind in its Workspace.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Settled {
    /// Other published replies are still to be attempted.
    Pending,
    /// The last ticket, and no owner job waited for it.
    Last,
    /// The last ticket, and an owner job observed it pending.
    /// The serving owner wakes before-effect capture readiness.
    Watched,
}
#[derive(Default)]
struct Tickets {
    /// Revision to the generation published into, bounded by
    /// publications whose replies are in flight.
    pending: BTreeMap<i64, i64>,
    watched: bool,
}
/// Shared with replying threads; short critical sections never wait for SQL.
pub struct ReplyTickets {
    engine: u64,
    state: Mutex<Tickets>,
}
impl ReplyTickets {
    pub(crate) fn new(engine: u64) -> Self {
        Self {
            engine,
            state: Mutex::default(),
        }
    }
    fn state(&self) -> MutexGuard<'_, Tickets> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }
    pub(crate) fn issue(&self, publication: Publication) {
        self.state()
            .pending
            .insert(publication.revision, publication.generation.0);
    }
    /// Takes back a ticket whose publishing transaction did not commit.
    pub(crate) fn withdraw(&self, revision: i64) {
        let mut state = self.state();
        state.pending.remove(&revision);
        if state.pending.is_empty() {
            state.watched = false;
        }
    }
    pub(crate) fn pending(&self) -> bool {
        !self.state().pending.is_empty()
    }
    /// Records that an owner job waits for the pending frontier.
    pub(crate) fn watch(&self) -> bool {
        let mut state = self.state();
        let pending = !state.pending.is_empty();
        state.watched |= pending;
        pending
    }
    pub(crate) fn count(&self) -> u64 {
        self.state().pending.len() as u64
    }
    pub(crate) fn page(&self, after: i64, limit: usize) -> Vec<Publication> {
        self.state()
            .pending
            .range((Bound::Excluded(after), Bound::Unbounded))
            .take(limit)
            .map(|(revision, generation)| Publication {
                engine: self.engine,
                revision: *revision,
                generation: Generation(*generation),
            })
            .collect()
    }
    /// Records a send attempt, including a lost reply, from any thread. Never
    /// removes published state or claims delivery; an unheld ticket is Stale.
    pub fn attempted(&self, publication: Publication) -> OverlayResult<Settled> {
        let held = publication.generation.0;
        let mut state = self.state();
        if publication.engine != self.engine
            || state.pending.get(&publication.revision) != Some(&held)
        {
            return Err(OverlayError::Stale);
        }
        state.pending.remove(&publication.revision);
        Ok(if !state.pending.is_empty() {
            Settled::Pending
        } else if std::mem::take(&mut state.watched) {
            Settled::Watched
        } else {
            Settled::Last
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn pub_token(engine: u64, revision: i64, generation: i64) -> Publication {
        Publication {
            engine,
            revision,
            generation: Generation(generation),
        }
    }

    #[test]
    fn issue_settle_pending_last_and_watched_transitions() {
        let tickets = ReplyTickets::new(42);
        assert!(!tickets.pending());
        assert_eq!(tickets.count(), 0);
        assert!(!tickets.watch());

        let p1 = pub_token(42, 1, 1);
        let p2 = pub_token(42, 2, 1);
        tickets.issue(p1);
        tickets.issue(p2);
        assert!(tickets.pending());
        assert_eq!(tickets.count(), 2);

        // Unwatched drain: first is Pending, second is Last.
        assert_eq!(tickets.attempted(p1).unwrap(), Settled::Pending);
        assert_eq!(tickets.count(), 1);
        assert_eq!(tickets.attempted(p2).unwrap(), Settled::Last);
        assert!(!tickets.pending());
        assert_eq!(tickets.count(), 0);

        // Watched drain: watch() returns true while pending and last attempt returns Watched.
        let p3 = pub_token(42, 3, 2);
        let p4 = pub_token(42, 4, 2);
        tickets.issue(p3);
        tickets.issue(p4);
        assert!(tickets.watch());
        assert_eq!(tickets.attempted(p3).unwrap(), Settled::Pending);
        assert_eq!(tickets.attempted(p4).unwrap(), Settled::Watched);

        // Subsequent unwatched cycle returns Last (watched was consumed).
        let p5 = pub_token(42, 5, 2);
        tickets.issue(p5);
        assert_eq!(tickets.attempted(p5).unwrap(), Settled::Last);
    }

    #[test]
    fn withdraw_clears_ticket_and_resets_watched_when_empty() {
        let tickets = ReplyTickets::new(7);
        let p1 = pub_token(7, 10, 1);
        let p2 = pub_token(7, 11, 1);
        tickets.issue(p1);
        tickets.issue(p2);
        assert!(tickets.watch());

        // Withdrawing one leaves watched intact.
        tickets.withdraw(10);
        assert!(matches!(tickets.attempted(p1), Err(OverlayError::Stale)));
        assert_eq!(tickets.count(), 1);

        // Withdrawing the last clears watched.
        tickets.withdraw(11);
        assert!(!tickets.pending());

        let p3 = pub_token(7, 12, 1);
        tickets.issue(p3);
        assert_eq!(tickets.attempted(p3).unwrap(), Settled::Last);
    }

    #[test]
    fn stale_engine_generation_and_duplicate_attempts_are_rejected() {
        let tickets = ReplyTickets::new(9);
        let valid = pub_token(9, 100, 3);
        tickets.issue(valid);

        assert!(matches!(
            tickets.attempted(pub_token(10, 100, 3)),
            Err(OverlayError::Stale)
        ));
        assert!(matches!(
            tickets.attempted(pub_token(9, 100, 4)),
            Err(OverlayError::Stale)
        ));
        assert!(matches!(
            tickets.attempted(pub_token(9, 101, 3)),
            Err(OverlayError::Stale)
        ));
        assert_eq!(tickets.count(), 1);

        assert_eq!(tickets.attempted(valid).unwrap(), Settled::Last);
        assert!(matches!(tickets.attempted(valid), Err(OverlayError::Stale)));
    }

    #[test]
    fn page_returns_ordered_cursor_slices() {
        let tickets = ReplyTickets::new(3);
        for rev in [5, 2, 9, 1, 7] {
            tickets.issue(pub_token(3, rev, rev * 10));
        }
        let first = tickets.page(0, 2);
        assert_eq!(
            first.iter().map(|p| p.revision).collect::<Vec<_>>(),
            vec![1, 2]
        );
        let second = tickets.page(2, 2);
        assert_eq!(
            second.iter().map(|p| p.revision).collect::<Vec<_>>(),
            vec![5, 7]
        );
        let third = tickets.page(7, 10);
        assert_eq!(
            third.iter().map(|p| p.revision).collect::<Vec<_>>(),
            vec![9]
        );
    }

    #[test]
    fn poisoned_mutex_recovers_without_losing_ticket_state() {
        let tickets = Arc::new(ReplyTickets::new(55));
        let p1 = pub_token(55, 1, 1);
        let p2 = pub_token(55, 2, 1);
        tickets.issue(p1);
        tickets.issue(p2);
        assert!(tickets.watch());

        let poisoner = Arc::clone(&tickets);
        let joined = std::thread::spawn(move || {
            let _guard = poisoner.state.lock().unwrap();
            panic!("intentional poison");
        })
        .join();
        assert!(joined.is_err());
        assert!(tickets.state.is_poisoned());

        assert!(tickets.pending());
        assert_eq!(tickets.count(), 2);
        assert_eq!(tickets.page(0, 10).len(), 2);
        assert_eq!(tickets.attempted(p1).unwrap(), Settled::Pending);
        assert_eq!(tickets.attempted(p2).unwrap(), Settled::Watched);
        assert!(!tickets.pending());
    }
}
