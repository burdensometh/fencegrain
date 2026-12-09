//! Durable tenant expiry event stream.
//!
//! An expiry event is produced exactly once, at the moment a durable clock
//! advance crosses the absolute deadline of the version that is still the
//! effective head of its key at that cut. The event log is an append-only,
//! checksummed artifact that is independent of the WAL and of sorted runs:
//! flushes rotate the WAL and compaction rewrites tables, but neither can
//! remove an already recorded expiry event.
//!
//! Consumers read a tenant's events through a global, contiguous sequence
//! position (`seq`). A cursor is the sequence of the last event processed for
//! that tenant; reads return events with a strictly greater sequence. Named
//! subscriptions persist their acknowledged cursor in `cursors.fg`, so a
//! disconnected downstream resumes at the last confirmed position after a
//! reconnect or a process restart.

mod cursor;
mod event_log;
mod produce;
mod recover;

pub(crate) use cursor::{CursorStore, DEFAULT_CONSUMER, validate_consumer_name};
pub(crate) use event_log::{ExpiryLog, CURSORS_NAME, CURSOR_TEMP_NAME, EXPIRY_NAME};
pub(crate) use produce::{due_events, ExpiryDraft};
pub(crate) use recover::reconcile;

use crate::{Generation, Key, Moment, Tenant, View};
use std::sync::Arc;

/// Maximum number of events returned by one feed page.
pub const MAX_EXPIRY_LIMIT: usize = 512;
/// Maximum aggregate payload bytes carried by one feed page.
pub const MAX_EXPIRY_PAGE_BYTES: usize = 4 * 1024 * 1024;

/// One genuinely due expiry: the version whose absolute deadline was crossed
/// by a durable clock advance and which was still the effective head of its
/// key at that expiry cut.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExpiryEvent {
    /// Global, contiguous stream position, starting at 1. Events of every
    /// tenant share this ordering; a tenant feed is the subsequence for one
    /// tenant. The sequence is the consumer dedup key.
    pub seq: u64,
    pub tenant: Tenant,
    pub key: Key,
    /// The absolute logical tick at which the version expired.
    pub deadline: Moment,
    /// Generation of the expiring version.
    pub generation: Generation,
    /// Logical time at which the expiring version was committed.
    pub committed_at: Moment,
    /// Effective clock time after the advance that produced the event.
    pub observed_at: Moment,
    /// WAL sequence number of the clock record that crossed the deadline.
    pub lsn: u64,
    /// Payload of the expiring version, retained with the event so downstream
    /// never has to re-read a key whose current head may already differ.
    pub value: Arc<[u8]>,
}

impl ExpiryEvent {
    /// Stable identity of the version this event reports. The same version can
    /// produce at most one expiry event; recovery uses this identity to make
    /// production idempotent across crashes and replays.
    pub(crate) fn identity(&self) -> EventIdentity {
        EventIdentity {
            tenant: self.tenant.clone(),
            key: self.key.clone(),
            generation: self.generation,
        }
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct EventIdentity {
    pub tenant: Tenant,
    pub key: Key,
    pub generation: Generation,
}

/// One page of an expiry feed. `tenant` is `Some` for a tenant-scoped read and
/// `None` for the cross-tenant administrative view. `after` is the cursor the
/// read started from; `next` is the cursor to use for the following page (the
/// sequence of the last returned event, or `after` when the page is empty).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExpiryPage {
    pub tenant: Option<Tenant>,
    pub after: u64,
    pub next: u64,
    pub view: View,
    pub lsn: u64,
    pub events: Vec<ExpiryEvent>,
}

impl ExpiryPage {
    pub(crate) fn new(
        tenant: Option<Tenant>,
        after: u64,
        next: u64,
        view: View,
        lsn: u64,
        events: Vec<ExpiryEvent>,
    ) -> Self {
        Self {
            tenant,
            after,
            next,
            view,
            lsn,
            events,
        }
    }
}

/// Validate a feed page limit.
pub(crate) fn validate_limit(limit: usize) -> crate::Result<()> {
    if limit == 0 || limit > MAX_EXPIRY_LIMIT {
        return Err(crate::Error::input(format!(
            "expiry feed limit must be between 1 and {MAX_EXPIRY_LIMIT}"
        )));
    }
    Ok(())
}
