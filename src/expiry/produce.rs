use super::EventIdentity;
use crate::mvcc::{Content, Index, Tenant};
use crate::{Deadline, Generation, Key, Moment};
use std::sync::Arc;

/// An expiry event candidate before its global sequence number is assigned.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ExpiryDraft {
    pub tenant: Tenant,
    pub key: Key,
    pub deadline: Moment,
    pub generation: Generation,
    pub committed_at: Moment,
    pub value: Arc<[u8]>,
}

impl ExpiryDraft {
    pub(crate) fn identity(&self) -> EventIdentity {
        EventIdentity {
            tenant: self.tenant.clone(),
            key: self.key.clone(),
            generation: self.generation,
        }
    }
}

/// Determine the expiry events made due by one durable clock transition
/// `from -> to` (the upper bound is inclusive: a value is absent at its exact
/// deadline, so a deadline equal to `to` is crossed).
///
/// `generation` is the store generation immediately before the clock record
/// (clock advances do not advance generations). Only versions at or below that
/// generation were known when the transition was durably appended; every such
/// version was committed at a time no later than `from`, because transactions
/// commit at the current durable clock.
///
/// For each key the only version that can report an expiry in this jump is the
/// latest version visible at the expiry cut (the bounded head of the history):
///   * a put with finite deadline inside `(from, to]` reports that version;
///   * a newer put with a later (or permanent) deadline is a renewal that
///     happened before the old deadline was crossed, masking the old version;
///   * a newer tombstone is a deletion before the deadline, masking it too.
///
/// The result is sorted by expiry moment and then tenant/key so a jump across
/// many deadlines is delivered in expiry-time order.
pub(crate) fn due_events(
    index: &Index,
    from: Moment,
    to: Moment,
    generation: Generation,
) -> Vec<ExpiryDraft> {
    if to <= from {
        return Vec::new();
    }
    let mut drafts = Vec::new();
    let cut = crate::View {
        generation,
        moment: to,
    };
    for (tenant, key, history) in index.histories() {
        let Some(selected) = history.selection(cut) else {
            continue;
        };
        let version = &history.versions()[selected];
        let Content::Put {
            deadline: Deadline::At(deadline),
            value,
        } = &version.content
        else {
            continue;
        };
        if *deadline > from && *deadline <= to {
            drafts.push(ExpiryDraft {
                tenant: tenant.clone(),
                key: key.clone(),
                deadline: *deadline,
                generation: version.generation,
                committed_at: version.base_time,
                value: Arc::clone(value),
            });
        }
    }
    drafts.sort_by(|left, right| {
        (left.deadline.ticks(), &left.tenant, &left.key).cmp(&(
            right.deadline.ticks(),
            &right.tenant,
            &right.key,
        ))
    });
    drafts
}
