use super::event_log::ExpiryLog;
use super::produce::{due_events, ExpiryDraft};
use crate::mvcc::Index;
use crate::wal::ClockStep;
use crate::Result;

/// Finish expiry production for every durable WAL clock transition that is
/// not yet represented in the event log.
///
/// Production is identity-idempotent: an event is keyed by its version
/// `(tenant, key, generation)`, and the log deduplicates that identity. This
/// closes the crash window between the durable clock record and the event
/// records (e.g. the `wal-synced` fault exit, or a real process crash), and it
/// is safe to run again after a restart even when the log already contains the
/// complete transition. The returned count is the number of events newly
/// appended by this pass.
pub(crate) fn reconcile(
    index: &Index,
    log: &mut ExpiryLog,
    steps: &[ClockStep],
) -> Result<u64> {
    let mut recovered = 0u64;
    for step in steps {
        let drafts: Vec<ExpiryDraft> = due_events(index, step.from, step.to, step.generation);
        for draft in &drafts {
            if log.has_identity(&draft.identity()) {
                continue;
            }
            log.record(draft, step.lsn, step.to)?;
            recovered += 1;
        }
    }
    Ok(recovered)
}
