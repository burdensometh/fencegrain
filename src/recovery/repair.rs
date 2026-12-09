use super::catalog::{Catalog, Recovered};
use super::files::{LockMode, RootLock};
use super::verify::{repair, repair_plan, RepairOutcome, RepairPlan};
use crate::Result;
use std::path::Path;

/// Read-only review of the damaged WAL suffix.
///
/// Acquires the shared directory lock while scanning, then releases it; no
/// bytes are written, renamed or deleted. A healthy store yields a CLEAN plan
/// with `discard_bytes == 0`.
pub(crate) fn review_plan(path: &Path) -> Result<(crate::RecoveryReport, RepairPlan)> {
    repair_plan(path)
}

/// Confirm a previously reviewed plan. The stamp binds the action to the exact
/// durable state; a clock advance, commit or flush invalidates it.
pub(crate) fn confirm(path: &Path, stamp: u64) -> Result<RepairOutcome> {
    repair(path, stamp)
}

/// Open a store for normal operation after a confirmed repair.
///
/// The tail has already been trimmed by [`confirm`]; any remaining incomplete
/// bytes are refused instead of being silently trimmed.
pub(crate) fn open_after_repair(path: &Path, segment_target: usize) -> Result<Recovered> {
    let root = RootLock::acquire_with(path, false, LockMode::Exclusive)?;
    Catalog::open_locked(root, segment_target, false)
}
