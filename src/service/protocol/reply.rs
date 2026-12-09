use super::token::{escaped, write_value};
use crate::{
    CheckpointInfo, Comparison, DiskReport, Error, ExpiryPage, ExpirySchedule, Generation, LogKind,
    LogPage, Page, ReadRow, ReclaimReport, RecoveryReport, SegmentInfo, SnapshotId, StoreStatus,
    Tenant, TenantUsage, View,
};
use std::io::{self, Write};

pub(in crate::service) enum Reply {
    Pong,
    Bye,
    Clock(View),
    Read(View, Option<ReadRow>),
    Page(Page),
    Compared(Comparison),
    Expiry(ExpirySchedule),
    ExpiryFeed(ExpiryPage),
    SubscriptionPoll(String, ExpiryPage),
    ExpiryAck(Tenant, u64),
    ExpiryCursor(Tenant, u64),
    SubscriptionOpen(String, Tenant, u64),
    SubscriptionAck(String, Tenant, u64),
    SubscriptionCursor(String, Tenant, u64),
    Pinned(SnapshotId, View),
    Released,
    Begun,
    Staged(usize),
    Aborted(usize),
    Committed(Generation),
    Status(StoreStatus),
    Flushed(DiskReport),
    Previewed(ReclaimReport),
    Compacted(ReclaimReport),
    Files(DiskReport),
    Runs(CheckpointInfo),
    Usage(TenantUsage),
    Recovery(RecoveryReport),
}

impl Reply {
    pub(in crate::service) fn is_bye(&self) -> bool {
        matches!(self, Self::Bye)
    }

    pub(in crate::service) fn write<W: Write>(&self, output: &mut W) -> io::Result<()> {
        match self {
            Self::Pong => writeln!(output, "OK PONG"),
            Self::Bye => writeln!(output, "OK BYE"),
            Self::Clock(view) => writeln!(output, "OK CLOCK {} {}", view.generation, view.moment),
            Self::Read(view, row) => write_read(output, *view, row.as_ref()),
            Self::Page(page) => write_page(output, page),
            Self::Compared(comparison) => write_comparison(output, comparison),
            Self::Expiry(schedule) => write_expiry(output, schedule),
            Self::ExpiryFeed(page) => write_expiry_page(output, &page, "EXPIREFEED", None),
            Self::SubscriptionPoll(name, page) => {
                write_expiry_page(output, &page, "EXPIREPOLL", Some(name))
            }
            Self::ExpiryAck(tenant, seq) => writeln!(output, "OK EXPIRYACK {tenant} {seq}"),
            Self::ExpiryCursor(tenant, seq) => {
                writeln!(output, "OK EXPIRYCURSOR {tenant} {seq}")
            }
            Self::SubscriptionOpen(name, tenant, seq) => {
                writeln!(output, "OK EXPIRESUB {name} {tenant} {seq}")
            }
            Self::SubscriptionAck(name, tenant, seq) => {
                writeln!(output, "OK EXPIREACK {name} {tenant} {seq}")
            }
            Self::SubscriptionCursor(name, tenant, seq) => {
                writeln!(output, "OK EXPIRECURSOR {name} {tenant} {seq}")
            }
            Self::Pinned(id, view) => {
                writeln!(output, "OK SNAP {} {} {}", id, view.generation, view.moment)
            }
            Self::Released => writeln!(output, "OK DROPPED"),
            Self::Begun => writeln!(output, "OK BEGIN"),
            Self::Staged(rows) => writeln!(output, "OK STAGED {rows}"),
            Self::Aborted(rows) => writeln!(output, "OK ABORTED {rows}"),
            Self::Committed(generation) => writeln!(output, "OK COMMIT {generation}"),
            Self::Status(status) => write_status(output, status),
            Self::Flushed(report) => {
                writeln!(
                    output,
                    "OK FLUSH table_files={} table_bytes={} wal_bytes={} managed_bytes={}",
                    report.table_files.len(),
                    report.table_bytes,
                    report.wal_bytes,
                    report.managed_bytes(),
                )
            }
            Self::Previewed(report) => write_reclaim(output, report, true),
            Self::Compacted(report) => write_reclaim(output, report, false),
            Self::Files(report) => write_files(output, report),
            Self::Runs(info) => write_runs(output, info),
            Self::Usage(usage) => write_usage(output, usage),
            Self::Recovery(report) => write_recovery(output, report),
        }
    }
}

pub(super) fn write_read<W: Write>(output: &mut W, view: View, row: Option<&ReadRow>) -> io::Result<()> {
    if let Some(row) = row {
        write!(output, "OK READ {} {} ", view.generation, view.moment)?;
        return write_row_data(output, row);
    }
    writeln!(output, "OK ABSENT {} {}", view.generation, view.moment)
}

fn write_row_data<W: Write>(output: &mut W, row: &ReadRow) -> io::Result<()> {
    write!(
        output,
        "{} {} {} ",
        row.generation, row.committed_at, row.deadline,
    )?;
    write_value(output, &row.value)?;
    output.write_all(b"\n")
}

pub(super) fn write_page<W: Write>(output: &mut W, page: &Page) -> io::Result<()> {
    let next = page.next.as_ref().map_or_else(|| "-".to_owned(), |key| escaped(key.as_str()));
    writeln!(
        output,
        "OK SCAN {} {} {} {} {}",
        page.view.generation,
        page.view.moment,
        page.rows.len(),
        next,
        page.examined
    )?;
    for row in &page.rows {
        write!(output, "ROW {} ", escaped(row.key.as_str()))?;
        write_row_data(output, row)?;
    }
    Ok(())
}

fn write_comparison<W: Write>(output: &mut W, comparison: &Comparison) -> io::Result<()> {
    let next = comparison
        .next
        .as_ref()
        .map_or_else(|| "-".to_owned(), |key| escaped(key.as_str()));
    writeln!(
        output,
        "OK DIFF {} {} {} {} {} {} {}",
        comparison.changes.len() * 3,
        comparison.before.generation,
        comparison.before.moment,
        comparison.after.generation,
        comparison.after.moment,
        next,
        comparison.examined,
    )?;
    for change in &comparison.changes {
        writeln!(output, "DELTA {} {}", change.kind(), escaped(change.key.as_str()))?;
        for (label, row) in [("BEFORE", &change.before), ("AFTER", &change.after)] {
            write!(output, "DELTA {label} ")?;
            if let Some(row) = row {
                write_row_data(output, row)?;
            } else {
                output.write_all(b"ABSENT\n")?;
            }
        }
    }
    Ok(())
}

fn write_expiry<W: Write>(output: &mut W, schedule: &ExpirySchedule) -> io::Result<()> {
    write!(
        output, "OK EXPIRY {} generation={} time={} through={} width={} ",
        schedule.buckets.len(), schedule.view.generation, schedule.view.moment,
        schedule.through, schedule.width,
    )?;
    writeln!(
        output, "permanent_keys={} permanent_bytes={} later_keys={} later_bytes={} examined={}",
        schedule.permanent.keys, schedule.permanent.value_bytes, schedule.after_window.keys,
        schedule.after_window.value_bytes, schedule.examined,
    )?;
    for (start, bucket) in &schedule.buckets {
        let end = start.ticks().saturating_add(schedule.width - 1).min(schedule.through.ticks());
        writeln!(output, "BUCKET {start} {end} {} {}", bucket.keys, bucket.value_bytes)?;
    }
    Ok(())
}

/// Write an expiry event page. The header count is the number of following
/// `EVENT` records so the line-boundary decoder can frame the reply.
pub(super) fn write_expiry_page<W: Write>(
    output: &mut W,
    page: &ExpiryPage,
    label: &str,
    subscription: Option<&str>,
) -> io::Result<()> {
    let tenant = page
        .tenant
        .as_ref()
        .map_or_else(|| "all".to_owned(), |tenant| tenant.to_string());
    write!(
        output,
        "OK {label} {} tenant={tenant} after={} next={} time={} generation={} lsn={}",
        page.events.len(),
        page.after,
        page.next,
        page.view.moment,
        page.view.generation,
        page.lsn,
    )?;
    if let Some(name) = subscription {
        write!(output, " subscription={name}")?;
    }
    writeln!(output)?;
    for event in &page.events {
        write_expiry_event(output, event)?;
    }
    Ok(())
}

pub(super) fn write_expiry_event<W: Write>(output: &mut W, event: &crate::ExpiryEvent) -> io::Result<()> {
    write!(
        output,
        "EVENT {} {} {} {} {} {} {} ",
        event.seq,
        event.tenant,
        event.deadline,
        event.generation,
        event.committed_at,
        event.observed_at,
        event.lsn,
    )?;
    write!(output, "{} ", escaped(event.key.as_str()))?;
    write_value(output, &event.value)?;
    output.write_all(b"\n")
}

fn write_status<W: Write>(output: &mut W, status: &StoreStatus) -> io::Result<()> {
    write!(
        output,
        "OK STATUS generation={} time={} lsn={} epoch={} checkpoint_lsn={} ",
        status.view.generation, status.view.moment, status.lsn, status.checkpoint_epoch,
        status.checkpoint_lsn,
    )?;
    write!(
        output,
        "checkpoint_generation={} checkpoint_time={} pins={} tenants={} keys={} ",
        status.checkpoint_view.generation, status.checkpoint_view.moment, status.pins,
        status.tenants, status.keys,
    )?;
    writeln!(
        output,
        "versions={} tombstones={} value_bytes={} table_rows={} table_files={} table_bytes={} wal_bytes={}",
        status.versions,
        status.tombstones,
        status.value_bytes,
        status.table_rows,
        status.table_files,
        status.table_bytes,
        status.wal_bytes
    )
}

fn write_usage<W: Write>(output: &mut W, usage: &TenantUsage) -> io::Result<()> {
    write!(
        output,
        "OK USAGE generation={} time={} resident_keys={} resident_versions={} ",
        usage.view.generation, usage.view.moment, usage.resident_keys, usage.resident_versions,
    )?;
    writeln!(
        output,
        "resident_tombstones={} resident_value_bytes={} visible_keys={} visible_value_bytes={} expired_heads={}",
        usage.resident_tombstones, usage.resident_value_bytes, usage.visible_keys,
        usage.visible_value_bytes, usage.expired_heads,
    )
}

fn write_reclaim<W: Write>(output: &mut W, report: &ReclaimReport, preview: bool) -> io::Result<()> {
    let label = if preview { "PREVIEW" } else { "COMPACT" };
    write!(
        output,
        "OK {label} keys_before={} keys_after={} versions_before={} versions_after={} ",
        report.keys_before, report.keys_after, report.versions_before, report.versions_after,
    )?;
    write!(
        output,
        "payload_before={} payload_after={} expiry_bytes={} cut_evaluations={} pinned_versions={} ",
        report.payload_bytes_before, report.payload_bytes_after, report.payload_dropped_at_expiry,
        report.cut_evaluations, report.versions_selected_by_pins,
    )?;
    write!(output, "physical_before={}", report.physical_before.managed_bytes())?;
    if !preview {
        write!(
            output,
            " physical_after={} reclaimed={} epoch={}",
            report.physical_after.managed_bytes(),
            report.reclaimed_bytes(),
            report.published_epoch
        )?;
    }
    writeln!(output)
}

pub(super) fn write_files<W: Write>(output: &mut W, report: &DiskReport) -> io::Result<()> {
    let count = report.table_files.len() + report.obsolete_files.len() + report.staging_files.len();
    writeln!(
        output,
        "OK FILES {count} wal={} manifest={} table={} obsolete={} staging={} expiry={} cursors={} unmanaged={}",
        report.wal_bytes,
        report.manifest_bytes,
        report.table_bytes,
        report.obsolete_bytes,
        report.staging_bytes,
        report.expiry_bytes,
        report.cursor_bytes,
        report.unmanaged_entries,
    )?;
    for (label, files) in [
        ("TABLE", &report.table_files),
        ("OBSOLETE", &report.obsolete_files),
        ("STAGING", &report.staging_files),
    ] {
        for artifact in files {
            writeln!(output, "FILE {label} {} {}", artifact.name, artifact.bytes)?;
        }
    }
    Ok(())
}

fn write_segment<W: Write>(output: &mut W, segment: &SegmentInfo) -> io::Result<()> {
    write!(
        output,
        "RUN SEGMENT {} part={} rows={} bytes={} payload={} tombstones={} ",
        segment.file, segment.part, segment.rows, segment.physical_bytes,
        segment.payload_bytes, segment.tombstones,
    )?;
    write!(
        output,
        "first={}:{} last={}:{} first_generation={} last_generation={}",
        segment.first_key.0, escaped(segment.first_key.1.as_str()),
        segment.last_key.0, escaped(segment.last_key.1.as_str()),
        segment.first_generation, segment.last_generation,
    )?;
    if let Some((earliest, latest)) = segment.expiration_range {
        write!(output, " earliest_expiry={earliest} latest_expiry={latest}")?;
    }
    writeln!(output)
}

fn write_runs<W: Write>(output: &mut W, info: &CheckpointInfo) -> io::Result<()> {
    let count = info.runs.iter().map(|run| 1 + run.segments.len()).sum::<usize>();
    writeln!(
        output, "OK RUNS {count} epoch={} lsn={} generation={} time={}",
        info.epoch, info.lsn, info.view.generation, info.view.moment,
    )?;
    for run in &info.runs {
        writeln!(
            output,
            "RUN BEGIN {} segments={} rows={} bytes={} payload={} first_generation={} last_generation={}",
            run.epoch, run.segments.len(), run.rows, run.bytes, run.payload_bytes,
            run.first_generation, run.last_generation,
        )?;
        for segment in &run.segments {
            write_segment(output, segment)?;
        }
    }
    Ok(())
}

pub(super) fn write_timeline<W: Write>(output: &mut W, page: &LogPage) -> io::Result<()> {
    let next = page.next.map_or_else(|| "-".to_owned(), |next| next.to_string());
    writeln!(
        output, "OK TIMELINE {} after={} next={next}", page.events.len(), page.after,
    )?;
    for event in &page.events {
        let scope = if event.covered_by_manifest { "COVERED" } else { "REPLAY" };
        let kind = match &event.body {
            LogKind::Clock => "CLOCK",
            LogKind::Transaction { .. } => "TRANSACTION",
        };
        write!(
            output,
            "EVENT {} {scope} {kind} generation={} time={} offset={} end={}",
            event.lsn, event.view.generation, event.view.moment, event.byte_start, event.byte_end,
        )?;
        if let LogKind::Transaction { tenant, mutations } = &event.body {
            write!(output, " tenant={tenant} mutations={mutations}")?;
        }
        writeln!(output)?;
    }
    Ok(())
}

pub(super) fn write_recovery<W: Write>(output: &mut W, report: &RecoveryReport) -> io::Result<()> {
    write!(
        output,
        "OK RECOVERY epoch={} checkpoint_lsn={} checkpoint_generation={} checkpoint_time={} ",
        report.checkpoint_epoch, report.checkpoint_lsn, report.checkpoint_view.generation,
        report.checkpoint_view.moment,
    )?;
    write!(
        output,
        "lsn={} generation={} time={} covered={} replayed_transactions={} replayed_clocks={} ",
        report.recovered_lsn, report.recovered_view.generation, report.recovered_view.moment,
        report.covered_records, report.replayed_transactions, report.replayed_clocks,
    )?;
    writeln!(
        output,
        "valid_wal={} observed_wal={} partial={} removed_files={} removed_bytes={} live_bytes={} expiry_events={} expiry_recovered={}",
        report.valid_log_bytes, report.observed_log_bytes, report.partial_tail_bytes,
        report.removed_artifacts, report.removed_bytes, report.disk.live_bytes(),
        report.expiry_events, report.expiry_recovered,
    )
}

pub(in crate::service) fn write_error<W: Write>(output: &mut W, error: &Error) -> io::Result<()> {
    let detail: String = error
        .to_string()
        .chars()
        .take(240)
        .map(|symbol| if symbol.is_control() { ' ' } else { symbol })
        .collect();
    writeln!(output, "ERR {} {detail}", error.code())
}
