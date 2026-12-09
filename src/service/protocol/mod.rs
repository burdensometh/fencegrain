mod command;
mod reply;
mod token;

pub(in crate::service) use command::{parse_command, Command};
pub(in crate::service) use reply::{write_error, Reply};
pub(in crate::service) const MAX_REQUEST_BYTES: usize = 2 * crate::MAX_VALUE_BYTES + 4096;
pub(in crate::service) const MAX_REPLY_LINE: usize = 2 * crate::MAX_VALUE_BYTES + 4096;

pub fn write_recovery_report<W: std::io::Write>(
    output: &mut W,
    report: &crate::RecoveryReport,
) -> std::io::Result<()> {
    reply::write_recovery(output, report)
}

pub fn write_disk_report<W: std::io::Write>(
    output: &mut W,
    report: &crate::DiskReport,
) -> std::io::Result<()> {
    reply::write_files(output, report)
}

pub fn write_inspected_row<W: std::io::Write>(
    output: &mut W,
    view: crate::View,
    row: Option<&crate::ReadRow>,
) -> std::io::Result<()> {
    reply::write_read(output, view, row)
}

pub fn write_inspected_page<W: std::io::Write>(
    output: &mut W,
    page: &crate::Page,
) -> std::io::Result<()> {
    reply::write_page(output, page)
}

pub fn write_log_timeline<W: std::io::Write>(
    output: &mut W,
    page: &crate::LogPage,
) -> std::io::Result<()> {
    reply::write_timeline(output, page)
}

pub fn write_expiry_page<W: std::io::Write>(
    output: &mut W,
    page: &crate::ExpiryPage,
    label: &str,
    subscription: Option<&str>,
) -> std::io::Result<()> {
    reply::write_expiry_page(output, page, label, subscription)
}
