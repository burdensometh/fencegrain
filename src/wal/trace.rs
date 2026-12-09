use super::{Entry, Progress};
use crate::{Error, Result, Tenant, View};

pub(crate) const MAX_EVENTS: usize = 512;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LogKind {
    Clock,
    Transaction {
        tenant: Tenant,
        mutations: usize,
    },
    Purge {
        tenant: Tenant,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LogEvent {
    pub lsn: u64,
    pub body: LogKind,
    pub view: View,
    pub covered_by_manifest: bool,
    pub byte_start: u64,
    pub byte_end: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LogPage {
    pub after: u64,
    pub next: Option<u64>,
    pub events: Vec<LogEvent>,
}

pub(crate) struct EventWindow {
    page: LogPage,
    limit: usize,
}

impl EventWindow {
    pub(crate) fn new(after: u64, limit: usize) -> Result<Self> {
        if limit == 0 || limit > MAX_EVENTS {
            return Err(Error::input("WAL timeline limit must be between 1 and 512"));
        }
        Ok(Self {
            page: LogPage {
                after,
                next: None,
                events: Vec::with_capacity(limit),
            },
            limit,
        })
    }

    pub(crate) fn observe(
        &mut self,
        at: Progress,
        entry: &Entry,
        byte_start: u64,
        byte_end: u64,
        covered_by_manifest: bool,
    ) {
        if at.lsn <= self.page.after || self.page.next.is_some() {
            return;
        }
        if self.page.events.len() == self.limit {
            self.page.next = self.page.events.last().map(|event| event.lsn);
            return;
        }
        let body = match entry {
            Entry::Clock(_) => LogKind::Clock,
            Entry::Transaction(commit) => LogKind::Transaction {
                tenant: commit.tenant().clone(),
                mutations: commit.len(),
            },
            Entry::Purge(purge) => LogKind::Purge {
                tenant: purge.tenant.clone(),
            },
        };
        self.page.events.push(LogEvent {
            lsn: at.lsn,
            body,
            view: at.view(),
            covered_by_manifest,
            byte_start,
            byte_end,
        });
    }

    pub(crate) fn finish(self) -> LogPage {
        self.page
    }
}
