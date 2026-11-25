use super::keys::validate_key_text;
use super::{Index, ScanRange, Tenant};
use crate::{Deadline, Error, Moment, Result, View};
use std::collections::BTreeMap;

const MAX_BUCKET_COUNT: usize = 256;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ExpiryBucket {
    pub keys: u64,
    pub value_bytes: u64,
}

impl ExpiryBucket {
    fn add(&mut self, bytes: usize) {
        self.keys += 1;
        self.value_bytes += bytes as u64;
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct ExpirySchedule {
    pub view: View,
    pub through: Moment,
    pub width: u64,
    pub buckets: BTreeMap<Moment, ExpiryBucket>,
    pub after_window: ExpiryBucket,
    pub permanent: ExpiryBucket,
    pub examined: usize,
}

pub(crate) struct ExpiryWindow<'a> {
    prefix: &'a str,
    through: Moment,
    width: u64,
}

impl<'a> ExpiryWindow<'a> {
    pub(crate) fn new(view: View, prefix: &'a str, through: Moment, width: u64) -> Result<Self> {
        validate_key_text(prefix, true)?;
        let span = through
            .ticks()
            .checked_sub(view.moment.ticks())
            .filter(|span| *span != 0)
            .ok_or_else(|| Error::input("expiry window must end after the view's time"))?;
        if width == 0 {
            return Err(Error::input("expiry bucket width must be positive"));
        }
        let count = 1 + (span - 1) / width;
        if count > MAX_BUCKET_COUNT as u64 {
            return Err(Error::limit("expiry schedule exceeds 256 buckets"));
        }
        Ok(Self {
            prefix,
            through,
            width,
        })
    }

    fn bucket_start(&self, view: View, end: Moment) -> Moment {
        let span = end.ticks() - view.moment.ticks();
        let index = (span - 1) / self.width;
        Moment::from_ticks(view.moment.ticks() + 1 + index * self.width)
    }
}

impl Index {
    pub(crate) fn expiry_schedule(
        &self,
        tenant: &Tenant,
        window: ExpiryWindow<'_>,
        view: View,
    ) -> ExpirySchedule {
        let mut schedule = ExpirySchedule {
            view,
            through: window.through,
            width: window.width,
            buckets: BTreeMap::new(),
            after_window: ExpiryBucket::default(),
            permanent: ExpiryBucket::default(),
            examined: 0,
        };
        let range = ScanRange {
            prefix: window.prefix,
            after: None,
            limit: 1,
        };
        for (_, history) in self.in_range(tenant, &range) {
            schedule.examined += 1;
            let Some(index) = history.selection(view) else {
                continue;
            };
            let version = &history.versions()[index];
            let super::value::Content::Put { deadline, value } = &version.content else {
                continue;
            };
            match deadline {
                Deadline::Never => schedule.permanent.add(value.len()),
                Deadline::At(end) if *end > window.through => schedule.after_window.add(value.len()),
                Deadline::At(end) if *end > view.moment => {
                    schedule
                        .buckets
                        .entry(window.bucket_start(view, *end))
                        .or_default()
                        .add(value.len());
                }
                Deadline::At(_) => {}
            }
        }
        schedule
    }
}
