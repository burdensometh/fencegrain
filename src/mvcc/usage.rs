use super::{Index, ScanRange, Tenant};
use crate::View;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TenantUsage {
    pub view: View,
    pub resident_keys: usize,
    pub resident_versions: usize,
    pub resident_tombstones: usize,
    pub resident_value_bytes: u64,
    pub visible_keys: usize,
    pub visible_value_bytes: u64,
    pub expired_heads: usize,
}

impl TenantUsage {
    fn empty(view: View) -> Self {
        Self {
            view,
            resident_keys: 0,
            resident_versions: 0,
            resident_tombstones: 0,
            resident_value_bytes: 0,
            visible_keys: 0,
            visible_value_bytes: 0,
            expired_heads: 0,
        }
    }
}

impl Index {
    pub(crate) fn usage(&self, tenant: &Tenant, view: View) -> TenantUsage {
        let range = ScanRange {
            prefix: "",
            after: None,
            limit: 1,
        };
        let mut usage = TenantUsage::empty(view);
        for (_, chain) in self.in_range(tenant, &range) {
            usage.resident_keys += 1;
            for version in chain.versions() {
                usage.resident_versions += 1;
                usage.resident_value_bytes += version.content.value_bytes() as u64;
                if version.content.is_tombstone() {
                    usage.resident_tombstones += 1;
                }
            }
            let Some(selected) = chain.selection(view) else {
                continue;
            };
            let version = &chain.versions()[selected];
            if version.content.is_live(view.moment) {
                usage.visible_keys += 1;
                usage.visible_value_bytes += version.content.value_bytes() as u64;
            } else if !version.content.is_tombstone() {
                usage.expired_heads += 1;
            }
        }
        usage
    }
}
