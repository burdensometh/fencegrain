use super::{Batch, Key, Tenant};
use crate::{Error, Generation, Result};
use std::collections::BTreeMap;
/// Maximum number of version predicates attached to one guarded batch.
pub(crate) const MAX_GUARDS: usize = 512;

/// A commit-time version predicate over one key.
///
/// A guard pins the key to the version that was read when the batch was
/// prepared. [`Guard::absent`] witnesses a key with no visible version. The
/// predicate is only evaluated when the batch commits: every guard is re-read
/// at the current cut, so a rewrite by another connection or an expiry caused
/// purely by the advancing clock both invalidate the batch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Guard {
    key: Key,
    /// Zero stands for "the key must be absent"; a positive number is the
    /// generation of the version that must be the visible head at commit.
    witnessed: Generation,
}

impl Guard {
    /// Witness a visible version. The generation is read from an earlier
    /// `OK READ`/`OK ABSENT` reply or a snapshot read.
    pub fn version(key: Key, generation: Generation) -> Result<Self> {
        if generation == Generation::ZERO {
            return Err(Error::input(
                "a version guard requires a positive generation; use an absent guard",
            ));
        }
        Ok(Self {
            key,
            witnessed: generation,
        })
    }

    /// Witness a key that has no visible version at read time. At commit the
    /// key must still be absent (for example, not recreated after expiry).
    pub fn absent(key: Key) -> Self {
        Self {
            key,
            witnessed: Generation::ZERO,
        }
    }

    pub fn key(&self) -> &Key {
        &self.key
    }

    /// The witnessed generation, or [`Generation::ZERO`] for an absent guard.
    pub fn witnessed(&self) -> Generation {
        self.witnessed
    }

    pub fn is_absent(&self) -> bool {
        self.witnessed == Generation::ZERO
    }

    pub(crate) fn matches(&self, current: Option<Generation>) -> bool {
        match current {
            Some(generation) if !self.is_absent() => generation == self.witnessed,
            None if self.is_absent() => true,
            _ => false,
        }
    }
}

impl Batch {
    /// Attach a commit-time version predicate. A duplicate guard on the same
    /// key is rejected so the staged condition set stays unambiguous. Guards
    /// may reference keys that are also staged as mutations.
    pub fn guard(&mut self, guard: Guard) -> Result<()> {
        if self.guards.len() == MAX_GUARDS {
            return Err(Error::limit("batch exceeds 512 guards"));
        }
        if self.guards.contains_key(guard.key()) {
            return Err(Error::Conflict(format!(
                "duplicate guard in batch: {}",
                guard.key()
            )));
        }
        self.guards.insert(guard.key.clone(), guard);
        Ok(())
    }

    pub fn guard_count(&self) -> usize {
        self.guards.len()
    }
}

/// Outcome of evaluating a guard set at commit time.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct GuardMismatch {
    pub(crate) key: Key,
    pub(crate) expected: Generation,
    pub(crate) found: Option<Generation>,
}

impl GuardMismatch {
    pub(crate) fn conflict(&self) -> Error {
        let expected = if self.expected == Generation::ZERO {
            "absent".to_owned()
        } else {
            format!("generation {}", self.expected)
        };
        let found = match self.found {
            Some(generation) => format!("generation {generation}"),
            None => "absent".to_owned(),
        };
        Error::Conflict(format!(
            "guard on {} expected {} but found {}",
            self.key, expected, found
        ))
    }
}

pub(crate) type GuardSet = BTreeMap<Key, Guard>;

/// Confirm every predicate against the key generations visible at `view`.
pub(crate) fn evaluate(
    guards: &GuardSet,
    tenant: &Tenant,
    visible_generation: impl Fn(&Tenant, &Key) -> Option<Generation>,
) -> std::result::Result<(), GuardMismatch> {
    for guard in guards.values() {
        let current = visible_generation(tenant, guard.key());
        if !guard.matches(current) {
            return Err(GuardMismatch {
                key: guard.key.clone(),
                expected: guard.witnessed,
                found: current,
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Tenant;

    fn key(name: &str) -> Key {
        Key::new(name).unwrap()
    }

    #[test]
    fn zero_generation_is_only_allowed_for_absent_guards() {
        assert!(matches!(
            Guard::version(key("k"), Generation::ZERO),
            Err(Error::Input(_))
        ));
        let absent = Guard::absent(key("k"));
        assert!(absent.is_absent());
        assert_eq!(absent.witnessed(), Generation::ZERO);
        assert!(absent.matches(None));
        assert!(!absent.matches(Some(Generation::from_number(1))));

        let versioned = Guard::version(key("k"), Generation::from_number(7)).unwrap();
        assert!(!versioned.is_absent());
        assert!(versioned.matches(Some(Generation::from_number(7))));
        assert!(!versioned.matches(Some(Generation::from_number(8))));
        assert!(!versioned.matches(None));
    }

    #[test]
    fn batch_rejects_duplicate_and_excess_guards() {
        let tenant = Tenant::new("t").unwrap();
        let mut batch = Batch::new(tenant);
        batch.guard(Guard::absent(key("k"))).unwrap();
        assert!(matches!(
            batch.guard(Guard::absent(key("k"))),
            Err(Error::Conflict(_))
        ));
        assert_eq!(batch.guard_count(), 1);

        let mut full = Batch::new(Tenant::new("u").unwrap());
        for index in 0..MAX_GUARDS {
            full.guard(Guard::absent(key(&format!("k{index}")))).unwrap();
        }
        assert!(matches!(
            full.guard(Guard::absent(key("overflow"))),
            Err(Error::Limit(_))
        ));
    }

    #[test]
    fn evaluate_reports_the_first_mismatch_and_passes_a_matching_set() {
        let tenant = Tenant::new("t").unwrap();
        let mut guards = GuardSet::new();
        guards.insert(key("a"), Guard::version(key("a"), Generation::from_number(1)).unwrap());
        guards.insert(key("b"), Guard::absent(key("b")));

        let lookup = |_: &Tenant, key: &Key| match key.as_str() {
            "a" => Some(Generation::from_number(1)),
            _ => None,
        };
        assert!(evaluate(&guards, &tenant, lookup).is_ok());

        let stale = |_: &Tenant, key: &Key| match key.as_str() {
            "a" => Some(Generation::from_number(2)),
            _ => None,
        };
        let mismatch = evaluate(&guards, &tenant, stale).unwrap_err();
        assert_eq!(mismatch.key, key("a"));
        assert_eq!(mismatch.expected, Generation::from_number(1));
        assert_eq!(mismatch.found, Some(Generation::from_number(2)));
        let error = mismatch.conflict();
        assert!(error.to_string().contains("guard on a expected generation 1 but found generation 2"));
    }
}

