use super::value::{decode_content, encode_content, Content};
use super::{Key, Tenant, Version, MAX_VALUE_BYTES};
use crate::codec::{Decoder, Encoder};
use crate::{Deadline, Error, Generation, Moment, Result};
use std::collections::BTreeMap;
use std::sync::Arc;

pub(crate) const MAX_BATCH_BYTES: usize = 8 * 1024 * 1024;
pub(crate) const MAX_MUTATIONS: usize = 512;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Mutation {
    key: Key,
    content: Content,
}

impl Mutation {
    pub fn put(key: Key, value: impl Into<Arc<[u8]>>, deadline: Deadline) -> Result<Self> {
        let value = value.into();
        if value.len() > MAX_VALUE_BYTES {
            return Err(Error::limit("value exceeds 1 MiB"));
        }
        Ok(Self {
            key,
            content: Content::Put { deadline, value },
        })
    }

    pub fn delete(key: Key) -> Self {
        Self {
            key,
            content: Content::Removed,
        }
    }

    fn estimated_bytes(&self) -> usize {
        17 + self.key.as_str().len() + self.content.value_bytes()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Batch {
    tenant: Tenant,
    mutations: BTreeMap<Key, Content>,
    charged_bytes: usize,
}

impl Batch {
    pub fn new(tenant: Tenant) -> Self {
        let charged_bytes = 32 + tenant.as_str().len();
        Self {
            tenant,
            mutations: BTreeMap::new(),
            charged_bytes,
        }
    }

    pub fn add(&mut self, mutation: Mutation) -> Result<()> {
        if self.mutations.contains_key(&mutation.key) {
            return Err(Error::Conflict(format!(
                "duplicate key in batch: {}",
                mutation.key
            )));
        }
        if self.len() == MAX_MUTATIONS {
            return Err(Error::limit("batch exceeds 512 mutations"));
        }
        let total = self.charged_bytes + mutation.estimated_bytes();
        if total > MAX_BATCH_BYTES {
            return Err(Error::limit("batch exceeds 8 MiB"));
        }
        self.mutations.insert(mutation.key, mutation.content);
        self.charged_bytes = total;
        Ok(())
    }

    pub fn len(&self) -> usize {
        self.mutations.len()
    }

    pub fn is_empty(&self) -> bool {
        self.mutations.is_empty()
    }

    pub fn tenant(&self) -> &Tenant {
        &self.tenant
    }

    pub(crate) fn mutations(&self) -> impl Iterator<Item = (&Key, &Content)> {
        self.mutations.iter()
    }

    pub(crate) fn into_commit(self, generation: Generation, time: Moment) -> Result<Commit> {
        if self.is_empty() {
            return Err(Error::input("cannot commit an empty batch"));
        }
        Ok(Commit {
            generation,
            time,
            batch: self,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Commit {
    pub(crate) generation: Generation,
    pub(crate) time: Moment,
    batch: Batch,
}

impl Commit {
    pub(crate) fn tenant(&self) -> &Tenant {
        self.batch.tenant()
    }

    pub(crate) fn len(&self) -> usize {
        self.batch.len()
    }

    pub(crate) fn mutations(&self) -> impl Iterator<Item = (&Key, &Content)> {
        self.batch.mutations()
    }

    pub(crate) fn into_versions(self) -> (Tenant, impl Iterator<Item = (Key, Version)>) {
        let Self {
            generation,
            time,
            batch,
        } = self;
        let versions = batch.mutations.into_iter().map(move |(key, content)| {
            let version = Version {
                generation,
                base_time: time,
                content,
            };
            (key, version)
        });
        (batch.tenant, versions)
    }
}

pub(crate) fn encode_commit(encoder: &mut Encoder, commit: &Commit) -> Result<()> {
    encoder.u64(commit.generation.number());
    encoder.u64(commit.time.ticks());
    commit.batch.tenant.encode(encoder)?;
    encoder.u32(commit.batch.mutations.len() as u32);
    for (key, content) in &commit.batch.mutations {
        key.encode(encoder)?;
        encode_content(encoder, content)?;
    }
    Ok(())
}

pub(crate) fn decode_commit(decoder: &mut Decoder<'_>) -> Result<Commit> {
    let generation = Generation::from_number(decoder.u64()?);
    let time = Moment::from_ticks(decoder.u64()?);
    let tenant = Tenant::decode(decoder)?;
    let count = decoder.count(MAX_MUTATIONS, "batch mutation count")?;
    if generation == Generation::ZERO || count == 0 {
        return Err(decoder.error("invalid empty or unnumbered commit"));
    }
    let mut batch = Batch::new(tenant);
    for _ in 0..count {
        let key = Key::decode(decoder)?;
        if let Some((previous, _)) = batch.mutations.last_key_value() {
            if previous >= &key {
                return Err(decoder.error("commit keys are duplicated or unsorted"));
            }
        }
        let content = decode_content(decoder)?;
        batch
            .add(Mutation { key, content })
            .map_err(|error| decoder.error(error.to_string()))?;
    }
    batch
        .into_commit(generation, time)
        .map_err(|error| decoder.error(error.to_string()))
}
