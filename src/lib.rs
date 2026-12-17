//! Backend-independent atomic storage for a ledger checkpoint and ordered byte records.

use std::collections::BTreeMap;

#[cfg(feature = "sqlite")]
mod sqlite;
#[cfg(feature = "sqlite")]
pub use sqlite::{SqliteBlobs, SqliteStore};

/// Immutable, content-addressed bytes. The caller verifies the content digest.
/// A successful put must be durable before any store can publish a reference.
pub trait BlobStore {
    fn put(&mut self, id: &[u8; 64], bytes: &[u8]) -> Result<(), Error>;
    fn get(&mut self, id: &[u8; 64], length: usize) -> Result<Vec<u8>, Error>;
}

pub type Records = BTreeMap<Vec<u8>, Vec<u8>>;
pub type Writes = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checkpoint {
    pub revision: u64,
    pub metadata: Vec<u8>,
    pub records: Records,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("checkpoint conflict: expected {expected:?}, found {actual:?}")]
    Conflict {
        expected: Option<u64>,
        actual: Option<u64>,
    },
    #[error("the revision cannot advance")]
    RevisionOverflow,
    #[error("invalid storage format: {0}")]
    InvalidFormat(&'static str),
    #[cfg(feature = "sqlite")]
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
}

pub trait Store {
    /// Returns the metadata and records from one consistent read view.
    fn read(&mut self) -> Result<Option<Checkpoint>, Error>;

    /// Read one key namespace and additional exact keys from the same committed revision.
    fn read_selected(
        &mut self,
        namespace: u8,
        keys: &[&[u8]],
    ) -> Result<Option<Checkpoint>, Error> {
        Ok(self.read()?.map(|mut view| {
            view.records
                .retain(|k, _| k.first() == Some(&namespace) || keys.contains(&k.as_slice()));
            view
        }))
    }

    /// Read only the requested keys and the head from the same revision.
    fn read_exact(&mut self, keys: &[&[u8]]) -> Result<Option<Checkpoint>, Error> {
        Ok(self.read()?.map(|mut view| {
            view.records.retain(|k, _| keys.contains(&k.as_slice()));
            view
        }))
    }

    /// Installs a genesis or restored checkpoint only when the store is empty.
    fn initialize(&mut self, checkpoint: &Checkpoint) -> Result<(), Error>;

    /// Atomically advances the revision and applies all writes, or preserves the prior view.
    fn commit(
        &mut self,
        expected_revision: u64,
        metadata: &[u8],
        writes: &Writes,
    ) -> Result<u64, Error>;
}

fn check_revision(expected: Option<u64>, actual: Option<u64>) -> Result<(), Error> {
    if expected != actual {
        return Err(Error::Conflict { expected, actual });
    }
    Ok(())
}

#[derive(Default)]
pub struct MemoryStore {
    checkpoint: Option<Checkpoint>,
}

impl Store for MemoryStore {
    fn read_exact(&mut self, keys: &[&[u8]]) -> Result<Option<Checkpoint>, Error> {
        Ok(self.checkpoint.as_ref().map(|view| Checkpoint {
            revision: view.revision,
            metadata: view.metadata.clone(),
            records: keys
                .iter()
                .filter_map(|&k| view.records.get(k).map(|v| (k.to_vec(), v.clone())))
                .collect(),
        }))
    }

    fn read(&mut self) -> Result<Option<Checkpoint>, Error> {
        Ok(self.checkpoint.clone())
    }

    fn read_selected(
        &mut self,
        namespace: u8,
        keys: &[&[u8]],
    ) -> Result<Option<Checkpoint>, Error> {
        Ok(self.checkpoint.as_ref().map(|view| {
            let mut records: Records = view
                .records
                .range(vec![namespace]..)
                .take_while(|(k, _)| k.first() == Some(&namespace))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            for &k in keys {
                if let Some(value) = view.records.get(k) {
                    records.insert(k.to_vec(), value.clone());
                }
            }
            Checkpoint {
                revision: view.revision,
                metadata: view.metadata.clone(),
                records,
            }
        }))
    }

    fn initialize(&mut self, checkpoint: &Checkpoint) -> Result<(), Error> {
        check_revision(None, self.checkpoint.as_ref().map(|head| head.revision))?;
        self.checkpoint = Some(checkpoint.clone());
        Ok(())
    }

    fn commit(
        &mut self,
        expected_revision: u64,
        metadata: &[u8],
        writes: &Writes,
    ) -> Result<u64, Error> {
        let head = self.checkpoint.as_mut().ok_or(Error::Conflict {
            expected: Some(expected_revision),
            actual: None,
        })?;
        check_revision(Some(expected_revision), Some(head.revision))?;
        let revision = expected_revision
            .checked_add(1)
            .ok_or(Error::RevisionOverflow)?;
        for (key, value) in writes {
            match value {
                Some(value) => head.records.insert(key.clone(), value.clone()),
                None => head.records.remove(key),
            };
        }
        head.metadata = metadata.to_vec();
        head.revision = revision;
        Ok(revision)
    }
}
