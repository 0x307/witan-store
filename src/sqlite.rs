use std::{path::Path, time::Duration};

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use super::{Checkpoint, Error, Records, Store, Writes, check_revision};

pub struct SqliteStore {
    connection: Connection,
}

impl SqliteStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        let mut connection = Connection::open(path)?;
        connection.busy_timeout(Duration::from_secs(5))?;
        connection.pragma_update(None, "synchronous", "FULL")?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version: i64 =
            transaction.pragma_query_value(None, "user_version", |row| row.get(0))?;
        match version {
            0 => {
                transaction.execute_batch(
                    "CREATE TABLE ledger_head (
                         id INTEGER PRIMARY KEY CHECK (id = 1),
                         revision BLOB NOT NULL CHECK (length(revision) = 8),
                         metadata BLOB NOT NULL
                     ) STRICT;
                     CREATE TABLE ledger_records (
                         key BLOB PRIMARY KEY,
                         value BLOB NOT NULL
                     ) STRICT, WITHOUT ROWID;
                     PRAGMA user_version = 1;",
                )?;
            }
            1 => {}
            _ => return Err(Error::InvalidFormat("unsupported SQLite schema version")),
        }
        transaction.commit()?;
        Ok(Self { connection })
    }
}

fn read_head(connection: &Connection) -> Result<Option<(u64, Vec<u8>)>, Error> {
    let row: Option<(Vec<u8>, Vec<u8>)> = connection
        .query_row(
            "SELECT revision, metadata FROM ledger_head WHERE id = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    row.map(|(revision, metadata)| {
        let revision = revision
            .try_into()
            .map_err(|_| Error::InvalidFormat("invalid revision length"))?;
        Ok((u64::from_be_bytes(revision), metadata))
    })
    .transpose()
}

impl Store for SqliteStore {
    fn read(&mut self) -> Result<Option<Checkpoint>, Error> {
        let transaction = self.connection.transaction()?;
        let Some((revision, metadata)) = read_head(&transaction)? else {
            return Ok(None);
        };
        let records = {
            let mut query = transaction.prepare("SELECT key, value FROM ledger_records")?;
            query
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<Result<Records, _>>()?
        };
        transaction.commit()?;
        Ok(Some(Checkpoint {
            revision,
            metadata,
            records,
        }))
    }

    fn read_exact(&mut self, keys: &[&[u8]]) -> Result<Option<Checkpoint>, Error> {
        let tx = self.connection.transaction()?;
        let Some((revision, metadata)) = read_head(&tx)? else {
            return Ok(None);
        };
        let mut records = Records::new();
        {
            let mut get = tx.prepare_cached("SELECT value FROM ledger_records WHERE key=?1")?;
            for &key in keys {
                if let Some(value) = get.query_row([key], |r| r.get(0)).optional()? {
                    records.insert(key.to_vec(), value);
                }
            }
        }
        tx.commit()?;
        Ok(Some(Checkpoint {
            revision,
            metadata,
            records,
        }))
    }

    fn read_selected(
        &mut self,
        namespace: u8,
        keys: &[&[u8]],
    ) -> Result<Option<Checkpoint>, Error> {
        let tx = self.connection.transaction()?;
        let Some((revision, metadata)) = read_head(&tx)? else {
            return Ok(None);
        };
        let lower = [namespace];
        let upper = namespace.checked_add(1).map(|n| vec![n]);
        let mut records = {
            let sql = if upper.is_some() {
                "SELECT key,value FROM ledger_records WHERE key>=?1 AND key<?2"
            } else {
                "SELECT key,value FROM ledger_records WHERE key>=?1 AND ?2 IS NULL"
            };
            let mut stmt = tx.prepare(sql)?;
            stmt.query_map(params![lower.as_slice(), upper], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?
            .collect::<Result<Records, _>>()?
        };
        {
            let mut stmt = tx.prepare("SELECT value FROM ledger_records WHERE key=?1")?;
            for &key in keys {
                if let Some(value) = stmt.query_row([key], |r| r.get(0)).optional()? {
                    records.insert(key.to_vec(), value);
                }
            }
        }
        tx.commit()?;
        Ok(Some(Checkpoint {
            revision,
            metadata,
            records,
        }))
    }

    fn initialize(&mut self, checkpoint: &Checkpoint) -> Result<(), Error> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        check_revision(None, read_head(&transaction)?.map(|(revision, _)| revision))?;
        transaction.execute(
            "INSERT INTO ledger_head (id, revision, metadata) VALUES (1, ?1, ?2)",
            params![
                checkpoint.revision.to_be_bytes().as_slice(),
                checkpoint.metadata
            ],
        )?;
        {
            let mut insert = transaction.prepare("INSERT INTO ledger_records VALUES (?1, ?2)")?;
            for (key, value) in &checkpoint.records {
                insert.execute(params![key, value])?;
            }
        }
        transaction.commit()?;
        Ok(())
    }

    fn commit(
        &mut self,
        expected_revision: u64,
        metadata: &[u8],
        writes: &Writes,
    ) -> Result<u64, Error> {
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        check_revision(
            Some(expected_revision),
            read_head(&transaction)?.map(|(revision, _)| revision),
        )?;
        let revision = expected_revision
            .checked_add(1)
            .ok_or(Error::RevisionOverflow)?;
        {
            let mut put = transaction.prepare(
                "INSERT INTO ledger_records VALUES (?1, ?2)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            )?;
            let mut delete = transaction.prepare("DELETE FROM ledger_records WHERE key = ?1")?;
            for (key, value) in writes {
                match value {
                    Some(value) => put.execute(params![key, value])?,
                    None => delete.execute(params![key])?,
                };
            }
        }
        transaction.execute(
            "UPDATE ledger_head SET revision = ?1, metadata = ?2 WHERE id = 1",
            params![revision.to_be_bytes().as_slice(), metadata],
        )?;
        transaction.commit()?;
        Ok(revision)
    }
}

/// A separate append-only database for co-located ledgers. Use only on a
/// durable, private local volume with SQLite locking. Never delete referenced rows.
pub struct SqliteBlobs(Connection);

impl SqliteBlobs {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        let db = Connection::open(path)?;
        db.busy_timeout(Duration::from_secs(15))?;
        db.pragma_update(None, "synchronous", "FULL")?;
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS immutable_blobs (
            id BLOB PRIMARY KEY CHECK (length(id)=64),
            body BLOB NOT NULL
        ) STRICT, WITHOUT ROWID;",
        )?;
        Ok(Self(db))
    }
}

impl super::BlobStore for SqliteBlobs {
    fn put(&mut self, id: &[u8; 64], bytes: &[u8]) -> Result<(), Error> {
        // Duplicate readers do not acquire an exclusive writer lock.
        let present: Option<bool> = self
            .0
            .query_row(
                "SELECT body=?2 FROM immutable_blobs WHERE id=?1",
                params![id.as_slice(), bytes],
                |row| row.get(0),
            )
            .optional()?;
        if present == Some(true) {
            return Ok(());
        }
        if present.is_none()
            && self.0.execute(
                "INSERT INTO immutable_blobs(id,body) VALUES(?1,?2) ON CONFLICT(id) DO NOTHING",
                params![id.as_slice(), bytes],
            )? == 1
        {
            return Ok(());
        }
        // Another writer may have committed between the lookup and insert.
        if present.is_some() || self.get(id, bytes.len())? != bytes {
            return Err(Error::InvalidFormat("conflicting immutable value"));
        }
        Ok(())
    }
    fn get(&mut self, id: &[u8; 64], length: usize) -> Result<Vec<u8>, Error> {
        self.0
            .query_row(
                "SELECT body FROM immutable_blobs WHERE id=?1 AND length(body)=?2",
                params![
                    id.as_slice(),
                    i64::try_from(length)
                        .map_err(|_| Error::InvalidFormat("invalid blob length"))?
                ],
                |row| row.get(0),
            )
            .optional()?
            .ok_or(Error::InvalidFormat(
                "missing immutable value or wrong length",
            ))
    }
}
