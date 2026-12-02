//! Direct strict writes that bypass the prepared unit. Unit tests use them
//! to set up rows and history.

use std::collections::HashMap;

use nodedb_types::Namespace;
use nodedb_types::columnar::SchemaOps;
use nodedb_types::value::Value;

use crate::engine::fts::manager::TextStamp;
use crate::engine::fts::ordinal_admission::OrdinalAdmission;
use crate::engine::index_integration::row_text_fields;
use crate::error::LiteError;
use crate::index::IndexEngine;
use crate::index::durable::RowImage;
use crate::nodedb::lock_ext::LockExt;
use crate::runtime::{next_system_ordinal, reserve_system_ordinals};
use crate::storage::engine::{StorageEngine, WriteOp};

use super::crud::{duplicate_primary_key, extract_system_from_values};
use super::engine::{StrictEngine, strict_err_to_lite};
use super::history::{history_key, history_value};
use super::indexed::row_object;
use super::text_source::decode_text_version;

/// `values` with slot 0, the system-time column, set to `ordinal`. The
/// engine stamps it: a client never chooses its own system time.
fn stamp_system_from(values: &[Value], ordinal: i64) -> Vec<Value> {
    let mut stamped = values.to_vec();
    if let Some(slot) = stamped.first_mut() {
        *slot = Value::Integer(ordinal);
    }
    stamped
}

impl<S: StorageEngine> StrictEngine<S> {
    /// Insert a row into a strict collection.
    ///
    /// Validates schema, encodes as Binary Tuple, writes to storage keyed by PK.
    /// Returns an error if the PK already exists.
    ///
    /// For bitemporal collections, also writes an initial history entry so that
    /// the row's birth time is recorded in `Namespace::StrictHistory`.
    ///
    /// Every write of this engine draws its system-time ordinal under
    /// `admission`.
    pub(crate) async fn insert(
        &self,
        admission: OrdinalAdmission<'_>,
        collection: &str,
        values: &[Value],
    ) -> Result<(), LiteError> {
        self.insert_rows(
            admission,
            collection,
            std::slice::from_ref(&values.to_vec()),
        )
        .await
    }

    /// Insert rows as [`Self::insert`] does, all or none: a primary key that
    /// exists or repeats within `rows`, or a unique index the rows break,
    /// refuses every row.
    ///
    /// On a bitemporal collection each row's birth history entry commits
    /// in the same storage batch as the row.
    pub(crate) async fn insert_rows(
        &self,
        admission: OrdinalAdmission<'_>,
        collection: &str,
        rows: &[Vec<Value>],
    ) -> Result<(), LiteError> {
        let state = self.get_state(collection)?;
        // A bitemporal row's slot 0 takes a system-time ordinal of one run.
        let stamped: Vec<Vec<Value>>;
        let rows: &[Vec<Value>] = if state.schema.bitemporal {
            let first = reserve_system_ordinals(admission, rows.len());
            stamped = rows
                .iter()
                .enumerate()
                .map(|(i, values)| stamp_system_from(values, first.saturating_add(i as i64)))
                .collect();
            &stamped
        } else {
            rows
        };
        let bitemporal = state.schema.bitemporal;
        let mut ops = Vec::with_capacity(if bitemporal {
            rows.len() * 2
        } else {
            rows.len()
        });
        let mut keys: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
        for values in rows {
            let tuple = state.encoder.encode(values).map_err(strict_err_to_lite)?;
            let key = state.storage_key(collection, values)?;
            if !keys.insert(key.clone())
                || self.storage.get(Namespace::Strict, &key).await?.is_some()
            {
                return Err(duplicate_primary_key(collection));
            }
            if bitemporal {
                // Slot 0 holds the row's system-time ordinal. A birth entry
                // ends at i64::MAX while the row is current.
                ops.push(WriteOp::Put {
                    ns: Namespace::StrictHistory,
                    key: history_key(
                        collection,
                        extract_system_from_values(values),
                        super::key::key_tail(collection, &key),
                    ),
                    value: history_value(&tuple, i64::MAX),
                });
            }
            ops.push(WriteOp::Put {
                ns: Namespace::Strict,
                key,
                value: tuple,
            });
        }
        self.commit(collection, ops).await
    }

    /// Commit strict row writes `ops` of `collection` with the index entries
    /// and text mutations they imply.
    pub(crate) async fn commit(
        &self,
        collection: &str,
        ops: Vec<WriteOp>,
    ) -> Result<(), LiteError> {
        let state = self.get_state(collection)?;
        let mut versions = Vec::new();
        if state.schema.bitemporal && self.text.get().is_some() {
            for op in &ops {
                if let WriteOp::Put {
                    ns: Namespace::StrictHistory,
                    value,
                    ..
                } = op
                {
                    versions.push(decode_text_version(&state, collection, value)?);
                }
            }
        }
        // End prior text before starting replacements at the same ordinal.
        versions.sort_by_key(|v| (v.mutation_ordinal(), v.system_to == i64::MAX));
        if !versions.is_empty() {
            crate::engine::fts::checkpoint::persist_checkpoint_incomplete(&*self.storage).await?;
        }
        self.commit_indexed(collection, ops).await?;
        if versions.is_empty() {
            return Ok(());
        }
        let Some(text) = self.text.get() else {
            return Ok(());
        };
        // Storage and index-catalog locks leave before taking the text manager.
        // API and SQL callers hold text mutation admission across this commit.
        let mut manager = text.manager.lock_or_recover();
        for version in versions {
            let id = self.storage_id_for_row(collection, &version.values)?;
            if version.system_to == i64::MAX {
                manager.index_document_fields_at(
                    collection,
                    &id,
                    &row_text_fields(&state.schema.columns, &version.values),
                    TextStamp::kept(version.system_from),
                )?;
            } else {
                manager.remove_document_fields_at(
                    collection,
                    &id,
                    TextStamp::kept(version.system_to),
                )?;
            }
        }
        Ok(())
    }

    /// Commit strict row writes `ops` of `collection` — puts of encoded
    /// tuples and deletes — with the index entries they imply, in one storage
    /// batch. A write a unique index refuses commits nothing.
    async fn commit_indexed(&self, collection: &str, ops: Vec<WriteOp>) -> Result<(), LiteError> {
        let Some(catalog) = self.indexes.get() else {
            return self.storage.batch_write(&ops).await;
        };
        let state = self.get_state(collection)?;
        let mut images = Vec::new();
        for op in &ops {
            let (key, row) = match op {
                WriteOp::Put { ns, key, value } if *ns == Namespace::Strict => {
                    let values =
                        super::key_validation::checked_row(&state, collection, key, value)?;
                    (key, Some(row_object(&state, &values)))
                }
                WriteOp::Delete { ns, key } if *ns == Namespace::Strict => (key, None),
                _ => continue,
            };
            if let Some(doc_id) = Self::doc_id_of(collection, key) {
                images.push(RowImage {
                    collection: collection.to_string(),
                    doc_id,
                    row,
                });
            }
        }
        catalog
            .commit_rows(
                &*self.storage,
                IndexEngine::Strict,
                ops,
                images,
                |coll, id| async move {
                    let state = self.get_state(&coll)?;
                    Ok(self
                        .row_by_doc_id(&coll, &id)
                        .await?
                        .map(|values| row_object(&state, &values)))
                },
            )
            .await
    }

    /// Insert multiple rows atomically, as [`Self::insert_rows`] does. The
    /// batch writes the rows and history entries of one insert per row.
    pub(crate) async fn insert_batch(
        &self,
        admission: OrdinalAdmission<'_>,
        collection: &str,
        rows: &[Vec<Value>],
    ) -> Result<(), LiteError> {
        self.insert_rows(admission, collection, rows).await
    }

    /// Update a row by PK. Reads the existing tuple, patches the specified
    /// fields, and writes the modified tuple back.
    ///
    /// `updates` maps column names to new values. Columns not in the map
    /// retain their existing values.
    pub(crate) async fn update(
        &self,
        admission: OrdinalAdmission<'_>,
        collection: &str,
        pk: &Value,
        updates: &HashMap<String, Value>,
    ) -> Result<bool, LiteError> {
        let changed = self
            .update_many(admission, collection, &[(pk.clone(), updates.clone())])
            .await?;
        Ok(changed == 1)
    }

    /// Update rows by PK, each `(pk, updates)` as [`Self::update`] does, in
    /// one storage batch: a unique index the statement would break refuses
    /// every row. Rows that do not exist are skipped. Returns the number of
    /// rows updated.
    pub(crate) async fn update_many(
        &self,
        admission: OrdinalAdmission<'_>,
        collection: &str,
        changes: &[(Value, HashMap<String, Value>)],
    ) -> Result<u64, LiteError> {
        let state = self.get_state(collection)?;
        let mut ops = Vec::new();
        let mut updated = 0u64;
        let mut destinations = HashMap::<Vec<u8>, Vec<u8>>::new();
        // One ordinal for the statement: it ends each old version and starts
        // each new one.
        let stamp = state
            .schema
            .bitemporal
            .then(|| next_system_ordinal(admission));
        for (pk, updates) in changes {
            let key = state.storage_key_from_pk(collection, pk)?;
            let Some(existing) = self.storage.get(Namespace::Strict, &key).await? else {
                continue;
            };
            let mut values =
                super::key_validation::checked_row(&state, collection, &key, &existing)?;
            for (col_name, new_value) in updates {
                let col_idx =
                    state
                        .schema
                        .column_index(col_name)
                        .ok_or_else(|| LiteError::BadRequest {
                            detail: format!(
                                "unknown column '{col_name}' in collection '{collection}'"
                            ),
                        })?;
                // Validate the new value against the column type.
                if !matches!(new_value, Value::Null)
                    && !state.schema.columns[col_idx].column_type.accepts(new_value)
                {
                    return Err(LiteError::BadRequest {
                        detail: format!(
                            "column '{}': type mismatch",
                            state.schema.columns[col_idx].name
                        ),
                    });
                }
                values[col_idx] = new_value.clone();
            }
            if let Some(stamp) = stamp {
                values = stamp_system_from(&values, stamp);
            }
            let new_tuple = state.encoder.encode(&values).map_err(strict_err_to_lite)?;
            // An update that changes the PK moves the row to its new key.
            let new_key = state.storage_key(collection, &values)?;
            if new_key != key
                && self
                    .storage
                    .get(Namespace::Strict, &new_key)
                    .await?
                    .is_some()
            {
                return Err(duplicate_primary_key(collection));
            }
            if destinations
                .insert(new_key.clone(), key.clone())
                .is_some_and(|previous| previous != key)
            {
                return Err(duplicate_primary_key(collection));
            }
            // A bitemporal update ends the old version and starts the new
            // one at the statement's ordinal, in the row's batch.
            if let Some(stamp) = stamp {
                ops.push(self.history_supersession_op(
                    collection,
                    super::key::key_tail(collection, &key),
                    &existing,
                    stamp,
                )?);
                ops.push(WriteOp::Put {
                    ns: Namespace::StrictHistory,
                    key: history_key(
                        collection,
                        stamp,
                        super::key::key_tail(collection, &new_key),
                    ),
                    value: history_value(&new_tuple, i64::MAX),
                });
            }
            if new_key != key {
                ops.push(WriteOp::Delete {
                    ns: Namespace::Strict,
                    key,
                });
            }
            ops.push(WriteOp::Put {
                ns: Namespace::Strict,
                key: new_key,
                value: new_tuple,
            });
            updated += 1;
        }

        self.commit(collection, ops).await?;
        Ok(updated)
    }

    /// Delete a row by PK. Returns true if the row existed.
    ///
    /// For bitemporal collections, the old row's history entry ends at a
    /// fresh system-time ordinal, in the batch that removes the current row.
    /// History rows are retained for audit until an explicit `TemporalPurge`.
    pub(crate) async fn delete(
        &self,
        admission: OrdinalAdmission<'_>,
        collection: &str,
        pk: &Value,
    ) -> Result<bool, LiteError> {
        let state = self.get_state(collection)?;
        let key = state.storage_key_from_pk(collection, pk)?;

        let existing = self.storage.get(Namespace::Strict, &key).await?;
        match existing {
            None => return Ok(false),
            Some(old_tuple) => {
                super::key_validation::checked_row(&state, collection, &key, &old_tuple)?;
                let mut ops = Vec::with_capacity(2);
                if state.schema.bitemporal {
                    ops.push(self.history_supersession_op(
                        collection,
                        super::key::key_tail(collection, &key),
                        &old_tuple,
                        next_system_ordinal(admission),
                    )?);
                }
                ops.push(WriteOp::Delete {
                    ns: Namespace::Strict,
                    key,
                });
                self.commit(collection, ops).await?;
            }
        }
        Ok(true)
    }
}
