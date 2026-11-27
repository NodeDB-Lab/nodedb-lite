//! Direct strict writes that bypass the prepared unit. Unit tests use them
//! to set up rows and history.

use std::collections::HashMap;

use nodedb_types::Namespace;
use nodedb_types::columnar::SchemaOps;
use nodedb_types::value::Value;

use crate::engine::fts::ordinal_admission::OrdinalAdmission;
use crate::error::LiteError;
use crate::runtime::next_system_ordinal;
use crate::storage::engine::{StorageEngine, WriteOp};

use super::crud::{duplicate_primary_key, stamp_system_from};
use super::engine::{StrictEngine, strict_err_to_lite};
use super::history::{history_key, history_value};

impl<S: StorageEngine> StrictEngine<S> {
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
