//! CRUD operations for strict document collections.

use std::collections::HashMap;

use nodedb_strict::arrow_extract::extract_column_to_arrow;
use nodedb_types::Namespace;
use nodedb_types::columnar::SchemaOps;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::runtime::{next_system_ordinal, reserve_system_ordinals};
use crate::storage::engine::{StorageEngine, WriteOp};

use super::engine::{CollectionState, StrictEngine, strict_err_to_lite};
use super::history::{history_key, history_value};

impl<S: StorageEngine> StrictEngine<S> {
    // -- Write path --

    /// Insert a row into a strict collection.
    ///
    /// Validates schema, encodes as Binary Tuple, writes to storage keyed by PK.
    /// Returns an error if the PK already exists.
    ///
    /// For bitemporal collections, also writes an initial history entry so that
    /// the row's birth time is recorded in `Namespace::StrictHistory`.
    pub async fn insert(&self, collection: &str, values: &[Value]) -> Result<(), LiteError> {
        self.insert_rows(collection, std::slice::from_ref(&values.to_vec()))
            .await
    }

    /// Insert rows as [`Self::insert`] does, all or none: a primary key that
    /// exists or repeats within `rows`, or a unique index the rows would
    /// break, refuses every row.
    ///
    /// On a bitemporal collection each row's birth history entry commits
    /// in the same storage batch as the row.
    pub async fn insert_rows(
        &self,
        collection: &str,
        rows: &[Vec<Value>],
    ) -> Result<(), LiteError> {
        let state = self.get_state(collection)?;
        // A bitemporal row's slot 0 takes a system-time ordinal of one run.
        let stamped: Vec<Vec<Value>>;
        let rows: &[Vec<Value>] = if state.schema.bitemporal {
            let first = reserve_system_ordinals(rows.len());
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

    /// Refuse `values` as an insert would when its primary key is stored.
    /// The refusal is the one [`Self::insert`] returns.
    pub(crate) async fn refuse_stored_key(
        &self,
        collection: &str,
        values: &[Value],
    ) -> Result<(), LiteError> {
        let state = self.get_state(collection)?;
        let key = state.storage_key(collection, values)?;
        match self.storage.get(Namespace::Strict, &key).await? {
            Some(_) => Err(duplicate_primary_key(collection)),
            None => Ok(()),
        }
    }

    /// Insert multiple rows atomically, as [`Self::insert_rows`] does. The
    /// batch writes the rows and history entries of one insert per row.
    pub async fn insert_batch(
        &self,
        collection: &str,
        rows: &[Vec<Value>],
    ) -> Result<(), LiteError> {
        self.insert_rows(collection, rows).await
    }

    /// Update a row by PK. Reads the existing tuple, patches the specified
    /// fields, and writes the modified tuple back.
    ///
    /// `updates` maps column names to new values. Columns not in the map
    /// retain their existing values.
    pub async fn update(
        &self,
        collection: &str,
        pk: &Value,
        updates: &HashMap<String, Value>,
    ) -> Result<bool, LiteError> {
        let changed = self
            .update_many(collection, &[(pk.clone(), updates.clone())])
            .await?;
        Ok(changed == 1)
    }

    /// Update rows by PK, each `(pk, updates)` as [`Self::update`] does, in
    /// one storage batch: a unique index the statement would break refuses
    /// every row. Rows that do not exist are skipped. Returns the number of
    /// rows updated.
    pub async fn update_many(
        &self,
        collection: &str,
        changes: &[(Value, HashMap<String, Value>)],
    ) -> Result<u64, LiteError> {
        let state = self.get_state(collection)?;
        let mut ops = Vec::new();
        let mut updated = 0u64;
        let mut destinations = HashMap::<Vec<u8>, Vec<u8>>::new();
        // One ordinal for the statement: it ends each old version and starts
        // each new one.
        let stamp = state.schema.bitemporal.then(next_system_ordinal);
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

    /// Update a row by replacing with complete new values (for CRDT adapter).
    ///
    /// On a bitemporal collection the write ends the old version and starts
    /// the new one at a fresh ordinal, in the row's batch, as
    /// [`Self::update_many`] does.
    pub async fn update_by_values(
        &self,
        collection: &str,
        pk: &Value,
        new_values: &[Value],
    ) -> Result<bool, LiteError> {
        let state = self.get_state(collection)?;
        let key = state.storage_key_from_pk(collection, pk)?;

        let Some(existing) = self.storage.get(Namespace::Strict, &key).await? else {
            return Ok(false);
        };

        super::key_validation::checked_row(&state, collection, &key, &existing)?;
        let stamp = state.schema.bitemporal.then(next_system_ordinal);
        let values = match stamp {
            Some(stamp) => stamp_system_from(new_values, stamp),
            None => new_values.to_vec(),
        };
        let new_tuple = state.encoder.encode(&values).map_err(strict_err_to_lite)?;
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
        let mut ops = Vec::with_capacity(4);
        if let Some(stamp) = stamp {
            let pk_bytes = super::key::key_tail(collection, &key);
            ops.push(self.history_supersession_op(collection, pk_bytes, &existing, stamp)?);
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
        self.commit(collection, ops).await?;
        Ok(true)
    }

    /// Delete a row by PK. Returns true if the row existed.
    ///
    /// For bitemporal collections, the old row's history entry ends at a
    /// fresh system-time ordinal, in the batch that removes the current row.
    /// History rows are retained for audit until an explicit `TemporalPurge`.
    pub async fn delete(&self, collection: &str, pk: &Value) -> Result<bool, LiteError> {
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
                        next_system_ordinal(),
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

    // -- Read path --

    /// Point lookup by PK. Returns the row as a Vec<Value>, or None.
    pub async fn get(&self, collection: &str, pk: &Value) -> Result<Option<Vec<Value>>, LiteError> {
        let state = self.get_state(collection)?;
        let key = state.storage_key_from_pk(collection, pk)?;

        match self.storage.get(Namespace::Strict, &key).await? {
            Some(bytes) => {
                super::key_validation::checked_row(&state, collection, &key, &bytes).map(Some)
            }
            None => Ok(None),
        }
    }

    /// Point lookup with column projection. Only decodes the requested columns.
    pub async fn get_projected(
        &self,
        collection: &str,
        pk: &Value,
        columns: &[&str],
    ) -> Result<Option<Vec<Value>>, LiteError> {
        let state = self.get_state(collection)?;
        let key = state.storage_key_from_pk(collection, pk)?;

        match self.storage.get(Namespace::Strict, &key).await? {
            Some(bytes) => {
                super::key_validation::checked_row(&state, collection, &key, &bytes)?;
                let mut values = Vec::with_capacity(columns.len());
                for col_name in columns {
                    let val = state
                        .decoder
                        .extract_by_name(&bytes, col_name)
                        .map_err(strict_err_to_lite)?;
                    values.push(val);
                }
                Ok(Some(values))
            }
            None => Ok(None),
        }
    }

    /// Scan all rows in a collection. Returns raw tuple bytes for Arrow extraction.
    pub async fn scan_raw(&self, collection: &str) -> Result<Vec<Vec<u8>>, LiteError> {
        let state = self.get_state(collection)?;
        let prefix = super::key::collection_prefix(collection);
        let entries = self.storage.scan_prefix(Namespace::Strict, &prefix).await?;
        entries
            .into_iter()
            .map(|(key, value)| {
                super::key_validation::checked_row(&state, collection, &key, &value)?;
                Ok(value)
            })
            .collect()
    }

    /// Scan all rows and extract a single column into an Arrow array.
    pub async fn scan_column_to_arrow(
        &self,
        collection: &str,
        col_idx: usize,
    ) -> Result<arrow::array::ArrayRef, LiteError> {
        let state = self.get_state(collection)?;
        let tuples = self.scan_raw(collection).await?;
        let refs: Vec<&[u8]> = tuples.iter().map(|t| t.as_slice()).collect();

        extract_column_to_arrow(&state.schema, &state.decoder, &refs, col_idx)
            .map_err(strict_err_to_lite)
    }

    /// Scan all rows and extract multiple columns into Arrow arrays.
    pub async fn scan_columns_to_arrow(
        &self,
        collection: &str,
        col_indices: &[usize],
    ) -> Result<Vec<arrow::array::ArrayRef>, LiteError> {
        let state = self.get_state(collection)?;
        let tuples = self.scan_raw(collection).await?;
        let refs: Vec<&[u8]> = tuples.iter().map(|t| t.as_slice()).collect();

        let mut arrays = Vec::with_capacity(col_indices.len());
        for &idx in col_indices {
            let arr = extract_column_to_arrow(&state.schema, &state.decoder, &refs, idx)
                .map_err(strict_err_to_lite)?;
            arrays.push(arr);
        }
        Ok(arrays)
    }

    /// Scan all rows in a collection and decode each to `Vec<Value>`.
    ///
    /// Returns rows in storage key order. Column order matches the schema
    /// definition order, consistent with `schema().columns`.
    pub async fn list_rows(&self, collection: &str) -> Result<Vec<Vec<Value>>, LiteError> {
        let state = self.get_state(collection)?;
        let raw_tuples = self.scan_raw(collection).await?;
        let mut rows = Vec::with_capacity(raw_tuples.len());
        for bytes in &raw_tuples {
            rows.push(decode_tuple(&state, bytes)?);
        }
        Ok(rows)
    }

    /// Count the number of rows in a collection.
    pub async fn count(&self, collection: &str) -> Result<usize, LiteError> {
        let state = self.get_state(collection)?;
        let prefix = super::key::collection_prefix(collection);
        let entries = self.storage.scan_prefix(Namespace::Strict, &prefix).await?;
        for (key, value) in &entries {
            super::key_validation::checked_row(&state, collection, key, value)?;
        }
        Ok(entries.len())
    }
}

/// The refusal of an insert whose primary key is stored or repeats.
fn duplicate_primary_key(collection: &str) -> LiteError {
    LiteError::BadRequest {
        detail: format!("duplicate primary key in collection '{collection}'"),
    }
}

/// Extract the system-time ordinal from slot 0 of a bitemporal row.
///
/// In a bitemporal strict schema, `__system_from_ms` is always at user-visible
/// index 0 of the `values` slice. The slot holds an ordinal in nanoseconds,
/// as in Origin. Returns 0 if the value is not an integer.
pub(super) fn extract_system_from_values(values: &[Value]) -> i64 {
    match values.first() {
        Some(Value::Integer(ordinal)) => *ordinal,
        _ => 0,
    }
}

/// `values` with slot 0, the system-time column, set to `ordinal`. The
/// engine stamps it: a client never chooses its own system time.
fn stamp_system_from(values: &[Value], ordinal: i64) -> Vec<Value> {
    let mut stamped = values.to_vec();
    if let Some(slot) = stamped.first_mut() {
        *slot = Value::Integer(ordinal);
    }
    stamped
}

/// Decode a stored tuple to values in current schema order. A tuple written
/// under an older schema version is read with that version's columns and
/// padded with NULL for the columns added since.
pub(super) fn decode_tuple(state: &CollectionState, bytes: &[u8]) -> Result<Vec<Value>, LiteError> {
    let tuple_version = state
        .decoder
        .schema_version(bytes)
        .map_err(strict_err_to_lite)?;
    if tuple_version >= state.schema.version {
        return state.decoder.extract_all(bytes).map_err(strict_err_to_lite);
    }
    let old_col_count = state
        .version_column_counts
        .get(&(tuple_version as u16))
        .copied()
        .unwrap_or(state.schema.columns.len());
    let old_schema = nodedb_types::columnar::StrictSchema {
        columns: state.schema.columns[..old_col_count].to_vec(),
        version: tuple_version,
        dropped_columns: Vec::new(),
        bitemporal: state.schema.bitemporal,
    };
    let old_decoder = nodedb_strict::TupleDecoder::new(&old_schema);
    let mut values = old_decoder.extract_all(bytes).map_err(strict_err_to_lite)?;
    values.resize(state.schema.columns.len(), Value::Null);
    Ok(values)
}
