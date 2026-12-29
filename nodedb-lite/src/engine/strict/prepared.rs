// SPDX-License-Identifier: Apache-2.0

//! Exact strict-row candidates for one admitted collection statement.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_types::columnar::StrictSchema;
use nodedb_types::columnar::schema::is_reserved_bitemporal_column;
use nodedb_types::{Namespace, Value};

#[cfg(feature = "fts")]
use crate::engine::fts::manager::TextStamp;
use crate::engine::fts::ordinal_admission::OrdinalAdmission;
use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};

use super::crud::{decode_tuple, extract_system_from_values};
use super::engine::{CollectionState, StrictEngine, strict_err_to_lite};
use super::history::{history_key, history_value};
use super::key::StrictKey;

#[derive(Clone, Copy)]
pub(crate) enum StrictPutMode {
    Replace,
    Insert { if_absent: bool },
    Update,
}

/// Actual encoded row projections retained before source storage handoff.
#[derive(Clone)]
pub(crate) struct StrictRowChange {
    pub(crate) storage_id: String,
    pub(crate) document_id: String,
    pub(crate) before: Option<Value>,
    pub(crate) after: Option<Value>,
}

/// Source bytes remain private until the statement's shared source commit.
pub(crate) struct PreparedStrictUnit<S: StorageEngine> {
    engine: Arc<StrictEngine<S>>,
    collection: String,
    state: Arc<CollectionState>,
    pending: HashMap<Vec<u8>, Option<Vec<u8>>>,
    writes: Vec<WriteOp>,
    changes: Vec<StrictRowChange>,
    ordinal: i64,
}

/// The staged rows of a [`PreparedStrictUnit`], held apart from its engine.
///
/// A transaction block keeps one per strict collection between its
/// statements. Each statement resumes it with the engine and extends it.
#[derive(Clone)]
pub(crate) struct StrictCandidate {
    pub(super) collection: String,
    pub(super) state: Arc<CollectionState>,
    /// Every storage key the candidate read or wrote, with its candidate tuple.
    pub(super) pending: HashMap<Vec<u8>, Option<Vec<u8>>>,
    writes: Vec<WriteOp>,
    /// Every row change the candidate staged, in staging order.
    pub(super) changes: Vec<StrictRowChange>,
    ordinal: i64,
}

impl<S: StorageEngine> PreparedStrictUnit<S> {
    /// The staged rows, apart from the engine.
    pub(crate) fn into_candidate(self) -> StrictCandidate {
        let Self {
            engine: _,
            collection,
            state,
            pending,
            writes,
            changes,
            ordinal,
        } = self;
        StrictCandidate {
            collection,
            state,
            pending,
            writes,
            changes,
            ordinal,
        }
    }

    /// Continue `candidate` on `engine`, the engine that began it.
    pub(crate) fn resume(engine: Arc<StrictEngine<S>>, candidate: StrictCandidate) -> Self {
        let StrictCandidate {
            collection,
            state,
            pending,
            writes,
            changes,
            ordinal,
        } = candidate;
        Self {
            engine,
            collection,
            state,
            pending,
            writes,
            changes,
            ordinal,
        }
    }

    /// Begin a candidate of `collection`. The candidate draws its system-time
    /// ordinal under `admission`. A bitemporal collection versions its
    /// history there. Every collection stamps its derived text there.
    pub(crate) fn begin(
        engine: Arc<StrictEngine<S>>,
        admission: OrdinalAdmission<'_>,
        collection: &str,
    ) -> Result<Self, LiteError> {
        let state = engine.get_state(collection)?;
        let ordinal = crate::runtime::next_system_ordinal(admission);
        Ok(Self {
            engine,
            collection: collection.to_owned(),
            state,
            pending: HashMap::new(),
            writes: Vec::new(),
            changes: Vec::new(),
            ordinal,
        })
    }

    pub(crate) fn collection(&self) -> &str {
        &self.collection
    }

    pub(crate) fn schema(&self) -> &StrictSchema {
        &self.state.schema
    }

    pub(crate) fn changes(&self) -> &[StrictRowChange] {
        &self.changes
    }

    pub(crate) fn ordinal(&self) -> i64 {
        self.ordinal
    }

    /// The stamp of the candidate's derived text. Only a bitemporal
    /// collection keeps the ended text, as its row history keeps the rows.
    #[cfg(feature = "fts")]
    pub(crate) fn text_stamp(&self) -> TextStamp {
        TextStamp::new(self.ordinal, self.state.schema.bitemporal)
    }

    pub(crate) fn check_owner(
        &self,
        engine: &Arc<StrictEngine<S>>,
        storage: &Arc<S>,
        indexes: &Arc<crate::index::IndexCatalog>,
    ) -> Result<(), LiteError> {
        if !Arc::ptr_eq(&self.engine, engine)
            || !Arc::ptr_eq(&self.engine.storage, storage)
            || !self
                .engine
                .indexes
                .get()
                .is_some_and(|owner| Arc::ptr_eq(owner, indexes))
        {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "strict candidate '{}' belongs to another query engine",
                    self.collection
                ),
            });
        }
        if !Arc::ptr_eq(&self.state, &self.engine.get_state(&self.collection)?) {
            return Err(LiteError::RetryableRefusal {
                detail: format!(
                    "strict schema '{}' changed during preparation; retry the statement",
                    self.collection
                ),
            });
        }
        Ok(())
    }

    pub(crate) fn take_writes(&mut self) -> Vec<WriteOp> {
        std::mem::take(&mut self.writes)
    }

    pub(crate) async fn read(&mut self, pk: &StrictKey) -> Result<Option<Vec<Value>>, LiteError> {
        let key = self.key_for_pk(pk)?;
        self.read_key(&key)
            .await?
            .map(|bytes| decode_tuple(&self.state, &bytes))
            .transpose()
    }

    pub(crate) async fn put(
        &mut self,
        values: &[Value],
        mode: StrictPutMode,
    ) -> Result<Option<StrictRowChange>, LiteError> {
        self.check_key_cells(values)?;
        let key = self.state.storage_key(&self.collection, values)?;
        let previous = self.read_key(&key).await?;
        match (mode, previous.is_some()) {
            (StrictPutMode::Insert { if_absent: true }, true) | (StrictPutMode::Update, false) => {
                return Ok(None);
            }
            (StrictPutMode::Insert { if_absent: false }, true) => {
                return Err(LiteError::UniqueViolation {
                    collection: self.collection.clone(),
                    detail: "duplicate primary key".into(),
                });
            }
            (StrictPutMode::Replace, _)
            | (StrictPutMode::Insert { .. }, false)
            | (StrictPutMode::Update, true) => {}
        }
        let mut values = values.to_vec();
        let ordinal = self.ordinal;
        if self.state.schema.bitemporal {
            let slot = values.first_mut().ok_or_else(|| LiteError::Corrupted {
                detail: format!(
                    "strict collection '{}' omits its system-time cell",
                    self.collection
                ),
            })?;
            *slot = Value::Integer(ordinal);
        }
        let tuple = self
            .state
            .encoder
            .encode(&values)
            .map_err(strict_err_to_lite)?;
        let actual = decode_tuple(&self.state, &tuple)?;
        let before = previous
            .as_deref()
            .map(|bytes| {
                decode_tuple(&self.state, bytes)
                    .map(|values| public_row(&self.state.schema, &values))
            })
            .transpose()?;
        if self.state.schema.bitemporal {
            if let Some(previous) = &previous {
                self.end_history(&key, previous, ordinal)?;
            }
            self.writes.push(WriteOp::Put {
                ns: Namespace::StrictHistory,
                key: history_key(&self.collection, ordinal, self.key_suffix(&key)?),
                value: history_value(&tuple, i64::MAX),
            });
        }
        let storage_id = crate::index::key::doc_id_of_key(self.key_suffix(&key)?);
        self.writes.push(WriteOp::Put {
            ns: Namespace::Strict,
            key: key.clone(),
            value: tuple.clone(),
        });
        self.pending.insert(key, Some(tuple));
        let change = StrictRowChange {
            storage_id,
            document_id: self.state.key_from_row(&actual)?.storage_id()?,
            before,
            after: Some(public_row(&self.state.schema, &actual)),
        };
        self.changes.push(change.clone());
        Ok(Some(change))
    }

    pub(crate) async fn delete(
        &mut self,
        pk: &StrictKey,
    ) -> Result<Option<StrictRowChange>, LiteError> {
        let key = self.key_for_pk(pk)?;
        let Some(previous) = self.read_key(&key).await? else {
            return Ok(None);
        };
        self.delete_stored(key, &previous).map(Some)
    }

    /// Stage the erasure of row `pk` and of every stored history version of it.
    ///
    /// No history version ends the row. Returns the removed row's change,
    /// `None` when no current row exists, and the count of versions removed.
    pub(crate) async fn purge(
        &mut self,
        pk: &StrictKey,
    ) -> Result<(Option<StrictRowChange>, u64), LiteError> {
        let key = self.key_for_pk(pk)?;
        let suffix = self.key_suffix(&key)?.to_vec();
        let removed = match self.read_key(&key).await? {
            Some(previous) => {
                let values = decode_tuple(&self.state, &previous)?;
                let change = StrictRowChange {
                    storage_id: crate::index::key::doc_id_of_key(&suffix),
                    document_id: self.state.key_from_row(&values)?.storage_id()?,
                    before: Some(public_row(&self.state.schema, &values)),
                    after: None,
                };
                self.writes.push(WriteOp::Delete {
                    ns: Namespace::Strict,
                    key: key.clone(),
                });
                self.pending.insert(key, None);
                self.changes.push(change.clone());
                Some(change)
            }
            None => None,
        };
        let versions = self
            .engine
            .history_keys_of(&self.collection, &suffix)
            .await?;
        let count = u64::try_from(versions.len()).unwrap_or(u64::MAX);
        self.writes
            .extend(versions.into_iter().map(|key| WriteOp::Delete {
                ns: Namespace::StrictHistory,
                key,
            }));
        Ok((removed, count))
    }

    /// Stage the delete of every stored row of the collection, as [`Self::delete`] stages one.
    ///
    /// Call before any other change of this unit.
    pub(crate) async fn delete_all(&mut self) -> Result<(), LiteError> {
        let prefix = super::key::collection_prefix(&self.collection);
        let rows = self
            .engine
            .storage
            .scan_prefix(Namespace::Strict, &prefix)
            .await?;
        for (key, previous) in rows {
            super::key_validation::checked_row(&self.state, &self.collection, &key, &previous)?;
            self.delete_stored(key, &previous)?;
        }
        Ok(())
    }

    /// Stage the delete of every current row of this unit: each stored row
    /// it did not delete, and each row it staged.
    pub(crate) async fn delete_current(&mut self) -> Result<(), LiteError> {
        let prefix = super::key::collection_prefix(&self.collection);
        let mut keys: std::collections::BTreeSet<Vec<u8>> = self
            .engine
            .storage
            .scan_prefix(Namespace::Strict, &prefix)
            .await?
            .into_iter()
            .map(|(key, _)| key)
            .collect();
        keys.extend(
            self.pending
                .iter()
                .filter(|(_, row)| row.is_some())
                .map(|(key, _)| key.clone()),
        );
        for key in keys {
            if let Some(previous) = self.read_key(&key).await? {
                self.delete_stored(key, &previous)?;
            }
        }
        Ok(())
    }

    fn delete_stored(
        &mut self,
        key: Vec<u8>,
        previous: &[u8],
    ) -> Result<StrictRowChange, LiteError> {
        let values = decode_tuple(&self.state, previous)?;
        let ordinal = self.ordinal;
        if self.state.schema.bitemporal {
            self.end_history(&key, previous, ordinal)?;
        }
        let change = StrictRowChange {
            storage_id: crate::index::key::doc_id_of_key(self.key_suffix(&key)?),
            document_id: self.state.key_from_row(&values)?.storage_id()?,
            before: Some(public_row(&self.state.schema, &values)),
            after: None,
        };
        self.writes.push(WriteOp::Delete {
            ns: Namespace::Strict,
            key: key.clone(),
        });
        self.pending.insert(key, None);
        self.changes.push(change.clone());
        Ok(change)
    }

    async fn read_key(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
        if let Some(row) = self.pending.get(key) {
            return Ok(row.clone());
        }
        let row = self.engine.storage.get(Namespace::Strict, key).await?;
        if let Some(bytes) = &row {
            super::key_validation::checked_row(&self.state, &self.collection, key, bytes)?;
        }
        self.pending.insert(key.to_vec(), row.clone());
        Ok(row)
    }

    pub(crate) fn key_from_value(&self, key: &Value) -> Result<StrictKey, LiteError> {
        self.state.key_from_value(key)
    }

    pub(crate) fn key_from_row(&self, row: &[Value]) -> Result<StrictKey, LiteError> {
        self.state.key_from_row(row)
    }

    fn key_for_pk(&self, pk: &StrictKey) -> Result<Vec<u8>, LiteError> {
        self.state.storage_key_for_key(&self.collection, pk)
    }

    fn check_key_cells(&self, values: &[Value]) -> Result<(), LiteError> {
        if values.len() != self.state.schema.columns.len() {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "strict row for '{}' has {} cells, expected {}",
                    self.collection,
                    values.len(),
                    self.state.schema.columns.len()
                ),
            });
        }
        for index in &self.state.pk_indices {
            let column = &self.state.schema.columns[*index];
            let value = &values[*index];
            if matches!(value, Value::Null) || !column.column_type.accepts(value) {
                return Err(LiteError::BadRequest {
                    detail: format!(
                        "primary-key column '{}' in '{}' does not match {}",
                        column.name, self.collection, column.column_type
                    ),
                });
            }
        }
        Ok(())
    }

    fn key_suffix<'a>(&self, key: &'a [u8]) -> Result<&'a [u8], LiteError> {
        key.strip_prefix(super::key::collection_prefix(&self.collection).as_slice())
            .ok_or_else(|| LiteError::Corrupted {
                detail: format!(
                    "strict key does not belong to '{}': {key:?}",
                    self.collection
                ),
            })
    }

    fn end_history(&mut self, key: &[u8], previous: &[u8], ordinal: i64) -> Result<(), LiteError> {
        let old_values = decode_tuple(&self.state, previous)?;
        self.writes.push(WriteOp::Put {
            ns: Namespace::StrictHistory,
            key: history_key(
                &self.collection,
                extract_system_from_values(&old_values),
                self.key_suffix(key)?,
            ),
            value: history_value(previous, ordinal),
        });
        Ok(())
    }
}

pub(crate) fn public_row(schema: &StrictSchema, values: &[Value]) -> Value {
    Value::Object(
        schema
            .columns
            .iter()
            .zip(values)
            .filter(|(column, _)| !is_reserved_bitemporal_column(&column.name))
            .map(|(column, value)| (column.name.clone(), value.clone()))
            .collect(),
    )
}
