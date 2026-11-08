// SPDX-License-Identifier: Apache-2.0
//! Private collection candidates and owned publication after durable source commits.

use std::sync::{Arc, Mutex};

use nodedb_columnar::mutation::MutationEngine;
use nodedb_types::Value;
#[cfg(not(target_arch = "wasm32"))]
use nodedb_types::columnar::ColumnarProfile;
use tokio::sync::OwnedMutexGuard;

use super::checked_insert::insert_rows;
use super::persist::state_ops;
use super::segments::columnar_err_to_lite;
use super::state::{CollectionState, ColumnarEngine};
use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::source_commit::{OwnedPreparedSource, PreparedSourcePublication};

pub(crate) struct PreparedColumnarMutation {
    pub(in crate::engine::columnar) candidate: CollectionState,
    live: Arc<Mutex<CollectionState>>,
    _lease: Arc<OwnedMutexGuard<()>>,
}

impl<S: StorageEngine> ColumnarEngine<S> {
    pub(in crate::engine::columnar) async fn preparation_lease(
        &self,
        collection: &str,
    ) -> Result<OwnedMutexGuard<()>, LiteError> {
        self.commits.check_available()?;
        let live = self.lookup(collection)?;
        let preparation = Arc::clone(&Self::lock_state(&live)?.preparation);
        let lease = tokio::select! {
            lease = preparation.lock_owned() => lease,
            error = self.commits.unavailable() => return Err(error),
        };
        self.commits.check_available()?;
        if !Arc::ptr_eq(&live, &self.lookup(collection)?) {
            return Err(LiteError::collection_not_found("columnar", collection));
        }
        Ok(lease)
    }

    pub(crate) async fn prepare_mutation(
        &self,
        collection: &str,
    ) -> Result<PreparedColumnarMutation, LiteError> {
        let lease = self.preparation_lease(collection).await?;
        let live = self.lookup(collection)?;
        let candidate = {
            let state = Self::lock_state(&live)?;
            let snapshot = state
                .mutation
                .export_snapshot(&[], &[])
                .map_err(columnar_err_to_lite)?;
            let (mut mutation, _, _) =
                MutationEngine::from_snapshot(snapshot).map_err(columnar_err_to_lite)?;
            mutation
                .memtable_mut()
                .set_flush_threshold(state.mutation.memtable().flush_threshold());
            CollectionState {
                mutation,
                preparation: Arc::clone(&state.preparation),
                profile: state.profile.clone(),
                bitemporal: state.bitemporal,
                segments: state.segments.clone(),
                next_blob_id: state.next_blob_id,
                dirty: false,
                memtable_epoch: state.memtable_epoch,
            }
        };
        Ok(PreparedColumnarMutation {
            candidate,
            live,
            _lease: Arc::new(lease),
        })
    }

    pub(crate) async fn insert_durable_batch(
        &self,
        collection: &str,
        rows: Vec<Vec<Value>>,
        check_duplicates: bool,
        if_absent: bool,
        system_from: Option<i64>,
    ) -> Result<Vec<Vec<Value>>, LiteError> {
        let mut prepared = self.prepare_mutation(collection).await?;
        let written =
            prepared.insert_rows(collection, rows, check_duplicates, if_absent, system_from)?;
        self.commit_prepared(collection, prepared, &written).await?;
        Ok(written)
    }

    pub(crate) async fn commit_prepared(
        &self,
        collection: &str,
        prepared: PreparedColumnarMutation,
        rows: &[Vec<Value>],
    ) -> Result<(), LiteError> {
        self.commit_prepared_with_writes(collection, prepared, rows, Vec::new())
            .await
    }

    pub(super) async fn commit_prepared_with_writes(
        &self,
        collection: &str,
        mut prepared: PreparedColumnarMutation,
        rows: &[Vec<Value>],
        mut extra: Vec<WriteOp>,
    ) -> Result<(), LiteError> {
        let mut writes = state_ops(collection, &prepared.candidate)?;
        writes.append(&mut extra);
        #[cfg(not(target_arch = "wasm32"))]
        let mut queues = Vec::new();
        #[cfg(target_arch = "wasm32")]
        let _ = rows;
        #[cfg(not(target_arch = "wasm32"))]
        if !rows.is_empty() {
            if matches!(
                prepared.candidate.profile,
                ColumnarProfile::Timeseries { .. }
            ) {
                if let Some(queue) = &self.timeseries_outbound {
                    let schema = prepared.candidate.mutation.schema();
                    let descriptor = crate::nodedb::collection::identity::load_descriptor(
                        self.storage.as_ref(),
                        collection,
                    )
                    .await?;
                    let private = descriptor.as_ref().and_then(|descriptor| {
                        crate::nodedb::collection::identity::private_storage_index(
                            descriptor, schema,
                        )
                    });
                    let names = schema
                        .columns
                        .iter()
                        .enumerate()
                        .filter(|(index, _)| Some(*index) != private)
                        .map(|(_, column)| column.name.clone())
                        .collect();
                    let public_rows = rows
                        .iter()
                        .map(|row| {
                            row.iter()
                                .enumerate()
                                .filter(|(index, _)| Some(*index) != private)
                                .map(|(_, value)| value.clone())
                                .collect()
                        })
                        .collect();
                    queues.push(queue.prepare_rows(collection, names, public_rows).await?);
                }
            } else if let Some(queue) = &self.outbound {
                let schema_bytes = zerompk::to_msgpack_vec(prepared.candidate.mutation.schema())
                    .map_err(|error| LiteError::Serialization {
                        detail: format!("encode columnar schema of '{collection}': {error}"),
                    })?;
                queues.push(
                    queue
                        .prepare_rows(collection, rows.to_vec(), schema_bytes)
                        .await?,
                );
            }
        }
        prepared.candidate.dirty = false;
        OwnedPreparedSource {
            storage: Arc::clone(&self.storage),
            registry: Arc::clone(&self.commits),
            writes,
            publication: prepared,
            #[cfg(not(target_arch = "wasm32"))]
            queues,
            guards: Vec::new(),
        }
        .execute()
        .await
    }
}

impl PreparedColumnarMutation {
    pub(crate) fn retain_lease(&self) -> Arc<OwnedMutexGuard<()>> {
        Arc::clone(&self._lease)
    }

    pub(crate) fn source_writes(&self, collection: &str) -> Result<Vec<WriteOp>, LiteError> {
        state_ops(collection, &self.candidate)
    }

    pub(crate) fn insert_rows(
        &mut self,
        collection: &str,
        rows: Vec<Vec<Value>>,
        check_duplicates: bool,
        if_absent: bool,
        system_from: Option<i64>,
    ) -> Result<Vec<Vec<Value>>, LiteError> {
        insert_rows(
            &mut self.candidate,
            collection,
            rows,
            check_duplicates,
            if_absent,
            system_from,
        )
    }
}

impl PreparedSourcePublication for PreparedColumnarMutation {
    fn publish(mut self) {
        self.candidate.dirty = false;
        let mut live = match self.live.lock() {
            Ok(live) => live,
            Err(poisoned) => poisoned.into_inner(),
        };
        *live = self.candidate;
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}
