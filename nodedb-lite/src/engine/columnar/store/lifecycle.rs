// SPDX-License-Identifier: Apache-2.0

//! Collection restoration and engine lock access.

use super::persist;
use super::state::{CollectionMap, CollectionState, ColumnarEngine, SegmentList};
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;
#[cfg(not(target_arch = "wasm32"))]
use crate::sync::outbound::columnar::ColumnarOutbound;
#[cfg(not(target_arch = "wasm32"))]
use crate::sync::outbound::timeseries::TimeseriesOutbound;
use nodedb_columnar::mutation::MutationEngine;
use nodedb_mem::ScopedMemory;
use nodedb_types::Namespace;
use nodedb_types::columnar::{ColumnarProfile, ColumnarSchema};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

pub(super) const META_COLUMNAR_SCHEMA_PREFIX: &str = "columnar_schema:";
pub(super) const META_COLUMNAR_COLLECTIONS: &[u8] = b"meta:columnar_collections";

impl<S: StorageEngine> ColumnarEngine<S> {
    /// Create a new empty columnar engine.
    #[cfg(test)]
    pub fn new(storage: Arc<S>, memory: ScopedMemory) -> Self {
        Self::new_with_commits(storage, memory, Arc::default())
    }

    pub(crate) fn new_with_commits(
        storage: Arc<S>,
        memory: ScopedMemory,
        commits: Arc<crate::engine::fts::critical::CriticalCommits>,
    ) -> Self {
        Self {
            storage,
            commits,
            collections: Arc::new(RwLock::new(HashMap::new())),
            catalog_preparation: Arc::new(tokio::sync::Mutex::new(())),
            #[cfg(not(target_arch = "wasm32"))]
            outbound: None,
            #[cfg(not(target_arch = "wasm32"))]
            timeseries_outbound: None,
            memory,
        }
    }

    /// Attach a sync outbound queue for plain columnar collections.
    ///
    /// Must be called before any inserts if columnar sync is desired.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn set_outbound(&mut self, outbound: Arc<ColumnarOutbound<S>>) {
        self.outbound = Some(outbound);
    }

    /// Attach a sync outbound queue for timeseries-profile collections.
    ///
    /// When set, inserts into collections with `ColumnarProfile::Timeseries`
    /// are routed here instead of `outbound`, so the transport can send them
    /// as `TimeseriesPush` frames to Origin's timeseries engine.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn set_timeseries_outbound(&mut self, outbound: Arc<TimeseriesOutbound<S>>) {
        self.timeseries_outbound = Some(outbound);
    }

    /// Restore columnar collections from storage on startup.
    #[cfg(test)]
    pub async fn restore(storage: Arc<S>, memory: ScopedMemory) -> Result<Self, LiteError> {
        Self::restore_with_commits(storage, memory, Arc::default()).await
    }

    pub(crate) async fn restore_with_commits(
        storage: Arc<S>,
        memory: ScopedMemory,
        commits: Arc<crate::engine::fts::critical::CriticalCommits>,
    ) -> Result<Self, LiteError> {
        let engine = Self::new_with_commits(Arc::clone(&storage), memory, commits);

        let list_bytes = storage
            .get(Namespace::Meta, META_COLUMNAR_COLLECTIONS)
            .await?;
        let names: Vec<String> = match list_bytes {
            Some(bytes) => zerompk::from_msgpack(&bytes).map_err(|e| LiteError::Storage {
                detail: format!("columnar collection list deserialization: {e}"),
            })?,
            None => Vec::new(),
        };

        let mut loaded: CollectionMap = HashMap::new();
        for name in names {
            let meta_key = format!("{META_COLUMNAR_SCHEMA_PREFIX}{name}");
            #[derive(serde::Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack)]
            struct StoredSchema {
                schema: ColumnarSchema,
                profile: ColumnarProfile,
                #[serde(default)]
                bitemporal: bool,
            }
            let Some(schema_bytes) = storage.get(Namespace::Meta, meta_key.as_bytes()).await?
            else {
                continue;
            };
            let stored = zerompk::from_msgpack::<StoredSchema>(&schema_bytes).map_err(|e| {
                LiteError::Storage {
                    detail: format!("columnar schema of '{name}' does not decode: {e}"),
                }
            })?;
            let list: SegmentList = match storage
                .get(Namespace::Columnar, persist::meta_key(&name).as_bytes())
                .await?
            {
                Some(bytes) => zerompk::from_msgpack(&bytes).map_err(|e| LiteError::Storage {
                    detail: format!("segment list of '{name}' does not decode: {e}"),
                })?,
                None => SegmentList::default(),
            };
            // The engine snapshot holds every row version. A collection that
            // never persisted one holds no rows.
            let mutation = match storage
                .get(Namespace::Columnar, persist::state_key(&name).as_bytes())
                .await?
            {
                Some(bytes) => persist::decode_state(&name, &bytes)?,
                None => MutationEngine::new(name.clone(), stored.schema.clone()),
            };

            loaded.insert(
                name,
                Arc::new(Mutex::new(CollectionState {
                    mutation,
                    preparation: Arc::new(tokio::sync::Mutex::new(())),
                    profile: stored.profile,
                    bitemporal: stored.bitemporal,
                    segments: list.segments,
                    next_blob_id: list.next_blob_id,
                    dirty: false,
                    memtable_epoch: 0,
                })),
            );
        }

        *engine
            .collections
            .write()
            .map_err(|_| LiteError::LockPoisoned)? = loaded;

        // outbound is wired after restore by the caller (NodeDbLite::open_inner).
        Ok(engine)
    }

    // -- Internal helpers --

    pub(in crate::engine::columnar) fn lookup(
        &self,
        name: &str,
    ) -> Result<Arc<Mutex<CollectionState>>, LiteError> {
        self.commits.check_readable()?;
        let guard = self
            .collections
            .read()
            .map_err(|_| LiteError::LockPoisoned)?;
        guard
            .get(name)
            .cloned()
            .ok_or_else(|| LiteError::collection_not_found("columnar", name))
    }

    pub(in crate::engine::columnar) fn lock_state<'a>(
        state: &'a Arc<Mutex<CollectionState>>,
    ) -> Result<std::sync::MutexGuard<'a, CollectionState>, LiteError> {
        state.lock().map_err(|_| LiteError::LockPoisoned)
    }
}
