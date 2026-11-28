// SPDX-License-Identifier: Apache-2.0

//! Collection schema creation, alteration, and removal.

use super::lifecycle::{META_COLUMNAR_COLLECTIONS, META_COLUMNAR_SCHEMA_PREFIX};
use super::persist;
use super::segments::{columnar_err_to_lite, remove_segment_bytes};
use super::state::{CollectionMap, CollectionState, ColumnarEngine};
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;
use crate::storage::source_commit::{OwnedPreparedSource, PreparedSourcePublication};
use nodedb_columnar::mutation::MutationEngine;
use nodedb_types::Namespace;
use nodedb_types::columnar::{ColumnarProfile, ColumnarSchema};
use std::sync::{Arc, Mutex, RwLock};
use tokio::sync::OwnedMutexGuard;

#[derive(serde::Serialize, zerompk::ToMessagePack)]
struct StoredSchema<'a> {
    schema: &'a ColumnarSchema,
    profile: &'a ColumnarProfile,
    bitemporal: bool,
}

impl<S: StorageEngine> ColumnarEngine<S> {
    async fn catalog_lease(&self) -> Result<OwnedMutexGuard<()>, LiteError> {
        self.commits.check_writable("columnar ddl")?;
        tokio::select! {
            lease = Arc::clone(&self.catalog_preparation).lock_owned() => {
                self.commits.check_available()?;
                Ok(lease)
            }
            error = self.commits.unavailable() => Err(error),
        }
    }

    /// Create a new columnar collection.
    pub async fn create_collection(
        &self,
        name: &str,
        schema: ColumnarSchema,
        profile: ColumnarProfile,
        bitemporal: bool,
    ) -> Result<(), LiteError> {
        self.create_collection_admitted(name, schema, profile, bitemporal, None)
            .await
    }

    /// [`Self::create_collection`] that commits under `permit`, when one is given.
    pub(crate) async fn create_collection_admitted(
        &self,
        name: &str,
        schema: ColumnarSchema,
        profile: ColumnarProfile,
        bitemporal: bool,
        permit: Option<&TextMutationPermit>,
    ) -> Result<(), LiteError> {
        let schema = super::reserved_cells::with_audit_columns(schema, bitemporal)?;
        self.commits.check_available()?;
        let catalog_lease = Arc::new(self.catalog_lease().await?);
        self.commits.check_available()?;
        // Snapshot existing names + dup check under read lock.
        let mut names: Vec<String> = {
            let guard = self
                .collections
                .read()
                .map_err(|_| LiteError::LockPoisoned)?;
            if guard.contains_key(name) {
                return Err(LiteError::BadRequest {
                    detail: format!("columnar collection '{name}' already exists"),
                });
            }
            guard.keys().cloned().collect()
        };
        names.push(name.to_string());

        // Persist schema + collection list (lock dropped).
        let meta_key = format!("{META_COLUMNAR_SCHEMA_PREFIX}{name}");
        let schema_bytes = zerompk::to_msgpack_vec(&StoredSchema {
            schema: &schema,
            profile: &profile,
            bitemporal,
        })
        .map_err(|e| LiteError::Serialization {
            detail: e.to_string(),
        })?;

        let names_bytes =
            zerompk::to_msgpack_vec(&names).map_err(|e| LiteError::Serialization {
                detail: e.to_string(),
            })?;

        let writes = vec![
            WriteOp::Put {
                ns: Namespace::Meta,
                key: meta_key.into_bytes(),
                value: schema_bytes,
            },
            WriteOp::Put {
                ns: Namespace::Meta,
                key: META_COLUMNAR_COLLECTIONS.to_vec(),
                value: names_bytes,
            },
        ];

        let mutation = MutationEngine::new(name.to_string(), schema);
        let state = CollectionState {
            mutation,
            preparation: Arc::new(tokio::sync::Mutex::new(())),
            profile,
            bitemporal,
            segments: Vec::new(),
            next_blob_id: 1,
            dirty: false,
            memtable_epoch: 0,
        };

        let mut candidate = self
            .collections
            .read()
            .map_err(|_| LiteError::LockPoisoned)?
            .clone();
        candidate.insert(name.to_string(), Arc::new(Mutex::new(state)));
        OwnedPreparedSource {
            storage: Arc::clone(&self.storage),
            registry: Arc::clone(&self.commits),
            writes,
            publication: PreparedCatalog {
                live: Arc::clone(&self.collections),
                candidate,
                _catalog: Arc::clone(&catalog_lease),
                _collection: None,
            },
            #[cfg(not(target_arch = "wasm32"))]
            queues: Vec::new(),
            guards: Vec::new(),
        }
        .execute_under(permit)
        .await
    }

    /// Drop a collection after its durable catalog removal commits.
    pub async fn drop_collection(&self, name: &str) -> Result<(), LiteError> {
        self.drop_collection_admitted(name, None).await
    }

    /// [`Self::drop_collection`] that commits under `permit`, when one is given.
    pub(crate) async fn drop_collection_admitted(
        &self,
        name: &str,
        permit: Option<&TextMutationPermit>,
    ) -> Result<(), LiteError> {
        self.drop_collection_with(name, Vec::new(), (), permit)
            .await
    }

    /// [`Self::drop_collection`] with `extra_writes` in the catalog
    /// removal's batch. `publication` publishes after the catalog once the
    /// batch commits. Under `permit`, the batch holds the caller's write
    /// admission until it resolves and publishes its draws.
    pub(crate) async fn drop_collection_with<P: PreparedSourcePublication>(
        &self,
        name: &str,
        extra_writes: Vec<WriteOp>,
        publication: P,
        permit: Option<&TextMutationPermit>,
    ) -> Result<(), LiteError> {
        let catalog_lease = Arc::new(self.catalog_lease().await?);
        let collection_lease = self.preparation_lease(name).await?;
        let live = self.lookup(name)?;
        let segments = Self::lock_state(&live)?.segments.clone();
        let mut candidate = self
            .collections
            .read()
            .map_err(|_| LiteError::LockPoisoned)?
            .clone();
        candidate.remove(name);
        let names = candidate.keys().cloned().collect::<Vec<_>>();
        let names_bytes =
            zerompk::to_msgpack_vec(&names).map_err(|error| LiteError::Serialization {
                detail: error.to_string(),
            })?;
        let mut writes = vec![
            WriteOp::Delete {
                ns: Namespace::Columnar,
                key: persist::state_key(name).into_bytes(),
            },
            WriteOp::Delete {
                ns: Namespace::Columnar,
                key: persist::meta_key(name).into_bytes(),
            },
            WriteOp::Delete {
                ns: Namespace::Meta,
                key: format!("{META_COLUMNAR_SCHEMA_PREFIX}{name}").into_bytes(),
            },
            WriteOp::Put {
                ns: Namespace::Meta,
                key: META_COLUMNAR_COLLECTIONS.to_vec(),
                value: names_bytes,
            },
        ];
        writes.extend(extra_writes);
        OwnedPreparedSource {
            storage: Arc::clone(&self.storage),
            registry: Arc::clone(&self.commits),
            writes,
            publication: (
                PreparedCatalog {
                    live: Arc::clone(&self.collections),
                    candidate,
                    _catalog: Arc::clone(&catalog_lease),
                    _collection: Some(collection_lease),
                },
                publication,
            ),
            #[cfg(not(target_arch = "wasm32"))]
            queues: Vec::new(),
            guards: Vec::new(),
        }
        .execute_under(permit)
        .await?;
        for segment in segments {
            remove_segment_bytes(self.storage.as_ref(), name, segment.blob_id).await?;
        }
        Ok(())
    }

    /// Add a column to an existing columnar collection.
    pub async fn alter_add_column(
        &self,
        name: &str,
        column: nodedb_types::columnar::ColumnDef,
    ) -> Result<(), LiteError> {
        if !column.nullable && column.default.is_none() {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "ALTER ADD COLUMN '{}': non-nullable column must have a DEFAULT",
                    column.name
                ),
            });
        }

        let mut prepared = self.prepare_mutation(name).await?;

        // Widen the private candidate. Backfill the new column with nulls and retain row versions.
        let (schema, profile, bitemporal) = {
            let s = &mut prepared.candidate;
            if s.mutation
                .schema()
                .columns
                .iter()
                .any(|c| c.name == column.name)
            {
                return Err(LiteError::BadRequest {
                    detail: format!("column '{}' already exists in '{name}'", column.name),
                });
            }
            let mut schema = s.mutation.schema().clone();
            schema.columns.push(column.clone());
            schema.version = schema.version.saturating_add(1);

            s.mutation.memtable_mut().add_column(
                column.name.clone(),
                column.column_type,
                column.nullable,
            );
            let mut snapshot = s
                .mutation
                .export_snapshot(&[], &[])
                .map_err(columnar_err_to_lite)?;
            snapshot.schema = schema.clone();
            let threshold = s.mutation.memtable().flush_threshold();
            let (mut widened, _, _) =
                MutationEngine::from_snapshot(snapshot).map_err(columnar_err_to_lite)?;
            widened.memtable_mut().set_flush_threshold(threshold);
            s.mutation = widened;
            s.memtable_changed();
            (schema, s.profile.clone(), s.bitemporal)
        };

        // Commit the updated schema with the candidate snapshot.
        let meta_key = format!("{META_COLUMNAR_SCHEMA_PREFIX}{name}");
        let schema_bytes = zerompk::to_msgpack_vec(&StoredSchema {
            schema: &schema,
            profile: &profile,
            bitemporal,
        })
        .map_err(|e| LiteError::Serialization {
            detail: e.to_string(),
        })?;

        self.commit_prepared_with_writes(
            name,
            prepared,
            &[],
            vec![WriteOp::Put {
                ns: Namespace::Meta,
                key: meta_key.into_bytes(),
                value: schema_bytes,
            }],
        )
        .await?;

        Ok(())
    }

    /// Get the schema for a collection.
    pub fn schema(&self, name: &str) -> Result<Option<ColumnarSchema>, LiteError> {
        self.commits.check_readable()?;
        let collections = self
            .collections
            .read()
            .map_err(|_| LiteError::LockPoisoned)?;
        let Some(state) = collections.get(name) else {
            return Ok(None);
        };
        let state = Self::lock_state(state)?;
        Ok(Some(state.mutation.schema().clone()))
    }

    /// Get the profile for a collection.
    pub fn profile(&self, name: &str) -> Result<Option<ColumnarProfile>, LiteError> {
        self.commits.check_readable()?;
        let collections = self
            .collections
            .read()
            .map_err(|_| LiteError::LockPoisoned)?;
        let Some(state) = collections.get(name) else {
            return Ok(None);
        };
        let state = Self::lock_state(state)?;
        Ok(Some(state.profile.clone()))
    }

    /// List all columnar collection names.
    pub fn collection_names(&self) -> Result<Vec<String>, LiteError> {
        self.commits.check_readable()?;
        let collections = self
            .collections
            .read()
            .map_err(|_| LiteError::LockPoisoned)?;
        Ok(collections.keys().cloned().collect())
    }
}

struct PreparedCatalog {
    live: Arc<RwLock<CollectionMap>>,
    candidate: CollectionMap,
    _catalog: Arc<OwnedMutexGuard<()>>,
    _collection: Option<OwnedMutexGuard<()>>,
}

impl PreparedSourcePublication for PreparedCatalog {
    /// The replaced catalog and both leases drop after the gate.
    fn expose(self, _commit: CommitId) -> PublishNotes {
        let Self {
            live,
            candidate,
            _catalog: catalog,
            _collection: collection,
        } = self;
        let replaced = {
            let mut live = match live.write() {
                Ok(live) => live,
                Err(poisoned) => poisoned.into_inner(),
            };
            std::mem::replace(&mut *live, candidate)
        };
        let mut notes = PublishNotes::new();
        notes.defer_drop((replaced, catalog, collection));
        notes
    }
    fn abort(self, error: LiteError) -> LiteError {
        error
    }
    fn abandon(self) {}
}
