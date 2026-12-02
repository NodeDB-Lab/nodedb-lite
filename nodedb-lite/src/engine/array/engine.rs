//! `ArrayEngineState` — the embedded ND sparse array engine for NodeDB-Lite.
//!
//! Separates in-memory state from storage access. The state struct is not
//! generic over the storage backend; instead, callers pass `&Arc<S>` to each
//! operation that requires storage I/O. This allows `ArrayEngineState` to be
//! stored in a `tokio::sync::Mutex` inside `NodeDbLite<S: StorageEngine>`
//! without requiring any synchronous storage trait.
//!
//! The read paths (`read_coord`, `slice`, `surrogate_bitmap_scan`) live in
//! `engine::array::read`. Surrogate binding lives in `engine::array::surrogates`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use nodedb_array::schema::ArraySchema;
use nodedb_array::types::coord::value::CoordValue;

use crate::engine::array::catalog::{ArrayCatalog, ArrayCatalogEntry, hash_schema};
use crate::engine::array::manifest::{ArrayManifest, SegmentRef, load_manifest, save_manifest};
use crate::engine::array::memtable::{ArrayMemtable, PutCellArgs, encode_coord};
use crate::engine::array::published::ArrayPublished;
use crate::engine::array::segments::write_segment;
use crate::engine::array::surrogates::{
    CellBindings, FIRST_SURROGATE, hwm_op, load_hwm, next_after_load,
};
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::storage::engine::StorageEngine;
use crate::storage::snapshot::SnapshotCore;

const DEFAULT_FLUSH_THRESHOLD: usize = 4096;

/// Per-array runtime state.
#[derive(Clone)]
pub(crate) struct ArrayState {
    pub schema: ArraySchema,
    pub schema_hash: u64,
    pub manifest: ArrayManifest,
    pub memtable: ArrayMemtable,
    pub audit_retain_ms: Option<i64>,
    /// Coordinate-to-surrogate bindings of this array.
    pub(crate) bindings: CellBindings,
}

/// One cell write passed to `ArrayEngineState::put_cell`.
pub struct CellWrite {
    pub coord: Vec<CoordValue>,
    pub attrs: Vec<nodedb_array::types::cell_value::value::CellValue>,
    pub system_from_ms: i64,
    pub valid_from_ms: i64,
    pub valid_until_ms: i64,
}

/// Storage-agnostic in-memory state for the array engine.
///
/// All operations that touch persistent storage take an explicit `storage`
/// parameter so this struct can be stored in `tokio::sync::Mutex<ArrayEngineState>`
/// inside `NodeDbLite<S: StorageEngine>` without requiring any synchronous storage
/// trait bound.
pub struct ArrayEngineState {
    pub(crate) arrays: HashMap<String, Arc<ArrayState>>,
    published: Arc<Mutex<Arc<ArrayPublished>>>,
    snapshots: Option<Arc<SnapshotCore>>,
    flush_threshold: usize,
    /// Next free surrogate. One counter covers every array, so a surrogate
    /// names one cell across the database.
    next_surrogate: u32,
}

impl Default for ArrayEngineState {
    fn default() -> Self {
        Self {
            arrays: HashMap::new(),
            published: Arc::new(Mutex::new(Arc::new(ArrayPublished::default()))),
            snapshots: None,
            flush_threshold: DEFAULT_FLUSH_THRESHOLD,
            next_surrogate: FIRST_SURROGATE,
        }
    }
}

impl ArrayEngineState {
    pub fn new() -> Self {
        Self::default()
    }

    /// Handle to the published array directory for `SnapshotCore` capture.
    pub(crate) fn published_handle(&self) -> Arc<Mutex<Arc<ArrayPublished>>> {
        Arc::clone(&self.published)
    }

    /// Wire the store's snapshot core so structural changes invalidate older pins
    /// and retention purges respect open pin horizons.
    pub(crate) fn set_snapshots(&mut self, snapshots: &Arc<SnapshotCore>) {
        self.snapshots = Some(Arc::clone(snapshots));
    }

    pub(crate) fn snapshots_ref(&self) -> Option<&Arc<SnapshotCore>> {
        self.snapshots.as_ref()
    }

    pub(crate) fn bump_structural(&self, name: &str) {
        if let Some(snapshots) = &self.snapshots {
            snapshots.bump_structural(name);
        }
    }

    fn detach_for_unpinned_write(&self, name: &str) {
        let mut guard = self.published.lock_or_recover();
        if let Some(inner) = Arc::get_mut(&mut *guard) {
            inner.remove(name);
        }
    }

    pub(crate) fn sync_published(&self) {
        let next = ArrayPublished::from_map(&self.arrays);
        let old = {
            let mut guard = self.published.lock_or_recover();
            if let Some(inner) = Arc::get_mut(&mut *guard) {
                *inner = next;
                None
            } else {
                Some(std::mem::replace(&mut *guard, Arc::new(next)))
            }
        };
        drop(old);
    }

    /// Mutate array `name` synchronously via CoW (`Arc::make_mut`), zero-copy
    /// when unpinned and cleanly forking when any snapshot pin holds `published`.
    pub(crate) fn mutate_array_sync<R>(
        &mut self,
        name: &str,
        not_found_detail: impl FnOnce() -> String,
        f: impl FnOnce(&mut ArrayState, &mut u32) -> Result<R, LiteError>,
    ) -> Result<R, LiteError> {
        if !self.arrays.contains_key(name) {
            return Err(LiteError::BadRequest {
                detail: not_found_detail(),
            });
        }
        self.detach_for_unpinned_write(name);
        let slot = self
            .arrays
            .get_mut(name)
            .ok_or_else(|| LiteError::Internal {
                detail: format!("array '{name}' disappeared during mutation"),
            })?;
        let result = f(Arc::make_mut(slot), &mut self.next_surrogate);
        self.sync_published();
        result
    }

    /// Restore array engine from persistent storage.
    ///
    /// The next free surrogate passes both the persisted high-water mark and
    /// every loaded binding, so a reopen never reuses a surrogate.
    pub async fn open<S: StorageEngine>(storage: &Arc<S>) -> Result<Self, LiteError> {
        let catalog = ArrayCatalog::open(Arc::clone(storage)).await?;
        let mut arrays = HashMap::new();
        let mut max_bound = 0u32;

        for name in catalog.names().map(|s| s.to_owned()).collect::<Vec<_>>() {
            let entry = catalog
                .get(&name)
                .ok_or_else(|| LiteError::Storage {
                    detail: format!("array catalog entry '{name}' missing after iteration"),
                })?
                .clone();
            let schema = entry.schema()?;
            let manifest = load_manifest(storage, &name).await?;
            let bindings = CellBindings::load(storage, &name).await?;
            max_bound = max_bound.max(bindings.max_bound());
            arrays.insert(
                name,
                Arc::new(ArrayState {
                    schema,
                    schema_hash: entry.schema_hash,
                    manifest,
                    memtable: ArrayMemtable::new(),
                    audit_retain_ms: entry.audit_retain_ms,
                    bindings,
                }),
            );
        }

        let next_surrogate = next_after_load(load_hwm(storage).await?, max_bound)?;
        let published = Arc::new(Mutex::new(Arc::new(ArrayPublished::from_map(&arrays))));
        Ok(Self {
            arrays,
            published,
            snapshots: None,
            flush_threshold: DEFAULT_FLUSH_THRESHOLD,
            next_surrogate,
        })
    }

    /// Create a new array. Returns `Err` if an array named `name` already exists.
    /// `audit_retain_ms` / `minimum_audit_retain_ms` come from
    /// `CREATE ARRAY ... WITH (...)`. They are stored rather than defaulted:
    /// the retention merge in `ops::compact` and the inline purge in
    /// `retention` both read them, so an array created with a retention policy
    /// that was dropped on the way in would keep every tile version while
    /// reporting the policy as set.
    pub async fn create_array<S: StorageEngine>(
        &mut self,
        storage: &Arc<S>,
        name: &str,
        schema: ArraySchema,
        audit_retain_ms: Option<i64>,
        minimum_audit_retain_ms: Option<u64>,
    ) -> Result<(), LiteError> {
        if self.arrays.contains_key(name) {
            return Err(LiteError::BadRequest {
                detail: format!("array '{name}' already exists"),
            });
        }
        // NUL separates the array name from the coordinate in binding keys.
        if name.contains('\0') {
            return Err(LiteError::BadRequest {
                detail: format!("array name {name:?} contains NUL: use a name without NUL"),
            });
        }
        let schema_bytes =
            zerompk::to_msgpack_vec(&schema).map_err(|e| LiteError::Serialization {
                detail: format!("encode schema: {e}"),
            })?;
        let schema_hash = hash_schema(&schema)?;
        let entry = ArrayCatalogEntry {
            name: name.to_owned(),
            schema_bytes,
            schema_hash,
            audit_retain_ms,
            minimum_audit_retain_ms,
        };
        let mut catalog = ArrayCatalog::open(Arc::clone(storage)).await?;
        catalog.insert(entry).await?;
        self.arrays.insert(
            name.to_owned(),
            Arc::new(ArrayState {
                schema,
                schema_hash,
                manifest: ArrayManifest::new(),
                memtable: ArrayMemtable::new(),
                audit_retain_ms,
                bindings: CellBindings::default(),
            }),
        );
        self.sync_published();
        self.bump_structural(name);
        Ok(())
    }

    /// Delete an array and all its data.
    pub async fn delete_array<S: StorageEngine>(
        &mut self,
        storage: &Arc<S>,
        name: &str,
    ) -> Result<(), LiteError> {
        let state = self
            .arrays
            .remove(name)
            .ok_or_else(|| LiteError::BadRequest {
                detail: format!("array '{name}' not found"),
            })?;
        self.sync_published();
        self.bump_structural(name);
        crate::engine::array::manifest::drop_manifest(
            storage,
            name,
            &state.manifest,
            state.bindings.delete_ops(name),
        )
        .await?;
        let mut catalog = ArrayCatalog::open(Arc::clone(storage)).await?;
        catalog.remove(name).await?;
        Ok(())
    }

    /// Write a cell into the array.
    ///
    /// Every put path reaches this function, so it is the one place that binds
    /// a surrogate. The first write of a coordinate takes the next free
    /// surrogate. Later writes, and writes after a delete or erase, reuse it.
    pub async fn put_cell<S: StorageEngine>(
        &mut self,
        storage: &Arc<S>,
        name: &str,
        write: CellWrite,
    ) -> Result<(), LiteError> {
        let CellWrite {
            coord,
            attrs,
            system_from_ms,
            valid_from_ms,
            valid_until_ms,
        } = write;
        let flush_threshold = self.flush_threshold;
        let needs_flush = self.mutate_array_sync(
            name,
            || format!("array '{name}' not found"),
            |state, next_surrogate| {
                // Each attr value has its attr's declared type, so a stored column
                // holds one type plus NULL.
                state
                    .schema
                    .check_cell(&attrs)
                    .map_err(|e| crate::engine::array::errors::array_error("array put", e))?;

                let key = encode_coord(&coord)?;
                let fresh = state.bindings.get(&key).is_none();
                let surrogate = state.bindings.bind(name, key.clone(), next_surrogate)?;

                let put = state.memtable.put_cell(
                    &state.schema,
                    PutCellArgs {
                        coord,
                        attrs,
                        surrogate,
                        system_from_ms,
                        valid_from_ms,
                        valid_until_ms,
                    },
                );
                if let Err(e) = put {
                    if fresh {
                        state.bindings.rollback_new(&key, surrogate, next_surrogate);
                    }
                    return Err(e);
                }
                Ok(state.memtable.stats().cell_count >= flush_threshold)
            },
        )?;

        if needs_flush {
            let name_owned = name.to_owned();
            self.flush_memtable(storage, &name_owned).await?;
        }

        Ok(())
    }

    /// Soft-delete a cell by appending a tombstone version.
    pub fn delete_cell(
        &mut self,
        name: &str,
        coord: Vec<CoordValue>,
        system_from_ms: i64,
    ) -> Result<(), LiteError> {
        self.mutate_array_sync(
            name,
            || format!("array '{name}' not found"),
            |state, _| {
                let schema = state.schema.clone();
                state
                    .memtable
                    .delete_cell(&schema, coord, system_from_ms)
                    .map(|_| ())
            },
        )
    }

    /// GDPR erase a cell — appends the `0xFE` erasure sentinel and immediately
    /// flushes so the sentinel is durably stored on disk.
    pub async fn gdpr_erase_cell<S: StorageEngine>(
        &mut self,
        storage: &Arc<S>,
        name: &str,
        coord: Vec<CoordValue>,
        system_from_ms: i64,
    ) -> Result<(), LiteError> {
        self.mutate_array_sync(
            name,
            || format!("array '{name}' not found"),
            |state, _| {
                let schema = state.schema.clone();
                state.memtable.erase_cell(&schema, coord, system_from_ms)
            },
        )?;
        self.flush_memtable(storage, name).await
    }

    /// Flush pending memtable data to a persistent segment.
    pub async fn flush<S: StorageEngine>(
        &mut self,
        storage: &Arc<S>,
        name: &str,
    ) -> Result<(), LiteError> {
        self.flush_memtable(storage, name).await
    }

    async fn flush_memtable<S: StorageEngine>(
        &mut self,
        storage: &Arc<S>,
        name: &str,
    ) -> Result<(), LiteError> {
        let current = self.arrays.get(name).ok_or_else(|| LiteError::BadRequest {
            detail: format!("array '{name}' not found"),
        })?;

        if current.memtable.is_empty() {
            return Ok(());
        }

        // Stage onto a clone so live and published views remain consistent across
        // storage awaits and concurrent pins keep their pre-flush view intact.
        let mut staged = (**current).clone();
        let schema = staged.schema.clone();
        let schema_hash = staged.schema_hash;
        let tiles = staged.memtable.drain_and_materialise(&schema)?;

        if tiles.is_empty() {
            return Ok(());
        }

        let refs: Vec<_> = tiles.iter().map(|(id, tile)| (*id, tile)).collect();
        let new_id = staged.manifest.next_id;
        staged.manifest.next_id += 1;
        let bytes = write_segment(storage, name, new_id, schema_hash, &refs).await?;
        staged.manifest.segments.push(SegmentRef {
            id: new_id,
            byte_len: bytes.len() as u64,
        });

        // The memtable has no WAL. New bindings and the high-water mark land
        // in one batch after the segment and before the manifest. A crash
        // before this batch loses the cells and their bindings together. A
        // crash between this batch and the manifest leaves bindings with no
        // cell. Those bindings stay valid.
        let mut binding_ops = staged.bindings.dirty_ops(name);
        binding_ops.push(hwm_op(self.next_surrogate));
        storage.batch_write(&binding_ops).await?;
        staged.bindings.mark_clean();

        save_manifest(storage, name, &staged.manifest).await?;

        // Retention compaction (only if configured).
        let mut retention_rewritten = 0usize;
        if let Some(retain_ms) = staged.audit_retain_ms {
            let now_ms = crate::runtime::now_millis_i64();
            retention_rewritten = crate::engine::array::retention::run_retention(
                storage,
                name,
                &mut staged.manifest,
                &schema,
                schema_hash,
                retain_ms,
                now_ms,
                self.snapshots.as_deref(),
            )
            .await?;
        }

        self.arrays.insert(name.to_owned(), Arc::new(staged));
        self.sync_published();
        if retention_rewritten > 0 {
            self.bump_structural(name);
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "engine_tests.rs"]
mod tests;
