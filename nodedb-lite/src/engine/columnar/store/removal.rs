// SPDX-License-Identifier: Apache-2.0

//! Collection removal.
//!
//! One batch removes a collection from the catalog: its mutation state, its
//! segment metadata, its schema, and its place in the collection list. The
//! same batch removes every entry the collection queued for columnar sync.
//! The live catalog changes once the batch commits. The segment bytes live
//! outside the batch, so they go once the batch is durable.

use std::sync::Arc;

use nodedb_types::Namespace;

use super::lifecycle::{META_COLUMNAR_COLLECTIONS, META_COLUMNAR_SCHEMA_PREFIX};
use super::persist;
use super::schema::PreparedCatalog;
use super::segments::remove_segment_bytes;
use super::state::ColumnarEngine;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::snapshot::StructuralEpochBump;
use crate::storage::source_commit::{OwnedPreparedSource, PreparedSourcePublication};

/// The staged catalog removal of one columnar collection, for a batch the
/// caller commits.
pub(crate) struct PreparedColumnarDrop {
    /// The batch writes of the removal.
    pub(crate) writes: Vec<WriteOp>,
    /// The live catalog change, exposed once the batch commits. It holds the
    /// catalog lease and the collection's preparation lease until then.
    pub(crate) catalog: PreparedCatalog,
    /// The segments whose bytes go once the batch is durable.
    pub(crate) segments: DroppedSegments,
}

/// The segments of a dropped collection.
pub(crate) struct DroppedSegments {
    collection: String,
    blob_ids: Vec<u32>,
}

impl<S: StorageEngine> ColumnarEngine<S> {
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
        let prepared = self.prepare_drop(name).await?;
        self.commit_drop_with(prepared, extra_writes, publication, permit)
            .await
    }

    /// Commit a pre-prepared columnar drop alongside `extra_writes` and
    /// `publication` in one batch under `permit`.
    pub(crate) async fn commit_drop_with<P: PreparedSourcePublication>(
        &self,
        prepared: PreparedColumnarDrop,
        extra_writes: Vec<WriteOp>,
        publication: P,
        permit: Option<&TextMutationPermit>,
    ) -> Result<(), LiteError> {
        let name = prepared.segments.collection.clone();
        let PreparedColumnarDrop {
            mut writes,
            catalog,
            segments,
        } = prepared;
        writes.extend(extra_writes);
        // The collection's queued columnar entries leave in the same batch.
        // The queue lease follows the catalog and preparation leases.
        #[cfg(not(target_arch = "wasm32"))]
        let queues = self.prepare_outbound_discard(&name).await?;
        OwnedPreparedSource {
            storage: Arc::clone(&self.storage),
            registry: Arc::clone(&self.commits),
            writes,
            publication: (catalog, publication),
            #[cfg(not(target_arch = "wasm32"))]
            queues,
            guards: Vec::new(),
        }
        .execute_under(permit)
        .await?;
        self.remove_dropped_segments(segments).await
    }

    /// Stage the catalog removal of `name` for a batch the caller commits.
    ///
    /// Takes the catalog lease, then the collection's preparation lease. The
    /// prepared catalog holds both until it exposes, so no write of the
    /// collection and no other catalog change runs in between.
    pub(crate) async fn prepare_drop(&self, name: &str) -> Result<PreparedColumnarDrop, LiteError> {
        let catalog_lease = Arc::new(self.catalog_lease().await?);
        let collection_lease = self.preparation_lease(name).await?;
        let live = self.lookup(name)?;
        let blob_ids = Self::read_state(&live)?
            .segments
            .iter()
            .map(|segment| segment.blob_id)
            .collect();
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
        let writes = vec![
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
        Ok(PreparedColumnarDrop {
            writes,
            catalog: PreparedCatalog {
                live: Arc::clone(&self.collections),
                candidate,
                _catalog: catalog_lease,
                _collection: Some(collection_lease),
                structural_bump: StructuralEpochBump::new(&self.commits.snapshots, name),
            },
            segments: DroppedSegments {
                collection: name.to_owned(),
                blob_ids,
            },
        })
    }

    /// Remove the bytes of `segments`. Call once the batch that dropped
    /// their collection is durable.
    pub(crate) async fn remove_dropped_segments(
        &self,
        segments: DroppedSegments,
    ) -> Result<(), LiteError> {
        for blob_id in segments.blob_ids {
            remove_segment_bytes(self.storage.as_ref(), &segments.collection, blob_id).await?;
        }
        Ok(())
    }
}
