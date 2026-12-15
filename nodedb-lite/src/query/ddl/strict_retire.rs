// SPDX-License-Identifier: Apache-2.0

//! The one storage batch that retires a strict collection.
//!
//! The batch removes the rows, their history, the schema, every index on
//! the collection, the vector nodes and R-tree entries the caller staged,
//! the sparse change the caller staged, and the collection metadata writes
//! the caller passes. The strict engine forgets the collection, and each
//! live index changes, once the batch commits.

use std::sync::Arc;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::spatial::prepared::PreparedSpatialMutation;
use crate::engine::strict::forget::ForgetStrictCollection;
use crate::engine::vector::prepared_source::VectorPreparationLease;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::source_commit::PreparedSourcePublication;

/// The removals a strict retirement commits beside the rows and indexes.
///
/// Every part is staged under the retirement's permit. Each ordinal a
/// part stamps is drawn right before the retirement commits.
pub(in crate::query) struct StrictRetirement<V, P> {
    /// The vector batch writes.
    pub(in crate::query) vector_writes: Vec<WriteOp>,
    /// The vector publication, exposed once the batch commits.
    pub(in crate::query) vector_pub: V,
    /// The vector preparation lease held until commit completes.
    pub(in crate::query) vector_lease: VectorPreparationLease,
    /// The R-tree entry removals.
    pub(in crate::query) spatial: PreparedSpatialMutation,
    /// The sparse change, published once the batch commits.
    pub(in crate::query) sparse: P,
    /// The batch writes of `sparse`.
    pub(in crate::query) sparse_writes: Vec<WriteOp>,
    /// The collection metadata writes.
    pub(in crate::query) metadata: Vec<WriteOp>,
}

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Retire strict collection `name` with `retirement` in one batch under `permit`.
    ///
    /// The vector lease in `retirement` comes before the index DDL lock, as
    /// every vector source takes it. The batch publishes every ordinal
    /// `permit` drew. A failed batch changes nothing.
    pub(in crate::query) async fn commit_strict_retirement<
        V: PreparedSourcePublication,
        P: PreparedSourcePublication,
    >(
        &self,
        permit: &TextMutationPermit,
        name: &str,
        retirement: StrictRetirement<V, P>,
    ) -> Result<(), LiteError> {
        let StrictRetirement {
            mut vector_writes,
            vector_pub,
            vector_lease,
            mut spatial,
            sparse,
            sparse_writes,
            metadata,
        } = retirement;
        let spatial_writes = spatial.take_writes()?;
        vector_writes.extend(spatial_writes);
        vector_writes.extend(sparse_writes);
        vector_writes.extend(metadata);
        let strict = &self.strict;
        let dropped = self
            .indexes
            .drop_collection_with(
                &*self.storage,
                &self.fts_state.commits,
                name,
                move || async move {
                    let mut ops = strict.drop_ops(name).await?;
                    ops.extend(vector_writes);
                    Ok::<_, LiteError>(ops)
                },
                (
                    vector_pub,
                    (
                        spatial,
                        (sparse, ForgetStrictCollection::new(&self.strict, name)),
                    ),
                ),
                Some(Arc::clone(permit.draws())),
            )
            .await;
        drop(vector_lease);
        dropped?;
        self.remove_schema_version(name);
        self.forget_field_rules(name)
    }
}
