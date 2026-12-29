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
#[cfg(feature = "spatial")]
use crate::engine::spatial::prepared::PreparedSpatialMutation;
use crate::engine::strict::forget::ForgetStrictCollection;
#[cfg(feature = "vector")]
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
    #[cfg(feature = "vector")]
    pub(in crate::query) vector_writes: Vec<WriteOp>,
    /// The vector publication, exposed once the batch commits.
    #[cfg(feature = "vector")]
    pub(in crate::query) vector_pub: V,
    /// The vector preparation lease held until commit completes.
    #[cfg(feature = "vector")]
    pub(in crate::query) vector_lease: VectorPreparationLease,
    /// The R-tree entry removals.
    #[cfg(feature = "spatial")]
    pub(in crate::query) spatial: PreparedSpatialMutation,
    /// The sparse change, published once the batch commits.
    pub(in crate::query) sparse: P,
    /// The batch writes of `sparse`.
    pub(in crate::query) sparse_writes: Vec<WriteOp>,
    /// The collection metadata writes.
    pub(in crate::query) metadata: Vec<WriteOp>,
    #[cfg(not(feature = "vector"))]
    pub(in crate::query) _phantom: std::marker::PhantomData<V>,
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
            #[cfg(feature = "vector")]
            mut vector_writes,
            #[cfg(feature = "vector")]
            vector_pub,
            #[cfg(feature = "vector")]
            vector_lease,
            #[cfg(feature = "spatial")]
            mut spatial,
            sparse,
            sparse_writes,
            metadata,
            ..
        } = retirement;
        #[cfg(not(feature = "vector"))]
        let mut vector_writes: Vec<WriteOp> = Vec::new();
        #[cfg(feature = "spatial")]
        {
            let spatial_writes = spatial.take_writes()?;
            vector_writes.extend(spatial_writes);
        }
        vector_writes.extend(sparse_writes);
        vector_writes.extend(metadata);
        let strict = &self.strict;
        #[cfg(all(feature = "vector", feature = "spatial"))]
        let extra = (
            vector_pub,
            (
                spatial,
                (sparse, ForgetStrictCollection::new(&self.strict, name)),
            ),
        );
        #[cfg(all(feature = "vector", not(feature = "spatial")))]
        let extra = (
            vector_pub,
            (sparse, ForgetStrictCollection::new(&self.strict, name)),
        );
        #[cfg(all(not(feature = "vector"), feature = "spatial"))]
        let extra = (
            spatial,
            (sparse, ForgetStrictCollection::new(&self.strict, name)),
        );
        #[cfg(all(not(feature = "vector"), not(feature = "spatial")))]
        let extra = (sparse, ForgetStrictCollection::new(&self.strict, name));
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
                extra,
                Some(Arc::clone(permit.draws())),
            )
            .await;
        #[cfg(feature = "vector")]
        drop(vector_lease);
        dropped?;
        self.remove_schema_version(name);
        self.forget_field_rules(name)
    }
}
