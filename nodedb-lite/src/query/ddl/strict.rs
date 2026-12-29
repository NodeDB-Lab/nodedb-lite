//! DDL handlers for strict document collection operations.

use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::sparse_vector::clear::PreparedSparseClear;
#[cfg(feature = "spatial")]
use crate::engine::spatial::prepared::PreparedSpatialMutation;
#[cfg(feature = "vector")]
use crate::engine::vector::prepared_source::PreparedVectorDrop;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
#[cfg(feature = "spatial")]
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;

use super::engine_meta::collection_meta_deletes;
use super::parser::parse_strict_schema;
use super::strict_retire::StrictRetirement;

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Handle: CREATE COLLECTION <name> (<col_defs>) WITH storage = 'strict'
    pub(in crate::query) async fn handle_create_strict(
        &self,
        sql: &str,
        name: &str,
        bitemporal: bool,
    ) -> Result<QueryResult, LiteError> {
        let schema = parse_strict_schema(sql, bitemporal)?;

        self.strict.create_collection(name, schema).await?;

        // Register the new collection in the query engine.
        self.register_strict_collection(name);
        self.fts_state.commits.snapshots.bump_structural(name);

        Ok(QueryResult {
            columns: vec!["result".into()],
            rows: vec![vec![Value::String(format!(
                "strict collection '{name}' created"
            ))]],
            rows_affected: 0,
            command: None,
        })
    }

    /// Handle: DROP COLLECTION <name> (for strict collections).
    ///
    /// The drop runs under write admission. The rows, the indexes over
    /// them, every vector bucket and R-tree entry of the collection, its
    /// sparse entries with their source rows, and its collection metadata
    /// go in one storage batch. Its text leaves once the batch commits.
    ///
    /// The drop queues nothing for Origin. Origin derives the R-tree entries
    /// of a GEOMETRY column from the rows it holds.
    pub(in crate::query) async fn handle_drop_strict(
        &self,
        name: &str,
    ) -> Result<QueryResult, LiteError> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = self.drop_strict_admitted(guard.permit(), name).await;
        guard.finish(result)?;

        Ok(QueryResult {
            columns: vec!["result".into()],
            rows: vec![vec![Value::String(format!(
                "strict collection '{name}' dropped"
            ))]],
            rows_affected: 0,
            command: None,
        })
    }

    async fn drop_strict_admitted(
        &self,
        permit: &TextMutationPermit,
        name: &str,
    ) -> Result<(), LiteError> {
        #[cfg(feature = "fts")]
        self.fts_state
            .persist_collection_tombstone(&*self.storage, name, permit)
            .await?;
        let mut sparse =
            PreparedSparseClear::prepare(&self.sparse_state, self.storage.as_ref(), &[name])
                .await?;
        let sparse_writes = sparse.take_writes();
        #[cfg(feature = "vector")]
        let vectors = PreparedVectorDrop::prepare(&self.vector_state, name).await?;
        #[cfg(feature = "vector")]
        let has_vector_keys = vectors.has_keys();
        #[cfg(feature = "vector")]
        let (vector_writes, vector_pub, vector_lease) = vectors.into_parts();
        #[cfg(feature = "spatial")]
        let mut spatial = PreparedSpatialMutation::new(
            self.spatial_handles(),
            next_system_ordinal(permit.ordinal_admission()),
        );
        // The removed entries queue no delete: the drop queues nothing.
        #[cfg(feature = "spatial")]
        drop(spatial.drop_collection(self.storage.as_ref(), name).await?);
        #[cfg(feature = "vector")]
        let retirement = StrictRetirement {
            vector_writes,
            vector_pub,
            vector_lease,
            #[cfg(feature = "spatial")]
            spatial,
            sparse,
            sparse_writes,
            metadata: collection_meta_deletes(name),
        };
        #[cfg(not(feature = "vector"))]
        let retirement: StrictRetirement<(), _> = StrictRetirement {
            #[cfg(feature = "spatial")]
            spatial,
            sparse,
            sparse_writes,
            metadata: collection_meta_deletes(name),
            _phantom: std::marker::PhantomData,
        };
        self.commit_strict_retirement(permit, name, retirement)
            .await?;
        #[cfg(feature = "vector")]
        if has_vector_keys {
            PreparedVectorDrop::drain_dropped(&self.vector_state).await?;
        }
        #[cfg(feature = "fts")]
        {
            self.fts_state
                .manager
                .lock()
                .map_err(|_| LiteError::LockPoisoned)?
                .drop_collection(name)
        }
        #[cfg(not(feature = "fts"))]
        {
            Ok(())
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "strict_history_tests.rs"]
mod strict_history_tests;
