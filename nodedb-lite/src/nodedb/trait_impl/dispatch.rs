// SPDX-License-Identifier: Apache-2.0

//! The single `impl NodeDb for NodeDbLite<S>` block.
//!
//! Each method delegates to a domain-specific inherent helper defined
//! in a sibling module (`vector`, `graph`, `document`, `sql_lifecycle`).
//! This keeps the trait surface in one place while the implementations
//! stay split by concern.
//!
//! Every method that names a collection refuses a reserved one first, with
//! [`check_user_collection`]. The helpers below it serve internal callers.

#[cfg(feature = "vector")]
use crate::engine::vector::VectorIndexKey;
use std::collections::HashSet;

use async_trait::async_trait;

use nodedb_client::NodeDb;
use nodedb_types::document::Document;
use nodedb_types::dropped_collection::DroppedCollection;
use nodedb_types::error::NodeDbResult;
use nodedb_types::filter::MetadataFilter;
use nodedb_types::result::{QueryResult, SearchResult};
use nodedb_types::text_search::TextSearchParams;
use nodedb_types::value::Value;

use crate::nodedb::NodeDbLite;
use crate::nodedb::collection::check_user_collection;
use crate::storage::engine::StorageEngine;

#[cfg(feature = "vector")]
use super::vector::{INTERNAL_FIELDS_BASE, INTERNAL_FIELDS_NAMED, TraitVectorSearch};

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl<S: StorageEngine> NodeDb for NodeDbLite<S> {
    // ─── Vector Operations ───────────────────────────────────────────

    async fn vector_search(
        &self,
        collection: &str,
        query: &[f32],
        k: usize,
        filter: Option<&MetadataFilter>,
        allowed_ids: Option<&HashSet<String>>,
    ) -> NodeDbResult<Vec<SearchResult>> {
        #[cfg(feature = "vector")]
        {
            check_user_collection(collection)?;
            let index_key = VectorIndexKey::new(collection, "");
            let indexed = self.index_allowed_ids(collection, allowed_ids).await?;
            let mut hits = self
                .vector_search_internal(TraitVectorSearch {
                    index_key: &index_key,
                    collection,
                    query,
                    k,
                    filter,
                    exclude_fields: INTERNAL_FIELDS_BASE,
                    allowed_ids: indexed.as_ref().or(allowed_ids),
                })
                .await?;
            self.publish_hit_ids(collection, &mut hits).await?;
            Ok(hits)
        }
        #[cfg(not(feature = "vector"))]
        {
            let _ = (collection, query, k, filter, allowed_ids);
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "vector",
                feature: "vector",
            }
            .into())
        }
    }

    async fn vector_insert(
        &self,
        collection: &str,
        id: &str,
        embedding: &[f32],
        metadata: Option<Document>,
    ) -> NodeDbResult<()> {
        #[cfg(feature = "vector")]
        {
            check_user_collection(collection)?;
            self.vector_insert_impl(collection, id, embedding, metadata)
                .await
        }
        #[cfg(not(feature = "vector"))]
        {
            let _ = (collection, id, embedding, metadata);
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "vector",
                feature: "vector",
            }
            .into())
        }
    }

    async fn vector_delete(&self, collection: &str, id: &str) -> NodeDbResult<()> {
        #[cfg(feature = "vector")]
        {
            check_user_collection(collection)?;
            self.vector_delete_impl(collection, id).await
        }
        #[cfg(not(feature = "vector"))]
        {
            let _ = (collection, id);
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "vector",
                feature: "vector",
            }
            .into())
        }
    }

    async fn vector_insert_field(
        &self,
        collection: &str,
        field_name: &str,
        id: &str,
        embedding: &[f32],
        metadata: Option<Document>,
    ) -> NodeDbResult<()> {
        #[cfg(feature = "vector")]
        {
            check_user_collection(collection)?;
            self.vector_insert_field_impl(collection, field_name, id, embedding, metadata)
                .await
        }
        #[cfg(not(feature = "vector"))]
        {
            let _ = (collection, field_name, id, embedding, metadata);
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "vector",
                feature: "vector",
            }
            .into())
        }
    }

    async fn vector_search_field(
        &self,
        collection: &str,
        field_name: &str,
        query: &[f32],
        k: usize,
        filter: Option<&MetadataFilter>,
    ) -> NodeDbResult<Vec<SearchResult>> {
        #[cfg(feature = "vector")]
        {
            check_user_collection(collection)?;
            let index_key = VectorIndexKey::new(collection, field_name);
            let mut hits = self
                .vector_search_internal(TraitVectorSearch {
                    index_key: &index_key,
                    collection,
                    query,
                    k,
                    filter,
                    exclude_fields: INTERNAL_FIELDS_NAMED,
                    allowed_ids: None,
                })
                .await?;
            self.publish_hit_ids(collection, &mut hits).await?;
            Ok(hits)
        }
        #[cfg(not(feature = "vector"))]
        {
            let _ = (collection, field_name, query, k, filter);
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "vector",
                feature: "vector",
            }
            .into())
        }
    }

    // ─── CRDT List Operations (Movable List) ───────────────────────────

    async fn list_insert(
        &self,
        collection: &str,
        document_id: &str,
        list_path: &str,
        index: usize,
        fields: &Value,
    ) -> NodeDbResult<()> {
        check_user_collection(collection)?;
        self.list_insert_impl(collection, document_id, list_path, index, fields)
            .await
    }

    async fn list_delete(
        &self,
        collection: &str,
        document_id: &str,
        list_path: &str,
        index: usize,
    ) -> NodeDbResult<()> {
        check_user_collection(collection)?;
        self.list_delete_impl(collection, document_id, list_path, index)
            .await
    }

    async fn list_move(
        &self,
        collection: &str,
        document_id: &str,
        list_path: &str,
        from_index: usize,
        to_index: usize,
    ) -> NodeDbResult<()> {
        check_user_collection(collection)?;
        self.list_move_impl(collection, document_id, list_path, from_index, to_index)
            .await
    }

    // ─── Document Operations ─────────────────────────────────────────

    async fn document_get(&self, collection: &str, id: &str) -> NodeDbResult<Option<Document>> {
        check_user_collection(collection)?;
        self.fts_state.commits.check_readable()?;

        self.document_get_impl(collection, id).await
    }

    async fn document_put(&self, collection: &str, doc: Document) -> NodeDbResult<()> {
        check_user_collection(collection)?;
        self.document_put_impl(collection, doc).await
    }

    async fn document_delete(&self, collection: &str, id: &str) -> NodeDbResult<()> {
        check_user_collection(collection)?;
        self.document_delete_impl(collection, id).await
    }

    async fn document_put_with_vector(
        &self,
        doc_collection: &str,
        doc: Document,
        vector_collection: &str,
        id: &str,
        embedding: &[f32],
    ) -> NodeDbResult<()> {
        #[cfg(feature = "vector")]
        {
            check_user_collection(doc_collection)?;
            check_user_collection(vector_collection)?;
            self.document_put_with_vector_impl(
                doc_collection,
                doc,
                vector_collection,
                id,
                embedding,
            )
            .await
        }
        #[cfg(not(feature = "vector"))]
        {
            let _ = (doc_collection, doc, vector_collection, id, embedding);
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "vector",
                feature: "vector",
            }
            .into())
        }
    }

    async fn document_get_as_of(
        &self,
        collection: &str,
        id: &str,
        as_of_ms: Option<i64>,
        valid_time_ms: Option<i64>,
    ) -> NodeDbResult<Option<Document>> {
        check_user_collection(collection)?;
        self.fts_state.commits.check_readable()?;

        self.document_get_as_of_impl(collection, id, as_of_ms, valid_time_ms)
            .await
    }

    async fn document_put_with_valid_time(
        &self,
        collection: &str,
        doc: Document,
        valid_from_ms: Option<i64>,
        valid_until_ms: Option<i64>,
    ) -> NodeDbResult<()> {
        check_user_collection(collection)?;
        self.document_put_with_valid_time_impl(collection, doc, valid_from_ms, valid_until_ms)
            .await
    }

    async fn document_get_with_version(
        &self,
        collection: &str,
        id: &str,
    ) -> NodeDbResult<Option<(Document, u64)>> {
        check_user_collection(collection)?;
        self.fts_state.commits.check_readable()?;

        self.document_get_with_version_impl(collection, id).await
    }

    async fn document_put_if_version(
        &self,
        collection: &str,
        doc: Document,
        expected_version: u64,
    ) -> NodeDbResult<bool> {
        check_user_collection(collection)?;
        self.document_put_if_version_impl(collection, doc, expected_version)
            .await
    }

    // ─── SQL and Text Search ─────────────────────────────────────────

    async fn execute_sql(&self, query: &str, params: &[Value]) -> NodeDbResult<QueryResult> {
        self.execute_sql_impl(query, params).await
    }

    async fn begin<'a>(&'a self) -> NodeDbResult<Box<dyn nodedb_client::NodeDbTransaction + 'a>> {
        self.begin_impl().await
    }

    async fn text_search(
        &self,
        collection: &str,
        field: &str,
        query: &str,
        top_k: usize,
        params: TextSearchParams,
        allowed_ids: Option<&HashSet<String>>,
    ) -> NodeDbResult<Vec<SearchResult>> {
        check_user_collection(collection)?;
        self.fts_state.commits.check_readable()?;

        self.text_search_impl(collection, field, query, top_k, params, allowed_ids)
            .await
    }

    // ─── Collection Lifecycle ─────────────────────────────────────────

    async fn list_dropped_collections(&self) -> NodeDbResult<Vec<DroppedCollection>> {
        // Lite has no soft-delete or retention layer, so the list is
        // always empty. Routing through `execute_sql` would hit the
        // catalog-shaped query the Origin trait default expects, which
        // Lite's executor does not implement.
        Ok(Vec::new())
    }

    async fn on_collection_purged(
        &self,
        handler: nodedb_client::traits::document::CollectionPurgedHandler,
    ) -> NodeDbResult<()> {
        crate::nodedb::LockExt::lock_or_recover(&self.purge_handlers).push(handler);
        Ok(())
    }

    // ─── Array Bulk Load ──────────────────────────────────────────────

    async fn array_put_cells(
        &self,
        array: &str,
        cells: Vec<nodedb_types::protocol::ArrayCellWrite>,
    ) -> NodeDbResult<u64> {
        #[cfg(all(feature = "array", feature = "sql"))]
        {
            self.array_put_cells_impl(array, cells).await
        }
        #[cfg(not(feature = "array"))]
        {
            let _ = (array, cells);
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "array",
                feature: "array",
            }
            .into())
        }
        #[cfg(all(feature = "array", not(feature = "sql")))]
        {
            let _ = (array, cells);
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
    }
}
