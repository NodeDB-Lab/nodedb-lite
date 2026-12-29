// SPDX-License-Identifier: Apache-2.0

//! The document, vector, text and graph calls of a [`Transaction`].
//!
//! Each call mirrors the [`NodeDb`](nodedb_client::NodeDb) or
//! [`NodeDbGraph`](nodedb_client::NodeDbGraph) call of the same name, and
//! runs inside the block:
//! - a write stages, and the block's COMMIT publishes it with every other
//!   write of the block in one storage batch;
//! - a read sees the block's own writes.
//!
//! An error aborts the block, as an error of a SQL statement does. Each
//! later call then fails with SQLSTATE `25P02` until a rollback. A call that
//! names a reserved collection is such an error.

use std::collections::HashSet;

use nodedb_types::document::Document;
use nodedb_types::error::NodeDbResult;
use nodedb_types::filter::{EdgeFilter, MetadataFilter};
use nodedb_types::graph::Direction;
use nodedb_types::id::{EdgeId, NodeId};
use nodedb_types::protocol::EdgeWrite;
use nodedb_types::result::{SearchResult, SubGraph};
use nodedb_types::text_search::TextSearchParams;

#[cfg(feature = "vector")]
use crate::engine::vector::VectorIndexKey;
use crate::nodedb::Transaction;
use crate::nodedb::collection::check_user_collection;
#[cfg(feature = "graph")]
use crate::nodedb::graph_edges::EdgeInsert;
use crate::storage::engine::StorageEngine;

#[cfg(feature = "vector")]
use super::super::vector::{INTERNAL_FIELDS_BASE, INTERNAL_FIELDS_NAMED, TraitVectorSearch};
use super::document::StagedPut;
#[cfg(feature = "graph")]
use super::graph::BlockTraverse;
use super::scoped::BlockCall;
#[cfg(feature = "fts")]
use super::search::BlockTextSearch;
#[cfg(feature = "vector")]
use super::vector::StagedAttach;

impl<S: StorageEngine> Transaction<'_, S> {
    /// Read document `id` of `collection`, with the block's own writes.
    pub async fn document_get(
        &mut self,
        collection: &str,
        id: &str,
    ) -> NodeDbResult<Option<Document>> {
        let db = self.session.db;
        let result = async {
            check_user_collection(collection)?;
            let call = BlockCall::read(self.session.stage_mut()?, &db.query_engine).await?;
            call.run(db.staged_document_get(&call.block, collection, id))
                .await
        }
        .await;
        self.session.settle(result)
    }

    /// Stage a put of `doc` into `collection`: the whole row is replaced.
    pub async fn document_put(&mut self, collection: &str, doc: Document) -> NodeDbResult<()> {
        self.put(StagedPut {
            doc_collection: collection,
            doc,
            vector_collection: collection,
            id: "",
            embedding: &[],
        })
        .await
    }

    /// Stage a put of `doc` into `doc_collection` and the insert of
    /// `embedding` into the base vector index of `vector_collection` for
    /// row `id`. An empty embedding stages the document alone.
    pub async fn document_put_with_vector(
        &mut self,
        doc_collection: &str,
        doc: Document,
        vector_collection: &str,
        id: &str,
        embedding: &[f32],
    ) -> NodeDbResult<()> {
        self.put(StagedPut {
            doc_collection,
            doc,
            vector_collection,
            id,
            embedding,
        })
        .await
    }

    async fn put(&mut self, put: StagedPut<'_>) -> NodeDbResult<()> {
        let db = self.session.db;
        let result = async {
            check_user_collection(put.doc_collection)?;
            check_user_collection(put.vector_collection)?;
            let call = BlockCall::write(self.session.stage_mut()?, &db.query_engine).await?;
            call.run(db.staged_document_put(&call, put)).await
        }
        .await;
        self.session.settle(result)
    }

    /// Stage the delete of document `id` of `collection`.
    pub async fn document_delete(&mut self, collection: &str, id: &str) -> NodeDbResult<()> {
        let db = self.session.db;
        let result = async {
            check_user_collection(collection)?;
            let call = BlockCall::write(self.session.stage_mut()?, &db.query_engine).await?;
            call.run(db.staged_document_delete(&call, collection, id))
                .await
        }
        .await;
        self.session.settle(result)
    }

    /// Stage the insert of `embedding` into the base vector index of
    /// `collection` for row `id`, merging `metadata` into the row.
    #[cfg(feature = "vector")]
    pub async fn vector_insert(
        &mut self,
        collection: &str,
        id: &str,
        embedding: &[f32],
        metadata: Option<Document>,
    ) -> NodeDbResult<()> {
        self.attach(StagedAttach {
            collection,
            field_name: "",
            tagged: false,
            id,
            embedding,
            metadata,
        })
        .await
    }

    /// Stage the insert of `embedding` into the named vector field
    /// `field_name` of `collection` for row `id`.
    #[cfg(feature = "vector")]
    pub async fn vector_insert_field(
        &mut self,
        collection: &str,
        field_name: &str,
        id: &str,
        embedding: &[f32],
        metadata: Option<Document>,
    ) -> NodeDbResult<()> {
        self.attach(StagedAttach {
            collection,
            field_name,
            tagged: true,
            id,
            embedding,
            metadata,
        })
        .await
    }

    #[cfg(feature = "vector")]
    async fn attach(&mut self, attach: StagedAttach<'_>) -> NodeDbResult<()> {
        let db = self.session.db;
        let result = async {
            check_user_collection(attach.collection)?;
            let call = BlockCall::write(self.session.stage_mut()?, &db.query_engine).await?;
            call.run(db.staged_vector_attach(&call, attach)).await
        }
        .await;
        self.session.settle(result)
    }

    /// Stage the delete of the base vector of row `id` of `collection`.
    #[cfg(feature = "vector")]
    pub async fn vector_delete(&mut self, collection: &str, id: &str) -> NodeDbResult<()> {
        self.vector_delete_field(collection, "", id).await
    }

    /// Stage the delete of the named vector `field_name` of row `id` of
    /// `collection`. An empty `field_name` names the base vector.
    #[cfg(feature = "vector")]
    pub async fn vector_delete_field(
        &mut self,
        collection: &str,
        field_name: &str,
        id: &str,
    ) -> NodeDbResult<()> {
        let db = self.session.db;
        let result = async {
            check_user_collection(collection)?;
            let call = BlockCall::write(self.session.stage_mut()?, &db.query_engine).await?;
            call.run(db.staged_vector_detach(&call, collection, field_name, id))
                .await
        }
        .await;
        self.session.settle(result)
    }

    /// Search the base vector index of `collection`, with the block's own
    /// vectors and rows.
    #[cfg(feature = "vector")]
    pub async fn vector_search(
        &mut self,
        collection: &str,
        query: &[f32],
        k: usize,
        filter: Option<&MetadataFilter>,
        allowed_ids: Option<&HashSet<String>>,
    ) -> NodeDbResult<Vec<SearchResult>> {
        let index_key = VectorIndexKey::new(collection, "");
        self.search(TraitVectorSearch {
            index_key: &index_key,
            collection,
            query,
            k,
            filter,
            exclude_fields: INTERNAL_FIELDS_BASE,
            allowed_ids,
        })
        .await
    }

    /// Search the named vector field `field_name` of `collection`, with the
    /// block's own vectors and rows.
    #[cfg(feature = "vector")]
    pub async fn vector_search_field(
        &mut self,
        collection: &str,
        field_name: &str,
        query: &[f32],
        k: usize,
        filter: Option<&MetadataFilter>,
    ) -> NodeDbResult<Vec<SearchResult>> {
        let index_key = VectorIndexKey::new(collection, field_name);
        self.search(TraitVectorSearch {
            index_key: &index_key,
            collection,
            query,
            k,
            filter,
            exclude_fields: INTERNAL_FIELDS_NAMED,
            allowed_ids: None,
        })
        .await
    }

    /// A strict or columnar row answers its primary-key id, and `allowed_ids`
    /// names rows by that id, as outside the block.
    #[cfg(feature = "vector")]
    async fn search(&mut self, search: TraitVectorSearch<'_>) -> NodeDbResult<Vec<SearchResult>> {
        let db = self.session.db;
        let result = async {
            check_user_collection(search.collection)?;
            let call = BlockCall::read(self.session.stage_mut()?, &db.query_engine).await?;
            let collection = search.collection;
            let allowed = search.allowed_ids;
            call.run(async {
                let indexed = db.index_allowed_ids(collection, allowed).await?;
                let search = TraitVectorSearch {
                    allowed_ids: indexed.as_ref().or(allowed),
                    ..search
                };
                let mut hits = db.staged_vector_search(&call.block, search).await?;
                db.publish_hit_ids(collection, &mut hits).await?;
                Ok::<_, nodedb_types::error::NodeDbError>(hits)
            })
            .await
        }
        .await;
        self.session.settle(result)
    }

    /// Full-text BM25 search of the indexed `field` of `collection`, with
    /// the block's own text.
    #[cfg(feature = "fts")]
    pub async fn text_search(
        &mut self,
        collection: &str,
        field: &str,
        query: &str,
        top_k: usize,
        params: TextSearchParams,
        allowed_ids: Option<&HashSet<String>>,
    ) -> NodeDbResult<Vec<SearchResult>> {
        let db = self.session.db;
        let result = async {
            check_user_collection(collection)?;
            let call = BlockCall::read(self.session.stage_mut()?, &db.query_engine).await?;
            call.run(db.staged_text_search(
                &call.block,
                BlockTextSearch {
                    collection,
                    field,
                    query,
                    top_k,
                    params,
                    allowed_ids,
                },
            ))
            .await
        }
        .await;
        self.session.settle(result)
    }

    /// Stage the insert of the edge `from -[edge_type]-> to` into graph
    /// collection `collection`.
    #[cfg(feature = "graph")]
    pub async fn graph_insert_edge(
        &mut self,
        collection: &str,
        from: &NodeId,
        to: &NodeId,
        edge_type: &str,
        properties: Option<Document>,
    ) -> NodeDbResult<EdgeId> {
        self.graph_insert_edge_with_id(collection, from, to, edge_type, "", properties)
            .await
    }

    /// Stage the insert of the parallel edge `from -[edge_type]-> to` with
    /// explicit identifier `edge_id` into graph collection `collection`.
    #[cfg(feature = "graph")]
    pub async fn graph_insert_edge_with_id(
        &mut self,
        collection: &str,
        from: &NodeId,
        to: &NodeId,
        edge_type: &str,
        edge_id: &str,
        properties: Option<Document>,
    ) -> NodeDbResult<EdgeId> {
        let db = self.session.db;
        let result = async {
            let call = BlockCall::write(self.session.stage_mut()?, &db.query_engine).await?;
            let edge = EdgeInsert {
                from,
                to,
                label: edge_type,
                edge_id,
                properties,
                valid_from_ms: None,
                valid_until_ms: None,
            };
            call.run(db.staged_insert_edge(&call, collection, edge))
                .await
        }
        .await;
        self.session.settle(result)
    }

    /// Stage the insert of every edge of `edges` into `collection`. Returns
    /// the number of edges written.
    #[cfg(feature = "graph")]
    pub async fn graph_insert_edges(
        &mut self,
        collection: &str,
        edges: &[EdgeWrite],
    ) -> NodeDbResult<u64> {
        let db = self.session.db;
        let result = async {
            let call = BlockCall::write(self.session.stage_mut()?, &db.query_engine).await?;
            let written = call
                .run(db.staged_insert_edges(&call, "graph_insert_edges", collection, edges))
                .await?;
            Ok::<u64, nodedb_types::error::NodeDbError>(written.len() as u64)
        }
        .await;
        self.session.settle(result)
    }

    /// Stage the delete of edge `edge_id` of `collection`.
    #[cfg(feature = "graph")]
    pub async fn graph_delete_edge(
        &mut self,
        collection: &str,
        edge_id: &EdgeId,
    ) -> NodeDbResult<()> {
        self.graph_delete_edges(collection, std::slice::from_ref(edge_id))
            .await
            .map(drop)
    }

    /// Stage the delete of every edge of `edges` from `collection`. Returns
    /// the number of edges that were live in the block's view.
    #[cfg(feature = "graph")]
    pub async fn graph_delete_edges(
        &mut self,
        collection: &str,
        edges: &[EdgeId],
    ) -> NodeDbResult<u64> {
        let db = self.session.db;
        let result = async {
            let call = BlockCall::write(self.session.stage_mut()?, &db.query_engine).await?;
            call.run(db.staged_delete_edges(&call, "graph_delete_edges", collection, edges))
                .await
        }
        .await;
        self.session.settle(result)
    }

    /// Traverse graph collection `collection` from `start`, with the
    /// block's own edges.
    #[cfg(feature = "graph")]
    pub async fn graph_traverse(
        &mut self,
        collection: &str,
        start: &NodeId,
        depth: u8,
        direction: Direction,
        edge_filter: Option<&EdgeFilter>,
    ) -> NodeDbResult<SubGraph> {
        let db = self.session.db;
        let result = async {
            let call = BlockCall::read(self.session.stage_mut()?, &db.query_engine).await?;
            call.run(db.staged_traverse(
                &call.block,
                BlockTraverse {
                    collection,
                    start,
                    depth,
                    direction,
                    edge_filter,
                },
            ))
            .await
        }
        .await;
        self.session.settle(result)
    }
}
