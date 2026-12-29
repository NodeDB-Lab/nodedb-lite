// SPDX-License-Identifier: Apache-2.0

//! Vector engine helpers for `NodeDbLite`.

use crate::engine::vector::VectorIndexKey;
use std::collections::HashSet;

use loro::LoroValue;

use nodedb_types::document::Document;
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::filter::MetadataFilter;
use nodedb_types::result::SearchResult;

use crate::engine::crdt::CrdtField;
use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::vector::resident::check_insert_widths;
use crate::engine::vector::row::{
    EMBEDDING_DIM_FIELD, VECTOR_FIELD_TAG, VECTOR_ROW_FIELDS, VectorSlot, is_vector_primary,
};
use crate::engine::vector::search::{
    AnnTuning, SearchFilter, VectorSearchRequest, run_vector_search,
};
use crate::nodedb::LockExt;
use crate::nodedb::NodeDbLite;
use crate::nodedb::convert::loro_fields;
use crate::query::document_ops::field_rules::PreparedFields;
#[cfg(feature = "sql")]
use crate::query::vector_source::{VectorChange, VectorSourceCommit};
#[cfg(all(not(target_arch = "wasm32"), feature = "sql"))]
use crate::query::vector_source::{outbound_delete, outbound_insert};
use crate::storage::engine::StorageEngine;

/// Internal fields stripped from search-result metadata for a single-vector collection.
pub(super) const INTERNAL_FIELDS_BASE: &[&str] = &[EMBEDDING_DIM_FIELD];
/// Internal fields stripped from search-result metadata for a named-vector collection
/// (adds `__field` which records which named vector the row belongs to).
pub(super) const INTERNAL_FIELDS_NAMED: &[&str] = VECTOR_ROW_FIELDS;

/// One search issued through the `NodeDb` trait.
///
/// `index_key` names the HNSW index. `collection` names the CRDT collection
/// that holds the row metadata. `exclude_fields` lists the vector-internal row
/// fields that never reach result metadata.
pub(super) struct TraitVectorSearch<'a> {
    pub index_key: &'a VectorIndexKey,
    pub collection: &'a str,
    pub query: &'a [f32],
    pub k: usize,
    pub filter: Option<&'a MetadataFilter>,
    pub exclude_fields: &'a [&'a str],
    pub allowed_ids: Option<&'a HashSet<String>>,
}

/// One vector attach: the vector and the row fields it merges.
struct VectorAttach<'a> {
    collection: &'a str,
    field_name: &'a str,
    /// The row records `field_name` in `__field`.
    tagged: bool,
    id: &'a str,
    embedding: &'a [f32],
    metadata: Option<Document>,
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// Shared vector search implementation.
    ///
    /// When `allowed_ids` is `Some`, translates the set of string doc-IDs to a
    /// `RoaringBitmap` of the nodes they hold in `index_key`'s index and
    /// passes it as the `prefilter_bitmap`, so only documents from the allowed
    /// set are returned. Nodes of any other index never enter the bitmap.
    pub(super) async fn vector_search_internal(
        &self,
        search: TraitVectorSearch<'_>,
    ) -> NodeDbResult<Vec<SearchResult>> {
        let witness = self.fts_state.commits.scoped_read_witness()?;
        let scoped = crate::storage::snapshot_scope::scoped_pin();
        if let Some(pin) = &scoped {
            pin.check_collection(search.collection)?;
        }

        let TraitVectorSearch {
            index_key,
            collection,
            query,
            k,
            filter,
            exclude_fields,
            allowed_ids,
        } = search;
        let prefilter = allowed_ids.map(|ids| {
            let id_map = self.vector_state.vector_id_map.lock_or_recover();
            let spans = self.vector_state.node_spans.lock_or_recover();
            let index_ids = id_map.index(index_key);
            let index_spans = spans.index(index_key);
            let mut bm = roaring::RoaringBitmap::new();
            match &scoped {
                Some(pin) => {
                    let sets = index_spans
                        .map(|s| s.cut_sets(pin.cut().ordinal))
                        .unwrap_or_default();
                    if let Some(index_ids) = index_ids {
                        for doc_id in ids {
                            if let Some(node) = index_ids.node(doc_id)
                                && !sets.hide.contains(node)
                            {
                                bm.insert(node);
                            }
                        }
                    }
                    if let Some(index_spans) = index_spans {
                        for node in sets.revive.iter() {
                            if let Some(doc_id) = index_spans.ended_doc(node)
                                && ids.contains(doc_id)
                            {
                                bm.insert(node);
                            }
                        }
                    }
                }
                None => {
                    if let Some(index_ids) = index_ids {
                        bm.extend(ids.iter().filter_map(|doc_id| index_ids.node(doc_id)));
                    }
                }
            }
            bm
        });
        // A filter judges a strict or columnar row by its stored fields.
        #[cfg(feature = "sql")]
        let native = match filter {
            Some(_) => {
                crate::query::text_index::native_index_fields(
                    &self.query_engine,
                    index_key,
                    collection,
                )
                .await?
            }
            None => None,
        };
        #[cfg(not(feature = "sql"))]
        let native = None;
        let result = run_vector_search(
            &self.vector_state,
            &self.crdt,
            VectorSearchRequest {
                index_key,
                collection,
                query,
                k,
                filter: SearchFilter {
                    metadata: filter,
                    exclude_fields,
                    prefilter_bitmap: prefilter.as_ref(),
                    native_fields: native.as_ref(),
                },
                tuning: AnnTuning::default(),
                skip_payload_fetch: false,
            },
        )
        .await?;
        self.fts_state.commits.check_scoped_witness(witness)?;
        Ok(result)
    }

    /// Insert a single embedding into the collection's default HNSW index and
    /// merge its metadata (including the embedding dimension) into the CRDT
    /// row with the same id. Other row fields are kept. Re-inserting an id
    /// replaces its vector. Lazily creates the HNSW index on first insert.
    ///
    /// The row, its history in a bitemporal collection, the vector source row,
    /// the index config and the outbound entry commit in one storage batch.
    pub(super) async fn vector_insert_impl(
        &self,
        collection: &str,
        id: &str,
        embedding: &[f32],
        metadata: Option<Document>,
    ) -> NodeDbResult<()> {
        self.attach_vector(VectorAttach {
            collection,
            field_name: "",
            tagged: false,
            id,
            embedding,
            metadata,
        })
        .await
    }

    /// Tombstone the base embedding of `id` and detach it from its CRDT row.
    /// See [`Self::vector_delete_slot`].
    pub(super) async fn vector_delete_impl(&self, collection: &str, id: &str) -> NodeDbResult<()> {
        #[cfg(feature = "sql")]
        {
            self.vector_delete_sql(collection, id).await
        }
        #[cfg(not(feature = "sql"))]
        {
            let _ = (collection, id);
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
    }

    #[cfg(feature = "sql")]
    async fn vector_delete_sql(&self, collection: &str, id: &str) -> NodeDbResult<()> {
        self.vector_delete_slot(collection, "", id).await
    }

    /// Delete the named vector `field_name` of `id` in `collection`, keeping
    /// the row's document fields and any other vector attached to it. An
    /// empty `field_name` names the base vector, as `vector_delete` does.
    pub async fn vector_delete_field(
        &self,
        collection: &str,
        field_name: &str,
        id: &str,
    ) -> NodeDbResult<()> {
        crate::nodedb::collection::check_user_collection(collection)?;
        self.vector_delete_slot(collection, field_name, id).await
    }

    /// Tombstone one embedding of `id` in its HNSW index and detach it from
    /// its CRDT row: only the fields that vector owns alone go, and document
    /// fields stay. The whole row goes once no vector remains attached and
    /// the collection is vector-primary or no document field remains. The
    /// tombstoned HNSW node keeps its slot; search skips it, and nothing here
    /// compacts the index.
    ///
    /// The row detach, the source row removal, the index config and the
    /// outbound entry commit in one storage batch.
    async fn vector_delete_slot(
        &self,
        collection: &str,
        field_name: &str,
        id: &str,
    ) -> NodeDbResult<()> {
        #[cfg(feature = "sql")]
        {
            self.vector_delete_slot_sql(collection, field_name, id)
                .await
        }
        #[cfg(not(feature = "sql"))]
        {
            let _ = (collection, field_name, id);
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
    }

    #[cfg(feature = "sql")]
    async fn vector_delete_slot_sql(
        &self,
        collection: &str,
        field_name: &str,
        id: &str,
    ) -> NodeDbResult<()> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            let index_key = VectorIndexKey::new(collection, field_name);
            let slot = if field_name.is_empty() {
                VectorSlot::Base
            } else {
                VectorSlot::Named(field_name)
            };
            let vector_primary = is_vector_primary(&*self.storage, collection).await?;
            let configured = crate::engine::vector::prepared_source::index_configured(
                &self.vector_state,
                &index_key,
            )
            .await?;
            let mut commit = VectorSourceCommit::begin(
                &self.query_engine,
                guard.permit(),
                collection,
                index_key,
            )
            .await?;
            commit.stage_detach(&self.query_engine, id, slot, vector_primary)?;
            let changes = if configured {
                vec![VectorChange::Delete { id }]
            } else {
                Vec::new()
            };
            commit
                .commit(
                    &self.query_engine,
                    changes,
                    #[cfg(not(target_arch = "wasm32"))]
                    vec![outbound_delete(collection, id, field_name)],
                )
                .await?;
            Ok(())
        }
        .await;
        guard.finish(result)
    }

    /// Insert an embedding into a named-vector sub-index of a collection.
    ///
    /// Each named field gets its own HNSW index keyed by `"{collection}:{field_name}"`
    /// so a single document can carry multiple independent embeddings. The CRDT row
    /// records the `__field` tag so search results can be re-associated with the
    /// originating field; the row's other fields are kept. Re-inserting an id
    /// replaces its vector. An empty `field_name` names the base index, and
    /// the row still records the empty tag.
    pub(super) async fn vector_insert_field_impl(
        &self,
        collection: &str,
        field_name: &str,
        id: &str,
        embedding: &[f32],
        metadata: Option<Document>,
    ) -> NodeDbResult<()> {
        self.attach_vector(VectorAttach {
            collection,
            field_name,
            tagged: true,
            id,
            embedding,
            metadata,
        })
        .await
    }

    /// Attach one vector to its row through one durable commit.
    async fn attach_vector(&self, attach: VectorAttach<'_>) -> NodeDbResult<()> {
        #[cfg(feature = "sql")]
        {
            self.attach_vector_sql(attach).await
        }
        #[cfg(not(feature = "sql"))]
        {
            let _ = attach;
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
    }

    #[cfg(feature = "sql")]
    async fn attach_vector_sql(&self, attach: VectorAttach<'_>) -> NodeDbResult<()> {
        self.check_pressure(
            &[nodedb_mem::EngineId::Vector, nodedb_mem::EngineId::Crdt],
            "vector insert",
        )?;
        let VectorAttach {
            collection,
            field_name,
            tagged,
            id,
            embedding,
            metadata,
        } = attach;
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            let index_key = VectorIndexKey::new(collection, field_name);
            // A vector of another width than the collection's index, loaded back
            // if it was evicted, is refused before any write.
            check_insert_widths(&self.vector_state, &index_key, [embedding.len()]).await?;
            // Metadata that does not encode is refused before any write. It
            // merges onto the row as a vector sidecar.
            let metadata = metadata.map(|meta| PreparedFields::derived(meta.fields));
            let metadata_fields = match &metadata {
                Some(meta) => loro_fields(meta)?,
                None => Vec::new(),
            };
            let dim = i64::try_from(embedding.len()).map_err(|_| {
                NodeDbError::bad_request(format!(
                    "embedding width {} exceeds i64; reduce the vector dimension",
                    embedding.len()
                ))
            })?;
            let mut fields: Vec<CrdtField<'_>> = vec![(EMBEDDING_DIM_FIELD, LoroValue::I64(dim))];
            if tagged {
                fields.push((VECTOR_FIELD_TAG, LoroValue::String(field_name.into())));
            }
            fields.extend(metadata_fields);
            let mut commit = VectorSourceCommit::begin(
                &self.query_engine,
                guard.permit(),
                collection,
                index_key,
            )
            .await?;
            {
                // A merge: the vector attaches to the row and keeps its fields.
                let mut crdt = self.crdt.lock_or_recover();
                commit.history().attach(
                    &mut crdt,
                    collection,
                    &[(id, CrdtUnitWrite::SetFields(&fields))],
                    true,
                )?;
            }
            commit
                .commit(
                    &self.query_engine,
                    vec![VectorChange::Upsert {
                        id,
                        vector: embedding,
                    }],
                    #[cfg(not(target_arch = "wasm32"))]
                    vec![outbound_insert(collection, id, embedding, field_name)],
                )
                .await?;
            self.update_memory_stats();
            Ok(())
        }
        .await;
        guard.finish(result)
    }
}

#[cfg(test)]
mod tests {
    //! Vector delete on a collection declared vector-primary: the row exists
    //! for its vector, so it goes with the last vector even when it carries
    //! payload fields.

    use nodedb_client::NodeDb;
    use nodedb_types::collection::CollectionType;
    use nodedb_types::collection_config::{PartitionStrategy, PrimaryEngine};
    use nodedb_types::document::Document;
    use nodedb_types::id::DatabaseId;
    use nodedb_types::sync::wire::CollectionDescriptor;
    use nodedb_types::value::Value;

    use crate::PagedbStorageMem;
    use crate::engine::vector::row::is_vector_primary;
    use crate::nodedb::NodeDbLite;
    use crate::nodedb::collection::CollectionMeta;
    use crate::storage::engine::StorageEngine;

    async fn open_db() -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
        let storage = PagedbStorageMem::open_in_memory()
            .await
            .expect("in-memory storage");
        NodeDbLite::open(storage).await.expect("open")
    }

    /// Persist `name`'s collection meta with a vector-primary descriptor, as an
    /// inbound schema announcement does.
    async fn declare_vector_primary(db: &NodeDbLite<PagedbStorageMem>, name: &str) {
        let descriptor = CollectionDescriptor {
            tenant_id: 1,
            database_id: DatabaseId::DEFAULT,
            name: name.into(),
            collection_type: CollectionType::document(),
            bitemporal: false,
            crdt: false,
            fields: Vec::new(),
            primary: PrimaryEngine::Vector,
            vector_primary: None,
            partition_strategy: PartitionStrategy::default(),
            declared_primary_key: Vec::new(),
            descriptor_version: 1,
            added_columns: Vec::new(),
        };
        let meta = CollectionMeta {
            name: name.into(),
            collection_type: "document".into(),
            created_at_ms: 0,
            fields: Vec::new(),
            config_json: None,
            descriptor_json: Some(sonic_rs::to_string(&descriptor).expect("descriptor json")),
            bitemporal: false,
            crdt: false,
            descriptor_version: 1,
            type_guards: Vec::new(),
        };
        db.storage
            .put(
                nodedb_types::Namespace::Meta,
                format!("collection:{name}").as_bytes(),
                &sonic_rs::to_vec(&meta).expect("meta json"),
            )
            .await
            .expect("put meta");
    }

    #[tokio::test]
    async fn vector_delete_on_vector_collection_removes_row() {
        let db = open_db().await;
        declare_vector_primary(&db, "vp").await;
        assert!(
            is_vector_primary(&*db.storage, "vp")
                .await
                .expect("read meta")
        );

        let mut payload = Document::new("v1");
        payload.set("title", Value::String("hello".into()));
        db.vector_insert("vp", "v1", &[1.0, 0.0], Some(payload))
            .await
            .expect("vector_insert");
        db.vector_delete("vp", "v1").await.expect("vector_delete");

        assert!(
            db.document_get("vp", "v1")
                .await
                .expect("document_get")
                .is_none(),
            "a vector-primary row goes with its vector"
        );
    }

    #[tokio::test]
    async fn undeclared_collection_is_not_vector_primary() {
        let db = open_db().await;
        assert!(
            !is_vector_primary(&*db.storage, "plain")
                .await
                .expect("read meta")
        );
    }
}

#[cfg(test)]
#[path = "vector_admission_tests.rs"]
mod admission_tests;
