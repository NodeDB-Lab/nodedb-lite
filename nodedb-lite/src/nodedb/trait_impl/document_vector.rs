// SPDX-License-Identifier: Apache-2.0

//! Combined document and vector source mutations.

#[cfg(feature = "sql")]
use std::sync::Arc;

#[cfg(feature = "sql")]
use loro::LoroValue;
use nodedb_types::document::Document;
#[cfg(feature = "sql")]
use nodedb_types::error::NodeDbError;
use nodedb_types::error::NodeDbResult;

#[cfg(feature = "sql")]
use crate::engine::crdt::engine::CrdtUnitWrite;
#[cfg(feature = "sql")]
use crate::engine::vector::VectorIndexKey;
#[cfg(feature = "sql")]
use crate::engine::vector::prepared_source::{PreparedVectorSource, VectorSourceMutation};
#[cfg(feature = "sql")]
use crate::engine::vector::resident::check_insert_widths;
#[cfg(feature = "sql")]
use crate::engine::vector::row::EMBEDDING_DIM_FIELD;
#[cfg(feature = "sql")]
use crate::error::LiteError;
#[cfg(feature = "sql")]
use crate::nodedb::LockExt;
use crate::nodedb::NodeDbLite;
#[cfg(feature = "sql")]
use crate::nodedb::convert::loro_fields;
#[cfg(feature = "sql")]
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::storage::engine::StorageEngine;

#[cfg(feature = "sql")]
use super::document_cas::apply_next_cas_version;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Upsert a document and insert its embedding vector in one durable batch.
    ///
    /// The document is a full-row upsert into `doc_collection`. The vector
    /// metadata is a field merge into row `id` of `vector_collection`. When
    /// both name the same row, the document fields survive the vector write.
    /// Re-inserting an id replaces its vector.
    ///
    /// One storage batch holds both CRDT rows, the history version of every
    /// bitemporal collection, the text and sparse index writes, the durable
    /// vector row with its index config, and the outbound queue entries. The
    /// in-memory text, sparse and vector indexes publish only after that batch
    /// commits. A refused batch leaves them unchanged.
    ///
    /// A document the sync gate keeps local queues no CRDT delta and no vector
    /// entry. An empty `embedding` writes the document alone. An empty
    /// document id takes a fresh UUID v7.
    pub(super) async fn document_put_with_vector_impl(
        &self,
        doc_collection: &str,
        doc: Document,
        vector_collection: &str,
        id: &str,
        embedding: &[f32],
    ) -> NodeDbResult<()> {
        #[cfg(feature = "sql")]
        {
            self.document_put_with_vector_sql(doc_collection, doc, vector_collection, id, embedding)
                .await
        }
        #[cfg(not(feature = "sql"))]
        {
            let _ = (doc_collection, doc, vector_collection, id, embedding);
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
    }

    #[cfg(feature = "sql")]
    async fn document_put_with_vector_sql(
        &self,
        doc_collection: &str,
        doc: Document,
        vector_collection: &str,
        id: &str,
        embedding: &[f32],
    ) -> NodeDbResult<()> {
        let with_vector = !embedding.is_empty();
        self.check_document_put_pressure(with_vector, "document put")?;
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            let vector_key = VectorIndexKey::new(vector_collection, "");
            let (doc_id, mut fields) =
                crate::query::document_ops::unit::resolve_owned_document_identity(
                    &*self.storage,
                    doc_collection,
                    doc,
                )
                .await?;
            let current_version = self
                .read_current_cas_version(doc_collection, &doc_id)
                .await?;
            apply_next_cas_version(&mut fields, current_version);
            let (prepared, inferred) = self
                .query_engine
                .prepare_document(doc_collection, fields)
                .await?;
            let doc_fields = loro_fields(&prepared)?;
            let dim = i64::try_from(embedding.len()).map_err(|_| {
                NodeDbError::bad_request(format!(
                    "embedding width {} exceeds i64; reduce the vector dimension",
                    embedding.len()
                ))
            })?;
            let vector_fields = [(EMBEDDING_DIM_FIELD, LoroValue::I64(dim))];
            let sync_doc = self.should_sync_doc(doc_collection, prepared.fields());

            let mut collections = vec![doc_collection];
            if with_vector && vector_collection != doc_collection {
                collections.push(vector_collection);
            }
            // The vector lease comes before the native candidate, as every vector source takes it.
            let lease = if with_vector {
                check_insert_widths(&self.vector_state, &vector_key, [embedding.len()]).await?;
                Some(self.vector_state.prepare_source_lease().await)
            } else {
                None
            };
            let mut history =
                HistoryWrite::begin_many(&self.query_engine, guard.permit(), &collections).await?;
            {
                let mut crdt = self.crdt.lock_or_recover();
                history.apply_with_sync(
                    &mut crdt,
                    doc_collection,
                    &[(doc_id.as_str(), CrdtUnitWrite::Upsert(&doc_fields))],
                    sync_doc,
                )?;
                if with_vector {
                    let rows = [(id, CrdtUnitWrite::SetFields(&vector_fields))];
                    // The document write revives its own row. A vector merge onto another row
                    // leaves a deleted row deleted.
                    if vector_collection == doc_collection && id == doc_id {
                        history.apply_with_sync(&mut crdt, vector_collection, &rows, sync_doc)?;
                    } else {
                        history.attach(&mut crdt, vector_collection, &rows, sync_doc)?;
                    }
                }
            }

            let vector = match lease {
                Some(lease) => {
                    let primary = self
                        .vector_state
                        .per_index_config
                        .lock_or_recover()
                        .get(&vector_key)
                        .cloned();
                    let mutation = VectorSourceMutation::Upsert {
                        document_id: id.to_owned(),
                        vector: embedding.to_vec(),
                        ordinal: history.ordinal(),
                    };
                    Some(
                        PreparedVectorSource::prepare(
                            Arc::clone(&self.vector_state),
                            lease,
                            vector_key,
                            vec![mutation],
                            primary,
                        )
                        .await?,
                    )
                }
                None => None,
            };

            let Some(mut source) = history
                .prepare_many(&self.query_engine, &collections)
                .await?
            else {
                return Err(NodeDbError::from(LiteError::Corrupted {
                    detail: format!(
                        "document put into '{doc_collection}' lost its native candidate"
                    ),
                }));
            };
            crate::query::document_ops::field_rules::attach_inferred_meta(
                &self.query_engine,
                &mut source,
                &[(doc_collection, inferred)],
            )
            .await?;

            #[cfg(not(target_arch = "wasm32"))]
            if with_vector
                && sync_doc
                && let Some(queue) = &self.vector_outbound
            {
                use crate::sync::outbound::vector::{PendingVectorInsert, PendingVectorOperation};
                let batch = queue
                    .prepare_entries(vec![PendingVectorOperation::Insert {
                        key: Vec::new(),
                        entry: PendingVectorInsert {
                            batch_id: 0,
                            collection: vector_collection.into(),
                            id: id.into(),
                            vector: embedding.to_vec(),
                            dim: embedding.len(),
                            field_name: String::new(),
                            seq: 0,
                        },
                    }])
                    .await?;
                source
                    .native_queues
                    .push(crate::storage::prepared_outbound::PreparedOutboundBatch::Vector(batch));
            }

            match vector {
                Some(mut vector) => {
                    source.writes.extend(vector.take_writes());
                    source.retained_guards.push(Box::new(vector.retain_lease()));
                    source.with_publication(vector).execute().await?;
                    self.update_memory_stats();
                }
                None => source.execute().await?,
            }
            Ok(())
        }
        .await;
        guard.finish(result)
    }
}

#[cfg(test)]
mod tests {
    use crate::engine::vector::VectorIndexKey;
    use crate::nodedb::LockExt;
    use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};
    use nodedb_client::NodeDb;
    use nodedb_types::document::Document;
    use nodedb_types::value::Value;

    #[tokio::test]
    async fn single_puts_grow_the_live_graph_in_place() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let db = NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled: false,
                ..LiteConfig::default()
            },
        )
        .await
        .unwrap();
        let key = VectorIndexKey::new("docs", "");
        crate::engine::vector::REBUILDS.with(|count| count.set(0));
        for n in 0..16usize {
            let id = format!("doc{n}");
            let mut doc = Document::new(&id);
            doc.set("body", Value::String(id.clone()));
            db.document_put_with_vector("docs", doc, "docs", &id, &[n as f32, 1.0])
                .await
                .unwrap();
            let nodes = db
                .vector_state
                .hnsw_indices
                .lock_or_recover()
                .get(&key)
                .map(|index| index.len());
            assert_eq!(nodes, Some(n + 1));
        }
        assert_eq!(
            crate::engine::vector::REBUILDS.with(std::cell::Cell::get),
            0,
            "a single put applies to the live graph and never rebuilds it"
        );
        let hits = db
            .vector_search("docs", &[15.0, 1.0], 1, None, None)
            .await
            .unwrap();
        assert_eq!(hits.first().map(|hit| hit.id.as_str()), Some("doc15"));
    }
}
