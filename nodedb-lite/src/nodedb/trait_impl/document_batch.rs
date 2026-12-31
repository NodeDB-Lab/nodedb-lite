// SPDX-License-Identifier: Apache-2.0

//! Batch document + vector ingest for `NodeDbLite`.
//!
//! `document_put_with_vector_batch_impl` takes a slice of
//! `(doc_collection, doc, vector_collection, id, embedding)` items and
//! commits the whole batch in one storage batch: every document row, every
//! vector-metadata row, the history of each bitemporal collection, the text
//! and sparse writes, every vector source row with its index config, and the
//! outbound queue entries.
//!
//! The batch does **not** collapse into one delta. Each CRDT row exports its
//! own `PendingDelta`, tagged with that row's real collection and document
//! ID. A delta spanning several rows (or several collections) is not
//! independently applicable by a receiver, which commits per row and stores
//! documents per collection. So a batch of N items emits N document deltas
//! plus one vector-metadata delta per item that carries a non-empty embedding.
//!
//! Each document is a full-row upsert; each vector-metadata write is a field
//! merge, so a vector attached to its own document's row keeps that
//! document's fields. An id repeated within the batch, or already indexed,
//! keeps one HNSW node: the latest vector. The live graphs, text and sparse
//! indexes change only after the batch commits.

use std::collections::{HashMap, HashSet};

use crate::engine::vector::VectorIndexKey;
use nodedb_types::document::Document;
use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::vector::prepared_source::{PreparedVectorGroup, VectorSourceMutation};
use crate::engine::vector::resident::check_insert_widths;
use crate::engine::vector::row::EMBEDDING_DIM_FIELD;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::nodedb::NodeDbLite;
use crate::nodedb::convert::loro_fields;
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::storage::engine::StorageEngine;

use super::document_cas::apply_next_cas_version;

/// One item in a batch ingest call.
pub struct BatchItem<'a> {
    pub doc_collection: &'a str,
    pub doc: Document,
    pub vector_collection: &'a str,
    pub id: &'a str,
    pub embedding: Option<&'a [f32]>,
}

/// A list of CRDT fields for one upsert: borrowed field name → Loro value.
type LoroFields<'a> = Vec<(&'a str, loro::LoroValue)>;

/// A batch item resolved before the CRDT lock is taken:
/// `(document id, document fields, vector-metadata fields)`.
type ResolvedBatchItem<'a> = (String, LoroFields<'a>, LoroFields<'a>);

impl<S: StorageEngine> NodeDbLite<S> {
    /// Batch upsert of documents with optional embeddings, in one durable commit.
    ///
    /// Each CRDT row still exports its own delta: one per document, plus one
    /// per item with a non-empty embedding for the vector-metadata row.
    /// A vector merge onto a row a delete left out of the indexes leaves it
    /// deleted, unless the same item writes that row as its document.
    ///
    /// Returns the list of document IDs written, in input order.
    pub async fn document_put_with_vector_batch_impl(
        &self,
        items: &[BatchItem<'_>],
    ) -> NodeDbResult<Vec<String>> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let has_vectors = items.iter().any(|item| nonempty_embedding(item).is_some());
        self.check_document_put_pressure(has_vectors, "batch ingest")?;
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            // Every embedding must fit its loaded index, or the first embedding
            // bound for the same index when none is loaded. A refusal writes nothing.
            let mut widths: Vec<(VectorIndexKey, Vec<usize>)> = Vec::new();
            for item in items {
                if let Some(emb) = nonempty_embedding(item) {
                    let key = VectorIndexKey::new(item.vector_collection, "");
                    match widths.iter_mut().find(|(known, _)| *known == key) {
                        Some((_, list)) => list.push(emb.len()),
                        None => widths.push((key, vec![emb.len()])),
                    }
                }
            }
            for (key, list) in &widths {
                check_insert_widths(&self.vector_state, key, list.iter().copied()).await?;
            }

            let mut declared_pks: HashMap<&str, Option<String>> = HashMap::new();
            let mut cas_versions: HashMap<(&str, String), u64> = HashMap::new();
            let mut staged_docs: HashMap<(&str, String), HashMap<String, nodedb_types::Value>> =
                HashMap::new();
            let mut doc_ids = Vec::with_capacity(items.len());
            let mut prepared = Vec::with_capacity(items.len());
            let mut inferred_by_collection: std::collections::BTreeMap<
                &str,
                std::collections::BTreeSet<String>,
            > = std::collections::BTreeMap::new();
            for item in items {
                let declared_pk = match declared_pks.get(item.doc_collection) {
                    Some(pk) => pk.as_deref(),
                    None => {
                        let pk = crate::query::document_ops::unit::declared_primary_key_of(
                            &*self.storage,
                            item.doc_collection,
                        )
                        .await?;
                        declared_pks
                            .entry(item.doc_collection)
                            .or_insert(pk)
                            .as_deref()
                    }
                };
                let (doc_id, insert_pk) =
                    crate::query::document_ops::unit::resolve_document_identity(
                        item.doc_collection,
                        declared_pk,
                        &item.doc.id,
                        &item.doc.fields,
                    )?;
                let cas_key = (item.doc_collection, doc_id.clone());
                let current_version = match cas_versions.get(&cas_key) {
                    Some(version) => *version,
                    None => {
                        self.read_current_cas_version(item.doc_collection, &doc_id)
                            .await?
                    }
                };
                let mut owned = item.doc.fields.clone();
                if let Some(pk) = insert_pk {
                    owned.insert(pk, nodedb_types::Value::String(doc_id.clone()));
                }
                let next_version = apply_next_cas_version(&mut owned, current_version);
                cas_versions.insert(cas_key, next_version);
                let (fields, inferred) = self
                    .query_engine
                    .prepare_document(item.doc_collection, owned)
                    .await?;
                let pk_col = declared_pk.unwrap_or("id");
                if let Some(prev_in_batch) = staged_docs.get(&(item.doc_collection, doc_id.clone()))
                {
                    let update_check = self
                        .query_engine
                        .rls_write_check(item.doc_collection, crate::auth::RlsOp::Update)?;
                    let policy = crate::query::document_ops::policy::DocumentWritePolicy::compile(
                        item.doc_collection,
                        &update_check,
                    )?;
                    let crs = self.query_engine.crs_context();
                    let mut incoming_row = fields.fields().clone();
                    incoming_row
                        .entry(pk_col.to_owned())
                        .or_insert_with(|| nodedb_types::Value::String(doc_id.clone()));
                    policy.admit(&nodedb_types::Value::Object(prev_in_batch.clone()), &crs)?;
                    policy.admit(&nodedb_types::Value::Object(incoming_row.clone()), &crs)?;
                    staged_docs.insert((item.doc_collection, doc_id.clone()), incoming_row);
                } else {
                    self.admit_document_put(item.doc_collection, &doc_id, fields.fields())
                        .await?;
                    let mut incoming_row = fields.fields().clone();
                    incoming_row
                        .entry(pk_col.to_owned())
                        .or_insert_with(|| nodedb_types::Value::String(doc_id.clone()));
                    staged_docs.insert((item.doc_collection, doc_id.clone()), incoming_row);
                }
                if !inferred.is_empty() {
                    inferred_by_collection
                        .entry(item.doc_collection)
                        .or_default()
                        .extend(inferred);
                }
                doc_ids.push(doc_id);
                prepared.push(fields);
            }
            let mut resolved: Vec<ResolvedBatchItem<'_>> = Vec::with_capacity(items.len());
            for ((item, doc_id), fields) in items.iter().zip(doc_ids).zip(&prepared) {
                let doc_fields = loro_fields(fields)?;
                let vector_fields = match nonempty_embedding(item) {
                    Some(emb) => {
                        let dim = i64::try_from(emb.len()).map_err(|_| {
                            NodeDbError::bad_request(format!(
                                "embedding width {} exceeds i64; reduce the vector dimension",
                                emb.len()
                            ))
                        })?;
                        vec![(EMBEDDING_DIM_FIELD, loro::LoroValue::I64(dim))]
                    }
                    None => Vec::new(),
                };
                resolved.push((doc_id, doc_fields, vector_fields));
            }

            let mut collections: Vec<&str> = Vec::new();
            let mut seen = HashSet::new();
            for item in items {
                if seen.insert(item.doc_collection) {
                    collections.push(item.doc_collection);
                }
                if nonempty_embedding(item).is_some() && seen.insert(item.vector_collection) {
                    collections.push(item.vector_collection);
                }
            }

            // The vector lease comes before the native candidate, as every vector source takes it.
            let mut vectors = PreparedVectorGroup::begin(&self.vector_state).await;
            let mut history =
                HistoryWrite::begin_many(&self.query_engine, guard.permit(), &collections).await?;
            {
                let mut crdt = self.crdt.lock_or_recover();
                for (item, (doc_id, doc_fields, vector_fields)) in items.iter().zip(&resolved) {
                    history.apply(
                        &mut crdt,
                        item.doc_collection,
                        &[(doc_id.as_str(), CrdtUnitWrite::Upsert(doc_fields))],
                    )?;
                    if vector_fields.is_empty() {
                        continue;
                    }
                    let rows = [(item.id, CrdtUnitWrite::SetFields(vector_fields))];
                    // The document write revives its own row. A merge onto another row does not.
                    if item.vector_collection == item.doc_collection && item.id == doc_id.as_str() {
                        history.apply(&mut crdt, item.vector_collection, &rows)?;
                    } else {
                        history.attach(&mut crdt, item.vector_collection, &rows, true)?;
                    }
                }
            }

            let mut mutations: Vec<(VectorIndexKey, Vec<VectorSourceMutation>)> = Vec::new();
            #[cfg(not(target_arch = "wasm32"))]
            let mut outbound = Vec::new();
            for item in items {
                let Some(emb) = nonempty_embedding(item) else {
                    continue;
                };
                // Every collection of the batch versions its vector spans at the write's ordinal.
                let ordinal = history.ordinal();
                let mutation = VectorSourceMutation::Upsert {
                    document_id: item.id.to_owned(),
                    vector: emb.to_vec(),
                    ordinal,
                };
                let key = VectorIndexKey::new(item.vector_collection, "");
                match mutations.iter_mut().find(|(known, _)| *known == key) {
                    Some((_, list)) => list.push(mutation),
                    None => mutations.push((key, vec![mutation])),
                }
                #[cfg(not(target_arch = "wasm32"))]
                outbound.push(crate::query::vector_source::outbound_insert(
                    item.vector_collection,
                    item.id,
                    emb,
                    "",
                ));
            }
            let with_vectors = !mutations.is_empty();
            for (key, list) in mutations {
                vectors.push(key, list, false).await?;
            }

            let Some(mut source) = history
                .prepare_many(&self.query_engine, &collections)
                .await?
            else {
                return Err(NodeDbError::from(LiteError::Corrupted {
                    detail: "batch ingest lost its native candidate".into(),
                }));
            };
            if !inferred_by_collection.is_empty() {
                let batches: Vec<(&str, Vec<String>)> = inferred_by_collection
                    .into_iter()
                    .map(|(col, names)| (col, names.into_iter().collect()))
                    .collect();
                crate::query::document_ops::field_rules::attach_inferred_meta(
                    &self.query_engine,
                    &mut source,
                    &batches,
                )
                .await?;
            }
            #[cfg(not(target_arch = "wasm32"))]
            if !outbound.is_empty()
                && let Some(queue) = &self.vector_outbound
            {
                let batch = queue.prepare_entries(outbound).await?;
                source
                    .native_queues
                    .push(crate::storage::prepared_outbound::PreparedOutboundBatch::Vector(batch));
            }
            let (writes, publications, lease) = vectors.into_parts();
            source.writes.extend(writes);
            source.retained_guards.push(Box::new(lease));
            source.with_publication(publications).execute().await?;

            if with_vectors {
                self.update_memory_stats();
            }
            Ok(resolved.into_iter().map(|(id, _, _)| id).collect())
        }
        .await;
        guard.finish(result)
    }
}

/// The item's embedding, or `None` when it has none or it is empty.
fn nonempty_embedding<'a>(item: &BatchItem<'a>) -> Option<&'a [f32]> {
    item.embedding.filter(|e| !e.is_empty())
}

#[cfg(all(test, feature = "sql"))]
mod tests {
    use super::*;
    use crate::auth::{AuthContext, RlsOp, RlsPolicy};
    use crate::storage::pagedb_storage::PagedbStorageMem;
    use nodedb_client::NodeDb;
    use nodedb_types::Value;

    fn auth_for(sub: &str, org_id: &str) -> AuthContext {
        AuthContext {
            sub: Some(sub.into()),
            org_id: Some(org_id.into()),
            roles: Vec::new(),
            permissions: Vec::new(),
            act: None,
            impersonated_by: None,
            custom: HashMap::new(),
        }
    }

    fn doc(id: &str, org_id: &str) -> Document {
        let mut d = Document::new(id);
        d.set("org_id", Value::String(org_id.into()));
        d
    }

    #[tokio::test]
    async fn batch_put_enforces_rls_case1_and_case2() {
        let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
        let db = NodeDbLite::open(storage).await.expect("open");
        db.execute_sql("CREATE COLLECTION docs", &[])
            .await
            .expect("create");
        db.query_engine.rls_policies.add(RlsPolicy::for_ops(
            "docs_ins",
            "docs",
            vec![RlsOp::Insert],
            None,
            Some("org_id = $auth.org_id".into()),
        ));
        db.query_engine.rls_policies.add(RlsPolicy::for_ops(
            "docs_upd",
            "docs",
            vec![RlsOp::Update],
            Some("org_id = $auth.org_id AND $auth.id = 'editor'".into()),
            Some("org_id = $auth.org_id AND $auth.id = 'editor'".into()),
        ));

        // Seed doc owned by org-b.
        db.set_auth_context(auth_for("inserter", "org-b"));
        db.document_put_with_vector_batch_impl(&[BatchItem {
            doc_collection: "docs",
            vector_collection: "docs",
            id: "d1",
            doc: doc("d1", "org-b"),
            embedding: None,
        }])
        .await
        .expect("org-b insert");

        // Case 1: org-a cannot overwrite org-b's row via batch put even as editor.
        db.set_auth_context(auth_for("editor", "org-a"));
        assert!(
            db.document_put_with_vector_batch_impl(&[BatchItem {
                doc_collection: "docs",
                vector_collection: "docs",
                id: "d1",
                doc: doc("d1", "org-a"),
                embedding: None,
            }])
            .await
            .is_err()
        );

        // Case 2: org-b inserter (passes INSERT, fails UPDATE) cannot overwrite existing org-b row.
        db.set_auth_context(auth_for("inserter", "org-b"));
        assert!(
            db.document_put_with_vector_batch_impl(&[BatchItem {
                doc_collection: "docs",
                vector_collection: "docs",
                id: "d1",
                doc: doc("d1", "org-b"),
                embedding: None,
            }])
            .await
            .is_err()
        );

        // Stored document remains owned by org-b after all denied writes.
        db.set_auth_context(auth_for("editor", "org-b"));
        let stayed = db
            .document_get("docs", "d1")
            .await
            .expect("get")
            .expect("stays");
        assert_eq!(stayed.get("org_id"), Some(&Value::String("org-b".into())));

        // Control: org-b editor can update existing org-b row.
        db.set_auth_context(auth_for("editor", "org-b"));
        db.document_put_with_vector_batch_impl(&[BatchItem {
            doc_collection: "docs",
            vector_collection: "docs",
            id: "d1",
            doc: doc("d1", "org-b"),
            embedding: None,
        }])
        .await
        .expect("org-b editor update");
    }
}
