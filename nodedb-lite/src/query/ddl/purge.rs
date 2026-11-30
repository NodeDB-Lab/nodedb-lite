// SPDX-License-Identifier: Apache-2.0

//! Local removal of a collection Origin purged.
//!
//! Every engine and overlay Lite keeps for the collection drops its state
//! in one storage batch, and none of it is queued for Origin: Origin already
//! removed the collection. A refused batch changes nothing. Each part is a
//! no-op on a collection the engine does not hold, so a repeated purge
//! changes nothing.
//!
//! The in-memory state of each engine changes only once the batch commits,
//! at its publication point. The bytes of the columnar segments live outside
//! the batch, so they go once it is durable.

use std::sync::Arc;

use nodedb_types::Namespace;

use crate::engine::document::history::key::coll_prefix;
use crate::engine::document::history::ops::flags;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::graph::label_clear::{self, DropCsr};
use crate::engine::sparse_vector::clear::PreparedSparseClear;
use crate::engine::spatial::prepared::PreparedSpatialMutation;
use crate::engine::strict::forget::ForgetStrictCollection;
use crate::engine::timeseries::engine::prepared::PreparedTimeseriesMutation;
use crate::engine::vector::prepared_source::PreparedVectorGroup;
use crate::error::LiteError;
use crate::nodedb::KvLocalState;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::prefix_deletes::deletes_under;
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;
use crate::storage::source_commit::{OwnedPreparedSource, PreparedSourcePublication};

use super::engine_meta::collection_meta_deletes;

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Drop `name`'s strict, columnar (with its timeseries and spatial
    /// profiles), metric, key-value, vector, sparse-vector with its source
    /// rows, R-tree, text, document history and graph state with its node
    /// label source rows, and its collection metadata, durably and without
    /// queueing any write for Origin.
    ///
    /// CRDT documents and their pending deltas are not dropped here: the
    /// owning `NodeDbLite` drops them first, with their index entries.
    ///
    /// The purge runs under write admission from its first step.
    pub(crate) async fn purge_collection_local(&self, name: &str) -> Result<(), LiteError> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = self.purge_collection_admitted(guard.permit(), name).await;
        guard.finish(result)
    }

    /// Purge `name` in one batch under `permit`.
    ///
    /// The locks come in the order each engine's own writes take them: the
    /// KV write-order lock, the columnar catalog and collection leases, the
    /// vector lease, the metric preparation lease, `durable_ddl` for writing,
    /// then the collection's edge gate. With `durable_ddl` held, no strict or
    /// key-value row write and no index DDL runs until the batch publishes.
    /// Every ordinal the purge draws, it draws after the last lock, right
    /// before the batch.
    async fn purge_collection_admitted(
        &self,
        permit: &TextMutationPermit,
        name: &str,
    ) -> Result<(), LiteError> {
        let order =
            crate::query::kv_ops::source::order(&self.kv_local, &self.fts_state.commits).await?;
        let columnar = match self.columnar.schema(name)? {
            Some(_) => Some(self.columnar.prepare_drop(name).await?),
            None => None,
        };
        let mut vectors = PreparedVectorGroup::begin(&self.vector_state).await;
        let metric = self.prepare_metric_clear(name).await?;
        let ddl = self.indexes.admit_ddl(&self.fts_state.commits).await?;
        // The edge gate keeps every label write of the collection out until
        // its CSR leaves.
        let edge_gate = self.edge_write_gates.lock(name).await;

        let (mut writes, strict) = match self.strict.schema(name) {
            Some(_) => (
                self.strict.drop_ops(name).await?,
                Some(ForgetStrictCollection::new(&self.strict, name)),
            ),
            None => (Vec::new(), None),
        };
        let (catalog, segments) = match columnar {
            Some(columnar) => {
                writes.extend(columnar.writes);
                (Some(columnar.catalog), Some(columnar.segments))
            }
            None => (None, None),
        };
        let metric = match metric {
            Some(mut metric) => {
                writes.extend(metric.source_writes(Arc::clone(&self.governor))?);
                Some(metric)
            }
            None => None,
        };
        let (index_writes, indexes) = self
            .indexes
            .prepare_collection_drop(&*self.storage, &self.fts_state.commits, name, &ddl)
            .await?;
        writes.extend(index_writes);
        writes.extend(crate::query::kv_ops::indexes::kv_row_deletes(&*self.storage, name).await?);
        writes.extend(self.document_history_deletes(name).await?);
        writes.extend(label_clear::collection_deletes(self.storage.as_ref(), name).await?);
        let (text_writes, text) = self.fts_state.prepare_collection_drop(name)?;
        writes.extend(text_writes);
        let mut sparse =
            PreparedSparseClear::prepare(&self.sparse_state, self.storage.as_ref(), &[name])
                .await?;
        writes.extend(sparse.take_writes());

        // The ordinals of the vector reset and of the R-tree clear.
        crate::query::physical_visitor::stage_collection_clear(
            &mut vectors,
            permit.ordinal_admission(),
            &self.vector_state,
            name,
        )
        .await?;
        let (vector_writes, vector_sources, lease) = vectors.into_parts();
        writes.extend(vector_writes);
        let mut spatial = PreparedSpatialMutation::new(
            self.spatial_handles(),
            crate::runtime::next_system_ordinal(permit.ordinal_admission()),
        );
        // A purge queues no spatial delete for Origin.
        drop(spatial.clear(self.storage.as_ref(), name).await?);
        writes.extend(spatial.take_writes()?);
        writes.extend(collection_meta_deletes(name));

        // The catalog change exposes first, then each engine in turn.
        let publication = (
            indexes,
            (
                vector_sources,
                (
                    spatial,
                    (
                        sparse,
                        (
                            (strict, catalog),
                            (
                                (metric, text),
                                (
                                    DropCsr::new(Arc::clone(&self.csr), name),
                                    ForgetKvCollection {
                                        local: Arc::clone(&self.kv_local),
                                        collection: name.to_owned(),
                                    },
                                ),
                            ),
                        ),
                    ),
                ),
            ),
        );
        // The locks hold until the batch resolves, and release in reverse
        // order of taking.
        let guards: Vec<Box<dyn Send>> = vec![
            Box::new(edge_gate),
            Box::new(ddl),
            Box::new(lease),
            Box::new(order),
        ];
        OwnedPreparedSource {
            storage: Arc::clone(&self.storage),
            registry: Arc::clone(&self.fts_state.commits),
            writes,
            publication,
            queues: Vec::new(),
            guards,
        }
        .execute_admitted(permit)
        .await?;
        self.remove_schema_version(name);
        self.forget_field_rules(name)?;
        match segments {
            Some(segments) => self.columnar.remove_dropped_segments(segments).await,
            None => Ok(()),
        }
    }

    /// The clear of every metric sample of `name`, under the metric
    /// preparation lease. `None` when the metric engine holds no state of
    /// `name`.
    async fn prepare_metric_clear(
        &self,
        name: &str,
    ) -> Result<Option<PreparedTimeseriesMutation>, LiteError> {
        let held = self
            .timeseries
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .holds_collection(name);
        if !held {
            return Ok(None);
        }
        let mut metric = PreparedTimeseriesMutation::prepare(
            Arc::clone(&self.timeseries),
            &self.fts_state.commits,
        )
        .await?;
        metric.candidate.drop_collection(name);
        Ok(Some(metric))
    }

    /// The deletes of every document history version of `name`, of every
    /// latest-version pointer, and of its bitemporal flag.
    async fn document_history_deletes(&self, name: &str) -> Result<Vec<WriteOp>, LiteError> {
        let prefix = coll_prefix(name);
        let storage = self.storage.as_ref();
        let mut deletes = deletes_under(storage, Namespace::DocumentHistory, &prefix).await?;
        deletes.extend(deletes_under(storage, Namespace::LatestVersion, &prefix).await?);
        deletes.push(flags::flag_delete(name));
        Ok(deletes)
    }
}

/// Drops the buffered key-value writes and cached values of a purged
/// collection once its batch commits.
///
/// The purge holds the KV write-order lock until the batch resolves, so no
/// buffered write of the collection flushes or lands in between. A refused
/// batch keeps every buffered write.
struct ForgetKvCollection {
    local: Arc<KvLocalState>,
    collection: String,
}

impl PreparedSourcePublication for ForgetKvCollection {
    fn expose(self, _commit: CommitId) -> PublishNotes {
        self.local.forget_collection(&self.collection);
        PublishNotes::new()
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}

#[cfg(test)]
mod tests {
    //! A purge drops every engine's state of the collection in one batch. A
    //! refused batch leaves all of it, and a reopen keeps the outcome.

    use std::path::Path;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use nodedb_client::{NodeDb, NodeDbGraph};
    use nodedb_types::BoundingBox;
    use nodedb_types::id::NodeId;
    use nodedb_types::text_search::TextSearchParams;
    use nodedb_types::timeseries::MetricSample;

    use crate::engine::timeseries::engine::prepared::PreparedTimeseriesMutation;
    use crate::engine::vector::VectorIndexKey;
    use crate::index::key::collection_defs_prefix;
    use crate::nodedb::LockExt;
    use crate::query::test_storage::{HistoryFaultControl, HistoryFaultStorage};
    use crate::storage::engine::StorageEngine;
    use crate::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault};
    use nodedb_types::Namespace;

    type Db = NodeDbLite<HistoryFaultStorage<PagedbStorageDefault>>;

    /// The fault mode that refuses the next batch deleting a strict row.
    const REFUSE_STRICT_DELETE: u8 = 10;

    const PLACES: &str = "places";

    async fn open(path: &Path) -> (Arc<Db>, Arc<HistoryFaultControl>) {
        let mode = Arc::new(HistoryFaultControl::default());
        let storage = HistoryFaultStorage {
            inner: PagedbStorageDefault::open(path, Encryption::Plaintext)
                .await
                .expect("open storage"),
            mode: Arc::clone(&mode),
        };
        let db = NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                ..LiteConfig::default()
            },
        )
        .await
        .expect("open db");
        (db, mode)
    }

    async fn sql(db: &Db, statement: &str) {
        db.execute_sql(statement, &[])
            .await
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }

    /// A strict collection with a text, a GEOMETRY and a VECTOR column, a
    /// secondary index and two rows; a key-value row, a metric sample and a
    /// graph edge under the same name.
    async fn seed(db: &Db) {
        sql(
            db,
            "CREATE COLLECTION places \
             (id BIGINT NOT NULL PRIMARY KEY, title TEXT, loc GEOMETRY, emb VECTOR(2)) \
             WITH storage = 'strict'",
        )
        .await;
        sql(db, "CREATE INDEX places_title ON places (title)").await;
        for (id, title, at, emb) in [
            (1, "rust guide", 10.0, "1.0, 0.0"),
            (2, "map", 50.0, "0.0, 1.0"),
        ] {
            sql(
                db,
                &format!(
                    "INSERT INTO places (id, title, loc, emb) VALUES ({id}, '{title}', \
                     '{{\"type\":\"Point\",\"coordinates\":[{at:.1},{at:.1}]}}', ARRAY[{emb}])"
                ),
            )
            .await;
        }
        db.kv_put(PLACES, "k", b"v").await.expect("kv_put");
        let guard = db.fts_state.admit_mutation().await.expect("admission");
        let mut metric =
            PreparedTimeseriesMutation::prepare(Arc::clone(&db.timeseries), &db.fts_state.commits)
                .await
                .expect("metric lease");
        metric.candidate.ingest_metric(
            PLACES,
            "cpu",
            vec![("host".into(), "a".into())],
            MetricSample {
                timestamp_ms: 1_000,
                value: 1.0,
            },
        );
        metric
            .commit(
                Arc::clone(&db.storage),
                Arc::clone(&db.fts_state.commits),
                Vec::new(),
                Arc::clone(&db.query_engine.governor),
                Some(guard.permit()),
            )
            .await
            .expect("metric commit");
        guard
            .finish(Ok::<(), crate::error::LiteError>(()))
            .expect("admission ends");
        db.graph_insert_edge(
            PLACES,
            &NodeId::from_validated("a".to_owned()),
            &NodeId::from_validated("b".to_owned()),
            "E",
            None,
        )
        .await
        .expect("edge");
        db.flush().await.expect("flush");
    }

    /// What each engine holds of `places`.
    #[derive(Debug, PartialEq, Eq)]
    struct Held {
        strict: bool,
        rows: usize,
        spatial: usize,
        vectors: usize,
        text: usize,
        stored_defs: usize,
        kv: bool,
        metric: bool,
        csr: bool,
    }

    async fn held(db: &Db) -> Held {
        let strict = db.strict.schema(PLACES).is_some();
        let rows = if strict {
            db.execute_sql("SELECT id FROM places", &[])
                .await
                .expect("select")
                .rows
                .len()
        } else {
            0
        };
        let spatial = {
            let spatial = db.spatial.lock_or_recover();
            let bbox = BoundingBox::new(-180.0, -90.0, 180.0, 90.0);
            spatial.search(PLACES, "loc", &bbox).len()
        };
        let vectors = db
            .vector_state
            .hnsw_indices
            .lock_or_recover()
            .get(&VectorIndexKey::new(PLACES, "emb"))
            .map_or(0, |index| index.live_count());
        let text = db
            .text_search(PLACES, "", "rust", 10, TextSearchParams::default(), None)
            .await
            .map_or(0, |hits| hits.len());
        let stored_defs = db
            .storage
            .scan_prefix(Namespace::Meta, &collection_defs_prefix(PLACES))
            .await
            .expect("scan")
            .len();
        Held {
            strict,
            rows,
            spatial,
            vectors,
            text,
            stored_defs,
            kv: db.kv_get(PLACES, "k").await.expect("kv_get").is_some(),
            metric: db.timeseries.lock_or_recover().holds_collection(PLACES),
            csr: db.csr.lock_or_recover().contains_key(PLACES),
        }
    }

    const WHOLE: Held = Held {
        strict: true,
        rows: 2,
        spatial: 2,
        vectors: 2,
        text: 1,
        stored_defs: 1,
        kv: true,
        metric: true,
        csr: true,
    };

    const GONE: Held = Held {
        strict: false,
        rows: 0,
        spatial: 0,
        vectors: 0,
        text: 0,
        stored_defs: 0,
        kv: false,
        metric: false,
        csr: false,
    };

    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_purge_leaves_every_engine_whole() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("refused.pagedb");
        {
            let (db, mode) = open(&path).await;
            seed(&db).await;
            assert_eq!(held(&db).await, WHOLE);

            mode.store(REFUSE_STRICT_DELETE, Ordering::SeqCst);
            db.query_engine
                .purge_collection_local(PLACES)
                .await
                .expect_err("the refused batch fails the purge");
            assert_eq!(held(&db).await, WHOLE, "a refused purge changes nothing");
            db.shutdown().await;
        }
        let (db, _) = open(&path).await;
        assert_eq!(
            held(&db).await,
            WHOLE,
            "the reopen finds the collection whole"
        );
        db.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_purge_drops_every_engine_and_survives_a_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("purged.pagedb");
        {
            let (db, _) = open(&path).await;
            seed(&db).await;
            assert_eq!(held(&db).await, WHOLE);
            db.query_engine
                .purge_collection_local(PLACES)
                .await
                .expect("purge");
            assert_eq!(held(&db).await, GONE, "the purge leaves nothing");
            db.query_engine
                .purge_collection_local(PLACES)
                .await
                .expect("a repeated purge");
            db.shutdown().await;
        }
        let (db, _) = open(&path).await;
        let reopened = held(&db).await;
        // The edge documents live under their own collection, which the
        // owning database drops, so a reopen rebuilds the CSR from them.
        assert_eq!(
            Held {
                csr: false,
                ..reopened
            },
            GONE,
            "the reopen finds nothing"
        );
        db.shutdown().await;
    }
}
