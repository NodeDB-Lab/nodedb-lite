// SPDX-License-Identifier: Apache-2.0

//! DDL handler for bitemporal schemaless document collections.

use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::document::history::ops::set_bitemporal;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::{StorageEngine, WriteOp};

use super::engine_meta::collection_meta_deletes;

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Handle: `CREATE COLLECTION <name> WITH (bitemporal=true)`
    ///
    /// Persists the bitemporal flag for the collection so that subsequent
    /// `document_put`, `document_get`, and `document_delete` operations route
    /// through the history table.  The underlying schemaless document engine
    /// (CRDT) needs no special setup — the flag alone governs the routing.
    ///
    /// `columns` is the declared column list. It is checked, then stored as
    /// the collection's fields. `crdt` is set for `WITH (crdt=true)`, which
    /// takes no generated column.
    pub(in crate::query) async fn handle_create_bitemporal_document(
        &self,
        name: &str,
        columns: &[(String, String)],
        crdt: bool,
    ) -> Result<QueryResult, LiteError> {
        super::schemaless_columns::check_schemaless_columns(columns, crdt)?;
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            #[cfg(feature = "fts")]
            crate::engine::fts::checkpoint::persist_checkpoint_incomplete(&*self.storage).await?;
            set_bitemporal(&*self.storage, name, true)
                .await
                .map_err(|e| LiteError::Query(e.to_string()))?;

            self.register_document_collection(name, true, crdt, columns)
                .await?;

            Ok(QueryResult {
                columns: vec!["result".into()],
                rows: vec![vec![Value::String(format!(
                    "bitemporal document collection '{name}' created"
                ))]],
                rows_affected: 0,
                command: None,
            })
        }
        .await;
        guard.finish(result)
    }

    /// Handle: `CREATE COLLECTION <name>` with no engine and no flags.
    ///
    /// The plainest form of the statement, and the one a caller writes when
    /// they want the default schemaless document engine. It needs no storage
    /// setup — registering the collection is the whole of it — but it does need
    /// to be registered, or the collection is invisible to the SQL catalog and
    /// to the sync announce until the first write happens to create it
    /// implicitly.
    ///
    /// `columns` is the declared column list. It is checked, then stored as
    /// the collection's fields. `crdt` is set for `WITH (crdt=true)`, which
    /// takes no generated column.
    pub(in crate::query) async fn handle_create_document(
        &self,
        name: &str,
        columns: &[(String, String)],
        crdt: bool,
    ) -> Result<QueryResult, LiteError> {
        super::schemaless_columns::check_schemaless_columns(columns, crdt)?;
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            #[cfg(feature = "fts")]
            crate::engine::fts::checkpoint::persist_checkpoint_incomplete(&*self.storage).await?;
            self.register_document_collection(name, false, crdt, columns)
                .await?;

            Ok(QueryResult {
                columns: vec!["result".into()],
                rows: vec![vec![Value::String(format!(
                    "document collection '{name}' created"
                ))]],
                rows_affected: 0,
                command: None,
            })
        }
        .await;
        guard.finish(result)
    }

    /// Handle: `DROP COLLECTION <name>` for a collection neither the strict
    /// nor the columnar engine holds: a schemaless document or key-value
    /// collection.
    ///
    /// The steps are those of the programmatic `drop_collection`, so the
    /// SQL and API paths leave the store in the same state.
    pub(in crate::query) async fn handle_drop_document(
        &self,
        name: &str,
    ) -> Result<QueryResult, LiteError> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            #[cfg(feature = "fts")]
            self.fts_state
                .persist_collection_tombstone(&*self.storage, name, guard.permit())
                .await?;
            self.drop_document_collection_admitted(
                guard.permit(),
                name,
                collection_meta_deletes(name),
            )
            .await?;

            Ok(QueryResult {
                columns: vec!["result".into()],
                rows: vec![vec![Value::String(format!("collection '{name}' dropped"))]],
                rows_affected: 0,
                command: None,
            })
        }
        .await;
        guard.finish(result)
    }

    /// Drop schemaless or key-value collection `name` in one batch under
    /// `permit`, then drop its text index.
    ///
    /// The batch deletes every document, each with its outbound delta, and
    /// every key-value row. It removes every index on the collection, its
    /// definitions and entries, the vector nodes of its documents, its
    /// R-tree entries and its sparse entries, and commits `metadata`. A
    /// failed batch changes nothing, so the collection stays whole.
    pub(crate) async fn drop_document_collection_admitted(
        &self,
        permit: &TextMutationPermit,
        name: &str,
        metadata: Vec<WriteOp>,
    ) -> Result<(), LiteError> {
        let ids = self
            .crdt
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .list_ids(name);
        self.drop_schemaless_source(permit, name, &ids, metadata)
            .await?;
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

    /// Persist collection metadata and register the name with the CRDT engine.
    ///
    /// `columns` becomes the stored fields: each column's raw type text, as
    /// the column list declares it, in declaration order.
    async fn register_document_collection(
        &self,
        name: &str,
        bitemporal: bool,
        crdt: bool,
        columns: &[(String, String)],
    ) -> Result<(), LiteError> {
        // Persist `CollectionMeta` under `collection:{name}` in `Namespace::Meta`,
        // symmetric with `create_collection` and the KV DDL path. Without this the
        // collection is invisible to two consumers that both read that key:
        //   - `LiteCatalog` (via `load_persisted_collection_metas`), so the SQL
        //     planner resolves `SELECT ... FROM <name>` with the REAL bitemporal
        //     flag instead of "table not found" / a hardcoded non-bitemporal
        //     fallback.
        //   - the sync outbound announce (`get_collection_meta`), so a
        //     `CollectionSchema` frame is emitted before the first delta and the
        //     collection registers on Origin.
        let meta = crate::nodedb::collection::ddl::CollectionMeta {
            name: name.to_string(),
            collection_type: "document".to_string(),
            created_at_ms: crate::runtime::now_millis(),
            fields: columns.to_vec(),
            config_json: None,
            descriptor_json: None,
            bitemporal,
            crdt,
            descriptor_version: 1,
            type_guards: Vec::new(),
        };
        let key = format!("collection:{name}");
        let bytes =
            sonic_rs::to_vec(&meta).map_err(|e| LiteError::Query(format!("serialize: {e}")))?;
        self.storage
            .put(nodedb_types::Namespace::Meta, key.as_bytes(), &bytes)
            .await
            .map_err(|e| LiteError::Query(format!("storage: {e}")))?;
        self.forget_field_rules(name)?;
        self.set_schema_version(name, 1);

        // Also register the collection name in the CRDT engine so the SQL
        // catalog can resolve it immediately for SELECT queries, even before
        // any document has been inserted (Loro's root map has no entry yet).
        self.crdt
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .register_collection(name);
        self.fts_state.commits.snapshots.bump_structural(name);

        Ok(())
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    //! A document DROP removes the documents and every index on the
    //! collection, live and stored, in one batch.

    use std::sync::atomic::Ordering;

    use nodedb_client::NodeDb;
    use nodedb_types::Namespace;

    use crate::NodeDbLite;
    use crate::index::key::collection_defs_prefix;
    use crate::query::test_storage::open_fault_db;
    use crate::storage::engine::StorageEngine;

    /// The fault mode that refuses the next batch deleting a stored index
    /// definition.
    const REFUSE_INDEX_DEF_DELETE: u8 = 11;

    async fn sql<S: StorageEngine>(db: &NodeDbLite<S>, statement: &str) {
        db.execute_sql(statement, &[])
            .await
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }

    /// The index definitions on `collection` the catalog holds.
    fn live_defs<S: StorageEngine>(db: &NodeDbLite<S>, collection: &str) -> usize {
        db.query_engine
            .indexes
            .defs()
            .iter()
            .filter(|def| def.collection == collection)
            .count()
    }

    /// The index definitions on `collection` storage holds.
    async fn stored_defs<S: StorageEngine>(db: &NodeDbLite<S>, collection: &str) -> usize {
        db.storage
            .scan_prefix(Namespace::Meta, &collection_defs_prefix(collection))
            .await
            .expect("scan")
            .len()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_document_drop_removes_every_index_in_one_batch() {
        let (db, mode) = open_fault_db().await;
        sql(&db, "CREATE COLLECTION notes").await;
        sql(
            &db,
            "INSERT INTO notes (id, title) VALUES ('n1', 'rust guide')",
        )
        .await;
        sql(&db, "CREATE INDEX notes_title ON notes (title)").await;
        // A document index definition is stored with the next flush.
        db.flush().await.expect("flush");
        assert_eq!(live_defs(&db, "notes"), 1);
        assert_eq!(stored_defs(&db, "notes").await, 1);

        // The documents and the index definition leave in one batch, so a
        // refused batch keeps both.
        mode.store(REFUSE_INDEX_DEF_DELETE, Ordering::SeqCst);
        db.execute_sql("DROP COLLECTION notes", &[])
            .await
            .expect_err("the refused batch fails the drop");
        assert!(
            db.document_get("notes", "n1")
                .await
                .expect("document_get")
                .is_some(),
            "the document left without its index"
        );
        assert_eq!(live_defs(&db, "notes"), 1);
        assert_eq!(stored_defs(&db, "notes").await, 1);

        sql(&db, "DROP COLLECTION notes").await;
        assert!(
            db.document_get("notes", "n1")
                .await
                .expect("document_get")
                .is_none(),
            "the document stayed"
        );
        assert_eq!(live_defs(&db, "notes"), 0);
        assert_eq!(stored_defs(&db, "notes").await, 0);
    }
}
