// SPDX-License-Identifier: Apache-2.0

//! Public row ids at the boundary of a `NodeDb` vector search.
//!
//! A vector index of a strict or columnar collection keys each row by its
//! storage identity. A vector search answers the row's primary-key id, as a
//! text search does, and takes allowed ids in that form. The index keeps its
//! storage identities. A schemaless document id is public already.

use std::collections::HashSet;

use nodedb_types::error::NodeDbResult;
use nodedb_types::result::SearchResult;

use crate::nodedb::NodeDbLite;
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> NodeDbLite<S> {
    /// The ids `allowed` names in `collection`, as its vector indexes key
    /// them: the storage identity of each row whose primary-key id `allowed`
    /// holds, and each id of `allowed` itself, since an explicit vector
    /// write names any id. `None` when `allowed` is `None`, or when the
    /// collection keys its rows by public id already.
    pub(super) async fn index_allowed_ids(
        &self,
        collection: &str,
        allowed: Option<&HashSet<String>>,
    ) -> NodeDbResult<Option<HashSet<String>>> {
        #[cfg(feature = "sql")]
        {
            let native = crate::query::text_index::native_text_allowed_ids(
                &self.query_engine,
                collection,
                allowed,
            )
            .await?;
            Ok(native.map(|mut ids| {
                ids.extend(allowed.into_iter().flatten().cloned());
                ids
            }))
        }
        #[cfg(not(feature = "sql"))]
        {
            let _ = (collection, allowed);
            Ok(None)
        }
    }

    /// Replace the storage identity of each of `hits` with its row's
    /// primary-key id. A hit whose id names no row keeps it.
    pub(super) async fn publish_hit_ids(
        &self,
        collection: &str,
        hits: &mut [SearchResult],
    ) -> NodeDbResult<()> {
        #[cfg(feature = "sql")]
        {
            let mut ids: Vec<String> = hits
                .iter_mut()
                .map(|hit| std::mem::take(&mut hit.id))
                .collect();
            let published = crate::query::text_index::publish_native_ids(
                &self.query_engine,
                collection,
                &mut ids,
            )
            .await;
            for (hit, id) in hits.iter_mut().zip(ids) {
                hit.id = id;
            }
            published.map_err(Into::into)
        }
        #[cfg(not(feature = "sql"))]
        {
            let _ = (collection, hits);
            Ok(())
        }
    }
}

#[cfg(all(test, feature = "sql"))]
mod tests {
    use nodedb_client::NodeDb;
    use nodedb_physical::physical_plan::{PhysicalPlan, VectorOp};
    use nodedb_types::filter::MetadataFilter;
    use nodedb_types::result::SearchResult;
    use nodedb_types::value::Value;

    use crate::query::physical_visitor::LiteDataPlaneVisitor;
    use crate::{NodeDbLite, PagedbStorageMem};

    async fn open() -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        NodeDbLite::open(storage).await.unwrap()
    }

    fn ids(hits: &[SearchResult]) -> Vec<&str> {
        hits.iter().map(|hit| hit.id.as_str()).collect()
    }

    #[tokio::test]
    async fn a_filtered_columnar_vector_search_judges_the_stored_rows() {
        let db = open().await;
        db.execute_sql(
            "CREATE COLLECTION c (id TEXT NOT NULL PRIMARY KEY, tag TEXT) WITH storage = 'columnar'",
            &[],
        )
        .await
        .unwrap();
        db.execute_sql(
            "INSERT INTO c (id, tag) VALUES ('r1', 'keep'), ('r2', 'skip')",
            &[],
        )
        .await
        .unwrap();
        // No columnar write indexes a row's vector, so the test binds each
        // row's vector under the storage identity the index keys a row by.
        for (id, tag, vector) in [("r1", "keep", [1.0, 0.0]), ("r2", "skip", [0.9, 0.1])] {
            let row = [Value::String(id.into()), Value::String(tag.into())];
            let stored = db.columnar.storage_id_for_row("c", &row).unwrap();
            db.vector_insert("c", &stored, &vector, None).await.unwrap();
        }
        let keep = MetadataFilter::eq("tag", "keep");
        let kept = db
            .vector_search("c", &[1.0, 0.0], 10, Some(&keep), None)
            .await
            .unwrap();
        assert_eq!(ids(&kept), ["r1"]);
        let skip = MetadataFilter::eq("tag", "skip");
        let skipped = db
            .vector_search("c", &[1.0, 0.0], 10, Some(&skip), None)
            .await
            .unwrap();
        assert_eq!(ids(&skipped), ["r2"]);
    }

    #[tokio::test]
    async fn a_filtered_physical_strict_vector_search_judges_the_stored_rows() {
        let db = open().await;
        db.execute_sql(
            "CREATE COLLECTION items (id BIGINT NOT NULL PRIMARY KEY, tag TEXT, emb VECTOR(2)) \
             WITH storage = 'strict'",
            &[],
        )
        .await
        .unwrap();
        db.execute_sql(
            "INSERT INTO items (id, tag, emb) VALUES (1, 'keep', ARRAY[1.0, 0.0]), \
             (2, 'skip', ARRAY[0.9, 0.1]), (3, 'keep', ARRAY[0.0, 1.0])",
            &[],
        )
        .await
        .unwrap();
        let filter = vec![nodedb_query::scan_filter::ScanFilter {
            field: "tag".into(),
            op: nodedb_query::scan_filter::FilterOp::Eq,
            value: Value::String("keep".into()),
            clauses: Vec::new(),
            expr: None,
        }];
        let plan = PhysicalPlan::Vector(VectorOp::Search {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "items",
            ),
            query_vector: vec![1.0, 0.0],
            top_k: Some(10),
            ef_search: 64,
            metric: Some(nodedb_types::vector_distance::DistanceMetric::L2),
            filter_bitmap: None,
            field_name: "emb".into(),
            rls_filters: Vec::new(),
            filters: zerompk::to_msgpack_vec(&filter).unwrap(),
            inline_prefilter_plan: None,
            ann_options: nodedb_types::VectorAnnOptions::default(),
            skip_payload_fetch: false,
            payload_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
        });
        let mut visitor = LiteDataPlaneVisitor::new(&db.query_engine);
        let result = nodedb_physical::dispatch(&mut visitor, &plan)
            .unwrap()
            .await
            .unwrap();
        let ids: Vec<Value> = result
            .rows
            .into_iter()
            .map(|mut row| row.remove(0))
            .collect();
        assert_eq!(ids, [Value::String("1".into()), Value::String("3".into())]);
    }
}
