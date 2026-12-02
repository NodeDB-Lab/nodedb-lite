// SPDX-License-Identifier: Apache-2.0

//! Snapshot cut isolation tests for HNSW vector search at `O_C`.

use nodedb_client::NodeDb;
use nodedb_types::collection_config::VectorPrimaryConfig;
use nodedb_types::document::Document;
use nodedb_types::error::ErrorCode;
use nodedb_types::filter::MetadataFilter;
use nodedb_types::{Value, VectorAnnOptions, VectorQuantization};

use super::VectorIndexKey;
use super::search::{
    AnnTuning, SearchFilter, VectorSearchRequest, run_vector_search, run_vector_search_at,
};
use crate::nodedb::LockExt;
use crate::storage::engine::StorageEngine;
use crate::storage::pinned_read::SharedPin;
use crate::storage::snapshot_scope::with_snapshot_scope;
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

fn doc(id: &str, text: &str) -> Document {
    let mut document = Document::new(id);
    document.set("body", Value::String(text.to_owned()));
    document
}

#[tokio::test]
async fn nodedb_vector_snapshot_isolates_api_sql_and_clamps_cuts() {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open");

    db.execute_sql("CREATE COLLECTION vec_docs WITH (bitemporal=true)", &[])
        .await
        .expect("create bitemporal vec_docs");

    db.document_put_with_vector(
        "vec_docs",
        doc("d1", "pre_d1"),
        "vec_docs",
        "d1",
        &[1.0, 0.0, 0.0, 0.0],
    )
    .await
    .expect("put d1");
    db.document_put_with_vector(
        "vec_docs",
        doc("d2", "pre_d2"),
        "vec_docs",
        "d2",
        &[0.0, 1.0, 0.0, 0.0],
    )
    .await
    .expect("put d2");

    let pin = SharedPin::new(
        db.storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .expect("pin"),
    );

    // Post-capture overwrite, delete, and insert.
    db.document_put_with_vector(
        "vec_docs",
        doc("d1", "post_d1"),
        "vec_docs",
        "d1",
        &[0.0, 0.0, 1.0, 0.0],
    )
    .await
    .expect("overwrite d1");
    db.vector_delete("vec_docs", "d2")
        .await
        .expect("vector delete d2");
    db.document_delete("vec_docs", "d2")
        .await
        .expect("doc delete d2");
    db.document_put_with_vector(
        "vec_docs",
        doc("d3", "post_d3"),
        "vec_docs",
        "d3",
        &[1.0, 0.0, 0.0, 0.0],
    )
    .await
    .expect("insert d3");
    db.flush().await.expect("flush while pinned");

    let key = VectorIndexKey::new("vec_docs", "");
    with_snapshot_scope(SharedPin::clone(&pin), async {
        let hits_x = db
            .vector_search("vec_docs", &[1.0, 0.0, 0.0, 0.0], 10, None, None)
            .await
            .expect("vector search x");
        let mut x_ids: Vec<String> = hits_x.iter().map(|hit| hit.id.clone()).collect();
        x_ids.sort();
        assert_eq!(x_ids, ["d1", "d2"]);
        assert_eq!(hits_x[0].id, "d1");
        assert_eq!(
            hits_x[0].metadata.get("body"),
            Some(&Value::String("pre_d1".into()))
        );

        let hits_y = db
            .vector_search("vec_docs", &[0.0, 1.0, 0.0, 0.0], 10, None, None)
            .await
            .expect("vector search y");
        assert_eq!(hits_y[0].id, "d2");
        assert_eq!(
            hits_y[0].metadata.get("body"),
            Some(&Value::String("pre_d2".into()))
        );

        let pre_filter = MetadataFilter::eq("body", "pre_d1");
        let filtered = db
            .vector_search(
                "vec_docs",
                &[1.0, 0.0, 0.0, 0.0],
                10,
                Some(&pre_filter),
                None,
            )
            .await
            .expect("filtered snapshot search");
        assert_eq!(
            filtered
                .iter()
                .map(|hit| hit.id.as_str())
                .collect::<Vec<_>>(),
            ["d1"]
        );
        let post_filter = MetadataFilter::eq("body", "post_d1");
        assert!(
            db.vector_search(
                "vec_docs",
                &[1.0, 0.0, 0.0, 0.0],
                10,
                Some(&post_filter),
                None
            )
            .await
            .expect("post metadata hidden")
            .is_empty()
        );

        let clamped = run_vector_search_at(
            &db.vector_state,
            VectorSearchRequest {
                index_key: &key,
                collection: "vec_docs",
                query: &[1.0, 0.0, 0.0, 0.0],
                k: 10,
                filter: SearchFilter::default(),
                tuning: AnnTuning::default(),
                skip_payload_fetch: false,
            },
            i64::MAX,
        )
        .await
        .expect("clamped search_at");
        let mut clamped_ids: Vec<String> = clamped.into_iter().map(|hit| hit.id).collect();
        clamped_ids.sort();
        assert_eq!(clamped_ids, ["d1", "d2"]);
    })
    .await;

    let latest = db
        .vector_search("vec_docs", &[1.0, 0.0, 0.0, 0.0], 10, None, None)
        .await
        .expect("latest vector search");
    assert_eq!(latest[0].id, "d3");
    assert!(latest.iter().all(|hit| hit.id != "d2"));

    db.fts_state.commits.snapshots.bump_structural("vec_docs");
    with_snapshot_scope(pin, async {
        let err = db
            .vector_search("vec_docs", &[1.0, 0.0, 0.0, 0.0], 10, None, None)
            .await
            .expect_err("structural invalidation");
        assert_eq!(err.code(), ErrorCode::WRITE_CONFLICT);
    })
    .await;
    db.shutdown().await;
}

#[tokio::test]
async fn vector_snapshot_forces_fp32_rerank_when_revived_under_quantized_sidecar() {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open");

    let mut va = vec![0.0_f32; 16];
    va[0] = 1.0;
    let mut vb = vec![0.0_f32; 16];
    vb[1] = 1.0;
    let mut vc = vec![0.0_f32; 16];
    vc[2] = 1.0;
    let mut vd = vec![0.0_f32; 16];
    vd[3] = 1.0;

    db.vector_insert("qv", "a", &va, None)
        .await
        .expect("insert a");
    db.vector_insert("qv", "b", &vb, None)
        .await
        .expect("insert b");
    db.vector_insert("qv", "d", &vd, None)
        .await
        .expect("insert d");

    let pin = SharedPin::new(
        db.storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .expect("pin"),
    );

    // Overwrite `a`: ends its pre-capture node (0) while inserting a fresh node for `a`.
    db.vector_insert("qv", "a", &vc, None)
        .await
        .expect("overwrite a");

    // Register Sq8 so quantized search installs a live-only sidecar (omitting ended node 0).
    let key = VectorIndexKey::new("qv", "");
    db.vector_state.per_index_config.lock_or_recover().insert(
        key.clone(),
        VectorPrimaryConfig {
            dim: 16,
            quantization: VectorQuantization::Sq8,
            ..Default::default()
        },
    );
    let opts = VectorAnnOptions {
        quantization: Some(VectorQuantization::Sq8),
        ..Default::default()
    };

    with_snapshot_scope(SharedPin::clone(&pin), async {
        let hits = run_vector_search(
            &db.vector_state,
            &db.crdt,
            VectorSearchRequest {
                index_key: &key,
                collection: "qv",
                query: &va,
                k: 2,
                filter: SearchFilter::default(),
                tuning: AnnTuning {
                    options: Some(&opts),
                    metric: None,
                    ef_search: None,
                },
                skip_payload_fetch: false,
            },
        )
        .await
        .expect("revived quantized search must fall back to FP32 rerank");
        assert!(!hits.is_empty());
        assert_eq!(hits[0].id, "a");
        assert!(
            hits[0].distance < 1e-4,
            "expected exact distance for revived `a`, got {}",
            hits[0].distance
        );
    })
    .await;

    db.fts_state.commits.snapshots.bump_structural("qv");
    with_snapshot_scope(pin, async {
        let err = run_vector_search(
            &db.vector_state,
            &db.crdt,
            VectorSearchRequest {
                index_key: &key,
                collection: "qv",
                query: &va,
                k: 2,
                filter: SearchFilter::default(),
                tuning: AnnTuning::default(),
                skip_payload_fetch: false,
            },
        )
        .await
        .expect_err("invalidated collection");
        assert_eq!(err.code(), ErrorCode::WRITE_CONFLICT);
    })
    .await;
    db.shutdown().await;
}
