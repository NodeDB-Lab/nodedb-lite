// SPDX-License-Identifier: Apache-2.0

use nodedb_client::NodeDb;
use nodedb_types::value::Value;

use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

/// Repeated overwrites of one key leave history the flush purges, so
/// the stored rows stay bounded on a collection that is not bitemporal.
#[tokio::test]
async fn flush_purges_overwritten_versions() {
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
    db.execute_sql(
        "CREATE COLLECTION gauges (id BIGINT NOT NULL PRIMARY KEY, v BIGINT) \
         WITH storage = 'columnar'",
        &[],
    )
    .await
    .expect("create");

    let columnar = db.columnar_engine();
    for round in 0..5i64 {
        for v in 0..200i64 {
            db.columnar_insert("gauges", &[Value::Integer(1), Value::Integer(v)])
                .await
                .expect("insert");
        }
        columnar.flush_collection("gauges").await.expect("segment");
        db.flush().await.expect("flush");
        assert!(
            columnar.row_count("gauges").expect("row count") <= 1,
            "round {round}: the purge keeps only the current version, held {}",
            columnar.row_count("gauges").expect("row count")
        );
    }
    let rows = columnar.list_rows("gauges").await.expect("rows");
    assert_eq!(rows, vec![vec![Value::Integer(1), Value::Integer(199)]]);
}

/// Overwrites of one vector and one geometry end the old entries. The
/// flush purges them on a plain collection and keeps them on a
/// bitemporal one.
#[tokio::test]
async fn flush_bounds_vector_and_rtree_versions() {
    use crate::nodedb::lock_ext::LockExt;
    use nodedb_types::geometry::{Geometry, SridGeometry};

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
    db.execute_sql("CREATE COLLECTION kept WITH (bitemporal=true)", &[])
        .await
        .expect("create");
    for collection in ["plain", "kept"] {
        for round in 0..5 {
            let v = round as f32;
            db.vector_insert(collection, "a", &[v, 1.0], None)
                .await
                .expect("vector");
            let point = SridGeometry::wgs84(Geometry::point(f64::from(v), 1.0));
            db.spatial_insert(collection, "loc", "a", &point)
                .await
                .expect("geometry");
        }
    }
    let spans = |c: &str| {
        db.vector_state
            .node_spans
            .lock_or_recover()
            .index(&crate::engine::vector::VectorIndexKey::new(c, ""))
            .map_or(0, |s| s.len())
    };
    let ended = |c: &str| db.spatial.lock_or_recover().ended_len(c, "loc");
    assert_eq!(spans("plain"), 5);
    assert_eq!(ended("plain"), 4);

    db.flush().await.expect("flush");
    assert_eq!(spans("plain"), 0, "the purge drops every plain version");
    assert_eq!(ended("plain"), 0);
    assert_eq!(
        spans("kept"),
        5,
        "a bitemporal collection keeps its history"
    );
    assert_eq!(ended("kept"), 4);
}

/// A text write on a collection that is not bitemporal stamps its
/// ordinal: a cut before it misses the new text, and a cut between two
/// writes reads the replaced text. The flush purges the replaced text.
/// A bitemporal collection keeps it.
#[tokio::test]
async fn flush_purges_the_text_a_plain_write_ended() {
    use std::collections::HashSet;
    use std::time::Duration;

    use nodedb_types::document::Document;
    use nodedb_types::text_search::TextSearchParams;

    use crate::engine::fts::manager::CutScope;
    use crate::nodedb::lock_ext::LockExt;
    use crate::runtime::system_ordinal_now;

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
    db.execute_sql("CREATE COLLECTION kept WITH (bitemporal=true)", &[])
        .await
        .expect("create");
    let put = |collection: &'static str, body: &'static str| {
        let mut doc = Document::new("a");
        doc.set("body", Value::String(body.into()));
        db.document_put(collection, doc)
    };
    let pause = || tokio::time::sleep(Duration::from_millis(2));
    let before = system_ordinal_now();
    pause().await;
    for collection in ["plain", "kept"] {
        put(collection, "alpha").await.expect("put");
    }
    pause().await;
    let cut = system_ordinal_now();
    pause().await;
    for collection in ["plain", "kept"] {
        put(collection, "beta").await.expect("put");
    }
    let found = |collection: &str, query: &str, at: i64| -> Vec<String> {
        let allowed = HashSet::from(["a".to_owned()]);
        let params = TextSearchParams::default();
        db.fts_state
            .manager
            .lock_or_recover()
            .search_at(
                collection,
                "",
                query,
                10,
                CutScope {
                    params: &params,
                    allowed: Some(&allowed),
                    at,
                },
            )
            .expect("search")
            .into_iter()
            .map(|hit| hit.doc_id)
            .collect()
    };
    for collection in ["plain", "kept"] {
        assert!(
            found(collection, "alpha", before).is_empty(),
            "{collection}: a cut before the write misses its text"
        );
        assert_eq!(found(collection, "alpha", cut), ["a"], "{collection}");
        assert!(found(collection, "beta", cut).is_empty(), "{collection}");
    }

    db.flush().await.expect("flush");
    let now = system_ordinal_now();
    assert!(
        found("plain", "alpha", cut).is_empty(),
        "the flush purges the replaced text"
    );
    assert_eq!(found("plain", "beta", now), ["a"]);
    assert_eq!(
        found("kept", "alpha", cut),
        ["a"],
        "a bitemporal collection keeps its text history"
    );
    assert_eq!(found("kept", "beta", now), ["a"]);
}

async fn plain_db() -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open")
}

/// A capture after a write reads at or above the write's ordinal and never above the clock.
#[tokio::test]
async fn a_capture_after_a_write_covers_its_ordinals() {
    use nodedb_types::document::Document;

    use crate::runtime::system_ordinal_now;
    use crate::storage::engine::StorageEngine;

    let db = plain_db().await;
    let before = system_ordinal_now();
    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    let mut doc = Document::new("a");
    doc.set("body", Value::String("alpha".into()));
    db.document_put("plain", doc).await.expect("put");
    let pin = db
        .storage
        .begin_snapshot_read(&db.fts_state.commits.snapshots)
        .await
        .expect("pin");
    assert!(
        pin.cut().ordinal > before,
        "{} > {before}",
        pin.cut().ordinal
    );
    assert!(pin.cut().ordinal <= system_ordinal_now());
}

/// An open pin holds the text purge at its ordinal. The purge runs once the pin drops.
#[tokio::test]
async fn a_pin_holds_the_flush_purge_of_text() {
    use std::collections::HashSet;

    use nodedb_types::document::Document;
    use nodedb_types::text_search::TextSearchParams;

    use crate::engine::fts::manager::CutScope;
    use crate::nodedb::lock_ext::LockExt;
    use crate::storage::engine::StorageEngine;

    let db = plain_db().await;
    let put = |body: &'static str| {
        let mut doc = Document::new("a");
        doc.set("body", Value::String(body.into()));
        db.document_put("plain", doc)
    };
    let found = |query: &str, at: i64| -> Vec<String> {
        let allowed = HashSet::from(["a".to_owned()]);
        let params = TextSearchParams::default();
        db.fts_state
            .manager
            .lock_or_recover()
            .search_at(
                "plain",
                "",
                query,
                10,
                CutScope {
                    params: &params,
                    allowed: Some(&allowed),
                    at,
                },
            )
            .expect("search")
            .into_iter()
            .map(|hit| hit.doc_id)
            .collect()
    };
    put("alpha").await.expect("put");
    let pin = db
        .storage
        .begin_snapshot_read(&db.fts_state.commits.snapshots)
        .await
        .expect("pin");
    let at = pin.cut().ordinal;
    assert_eq!(found("alpha", at), ["a"]);
    put("beta").await.expect("put");

    db.flush().await.expect("flush");
    assert_eq!(found("alpha", at), ["a"], "the pin holds the replaced text");
    assert!(found("beta", at).is_empty());

    drop(pin);
    db.flush().await.expect("flush");
    assert!(
        found("alpha", at).is_empty(),
        "the flush purges the replaced text once the pin drops"
    );
}

/// An open pin holds the columnar version purge of a collection that is not bitemporal.
#[tokio::test]
async fn a_pin_holds_the_columnar_purge() {
    use crate::storage::engine::StorageEngine;

    let db = plain_db().await;
    db.execute_sql(
        "CREATE COLLECTION gauges (id BIGINT NOT NULL PRIMARY KEY, v BIGINT) \
         WITH storage = 'columnar'",
        &[],
    )
    .await
    .expect("create");
    let columnar = db.columnar_engine();
    db.columnar_insert("gauges", &[Value::Integer(1), Value::Integer(0)])
        .await
        .expect("insert");
    let pin = db
        .storage
        .begin_snapshot_read(&db.fts_state.commits.snapshots)
        .await
        .expect("pin");
    for v in 1..20i64 {
        db.columnar_insert("gauges", &[Value::Integer(1), Value::Integer(v)])
            .await
            .expect("insert");
    }
    columnar.flush_collection("gauges").await.expect("segment");
    db.flush().await.expect("flush");
    assert!(
        columnar.row_count("gauges").expect("row count") > 1,
        "the pin holds the versions written after it"
    );

    drop(pin);
    db.flush().await.expect("flush");
    assert!(columnar.row_count("gauges").expect("row count") <= 1);
}

/// An open pin holds the purge of ended vector nodes and R-tree entries.
#[tokio::test]
async fn a_pin_holds_the_flush_purge_of_vectors_and_rtrees() {
    use nodedb_types::geometry::{Geometry, SridGeometry};

    use crate::nodedb::lock_ext::LockExt;
    use crate::storage::engine::StorageEngine;

    let db = plain_db().await;
    let write = |round: u8| {
        let db = &db;
        async move {
            let v = f32::from(round);
            db.vector_insert("plain", "a", &[v, 1.0], None)
                .await
                .expect("vector");
            let point = SridGeometry::wgs84(Geometry::point(f64::from(v), 1.0));
            db.spatial_insert("plain", "loc", "a", &point)
                .await
                .expect("geometry");
        }
    };
    let spans = || {
        db.vector_state
            .node_spans
            .lock_or_recover()
            .index(&crate::engine::vector::VectorIndexKey::new("plain", ""))
            .map_or(0, |s| s.len())
    };
    let ended = || db.spatial.lock_or_recover().ended_len("plain", "loc");

    write(0).await;
    write(1).await;
    let pin = db
        .storage
        .begin_snapshot_read(&db.fts_state.commits.snapshots)
        .await
        .expect("pin");
    for round in 2..5 {
        write(round).await;
    }
    db.flush().await.expect("flush");
    assert!(spans() > 0, "the pin holds the vector versions it reads");
    assert!(ended() > 0, "the pin holds the R-tree entries it reads");
    assert_eq!(
        db.purge_vector_versions().await.expect("purge"),
        0,
        "a vector purge under the pin drops nothing more"
    );

    drop(pin);
    db.flush().await.expect("flush");
    assert_eq!(
        spans(),
        0,
        "the purge drops every plain version once the pin drops"
    );
    assert_eq!(ended(), 0);
}

/// An open pin holds the sparse version purge at its ordinal, and dropping it lets flush purge plain collections while keeping bitemporal ones.
#[tokio::test]
async fn a_pin_holds_the_flush_purge_of_sparse_versions() {
    use crate::nodedb::lock_ext::LockExt;
    use crate::storage::engine::StorageEngine;
    use crate::storage::pinned_read::SharedPin;
    use crate::storage::snapshot_scope::with_snapshot_scope;

    let db = plain_db().await;
    db.execute_sql("CREATE COLLECTION kept WITH (bitemporal=true)", &[])
        .await
        .expect("create kept");
    for collection in ["plain", "kept"] {
        db.sparse_insert(collection, "emb", "a", &[(1, 1.0)])
            .await
            .expect("sparse insert");
    }

    let pin = SharedPin::new(
        db.storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .expect("pin"),
    );

    for collection in ["plain", "kept"] {
        db.sparse_insert(collection, "emb", "a", &[(2, 2.0)])
            .await
            .expect("sparse overwrite");
    }

    let ended = |collection: &str| {
        db.sparse_state
            .manager
            .lock_or_recover()
            .ended_len(collection, "emb")
    };
    assert_eq!(ended("plain"), 1);
    assert_eq!(ended("kept"), 1);

    db.flush().await.expect("flush while pinned");
    assert_eq!(
        ended("plain"),
        1,
        "open pin holds the replaced sparse version"
    );
    assert_eq!(ended("kept"), 1);

    with_snapshot_scope(SharedPin::clone(&pin), async {
        assert_eq!(
            db.sparse_search("plain", "emb", &[(1, 1.0)], 10)
                .await
                .expect("pinned dim 1"),
            vec![("a".into(), 1.0)]
        );
        assert!(
            db.sparse_search("plain", "emb", &[(2, 1.0)], 10)
                .await
                .expect("pinned dim 2")
                .is_empty()
        );
    })
    .await;

    drop(pin);
    db.flush().await.expect("flush after pin drops");
    assert_eq!(
        ended("plain"),
        0,
        "plain ended sparse versions purge once pin drops"
    );
    assert_eq!(
        ended("kept"),
        1,
        "bitemporal sparse history stays after purge"
    );
    db.shutdown().await;
}
