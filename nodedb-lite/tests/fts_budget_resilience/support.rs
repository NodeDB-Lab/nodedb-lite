// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{EngineId, LiteConfig, NodeDbLite, PagedbStorageMem, StorageEngine};
use nodedb_mem::ScopedMemory;
use nodedb_types::document::Document;
use nodedb_types::error::NodeDbError;
use nodedb_types::text_search::TextSearchParams;
use nodedb_types::{DatabaseId, TenantId, Value};

pub(super) fn mem_config(
    memory_budget: usize,
    fts_percent: usize,
    sync_enabled: bool,
) -> LiteConfig {
    let mut cfg = LiteConfig {
        auto_flush_ms: 0,
        sync_enabled,
        memory_budget,
        fts_percent,
        ..LiteConfig::default()
    };
    let delta = fts_percent.saturating_sub(LiteConfig::default().fts_percent);
    if delta > 0 {
        cfg.hnsw_percent = cfg.hnsw_percent.saturating_sub(delta);
    } else {
        let freed = LiteConfig::default().fts_percent - fts_percent;
        cfg.query_percent += freed;
    }
    cfg
}

pub(super) fn doc_with(id: &str, fields: &[(&str, &str)]) -> Document {
    let mut doc = Document::new(id);
    for (k, v) in fields {
        doc.set(*k, Value::String((*v).into()));
    }
    doc
}

pub(super) fn unique_vocab_text(prefix: &str, count: usize) -> String {
    (0..count)
        .map(|i| format!("{prefix}_{i:04}"))
        .collect::<Vec<_>>()
        .join(" ")
}

pub(super) async fn open_mem(config: LiteConfig) -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("open mem storage");
    NodeDbLite::open_with_config(storage, config)
        .await
        .expect("open db")
}

pub(super) async fn suspend_big_collection<S: StorageEngine>(db: &NodeDbLite<S>) -> usize {
    let mut written = 0usize;
    for i in 0..32 {
        let id = format!("b{i}");
        let body = format!(
            "titlemarker {}",
            unique_vocab_text(&format!("bigtok{i}"), 120)
        );
        db.document_put(
            "big",
            doc_with(&id, &[("title", "narrowtoken"), ("body", &body)]),
        )
        .await
        .expect("document_put into big must succeed even when FTS suspends");
        written += 1;
        if db
            .health()
            .engines
            .fts_degraded_collections
            .iter()
            .any(|c| c == "big")
        {
            break;
        }
    }
    assert!(
        db.health()
            .engines
            .fts_degraded_collections
            .iter()
            .any(|c| c == "big"),
        "expected 'big' to suspend within budget"
    );
    written
}

pub(super) fn scope_mem<S: StorageEngine>(db: &NodeDbLite<S>, engine: EngineId) -> ScopedMemory {
    ScopedMemory::new(
        Arc::clone(db.governor()),
        DatabaseId::DEFAULT,
        TenantId::new(0),
        engine,
    )
}

pub(super) async fn search_hits<S: StorageEngine>(
    db: &NodeDbLite<S>,
    collection: &str,
    field: &str,
    query: &str,
) -> Result<Vec<String>, NodeDbError> {
    Ok(db
        .text_search(
            collection,
            field,
            query,
            10,
            TextSearchParams::default(),
            None,
        )
        .await?
        .into_iter()
        .map(|r| r.id)
        .collect())
}

pub(super) fn assert_fts_suspended_error(err: &impl std::fmt::Display) {
    let msg = err.to_string();
    assert!(
        msg.contains("full-text search failed") && msg.contains("suspended"),
        "expected explicit FtsSearch suspension error, got: {msg}"
    );
}
