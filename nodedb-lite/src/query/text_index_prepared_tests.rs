// SPDX-License-Identifier: Apache-2.0

//! Derived source candidates reserve outbound entries without acquiring queue IO.

use super::*;
use std::sync::Arc;

use crate::storage::pagedb_storage::PagedbStorageMem;
use crate::storage::publish_hook::UNNUMBERED_COMMIT;
use crate::sync::FtsOutbound;

#[test]
fn prepared_derived_publication_owns_send_state() {
    fn assert_send_static<T: Send + 'static>() {}
    assert_send_static::<PreparedDerivedPublication<PagedbStorageMem>>();
}

#[tokio::test]
async fn multiple_graph_candidates_have_no_text_contributions() {
    let mut engine = crate::query::engine::test_engine().await;
    let queue = Arc::new(
        FtsOutbound::open(Arc::clone(&engine.storage))
            .await
            .unwrap(),
    );
    engine.set_fts_outbound(Arc::clone(&queue));
    let mut candidates = Vec::new();
    for collection in ["__edges__first", "__edges__second"] {
        candidates.push(
            prepare_derived_publication(
                &engine,
                collection,
                &[("edge", Some(Value::String("label".into())))],
                TextStamp::UNVERSIONED,
                true,
                |_| Ok(None),
            )
            .await
            .unwrap(),
        );
    }
    assert!(
        candidates
            .iter_mut()
            .all(|candidate| candidate.take_outbound().is_none())
    );
    assert_eq!(queue.pending_index_count().await.unwrap(), 0);
    assert_eq!(queue.pending_delete_count().await.unwrap(), 0);
}

#[tokio::test]
async fn a_local_candidate_keeps_text_without_an_outbound_contribution() {
    let mut engine = crate::query::engine::test_engine().await;
    let queue = Arc::new(
        FtsOutbound::open(Arc::clone(&engine.storage))
            .await
            .unwrap(),
    );
    engine.set_fts_outbound(Arc::clone(&queue));
    let row = Value::Object(std::collections::HashMap::from([(
        "body".into(),
        Value::String("private".into()),
    )]));
    let mut candidate = prepare_derived_publication(
        &engine,
        "docs",
        &[("d", Some(row))],
        TextStamp::UNVERSIONED,
        false,
        |_| Ok(None),
    )
    .await
    .unwrap();
    assert!(candidate.take_outbound().is_none());
    candidate.expose(UNNUMBERED_COMMIT).handle();
    assert_eq!(queue.pending_index_count().await.unwrap(), 0);
    let hits = engine
        .fts_state
        .manager
        .lock()
        .unwrap()
        .search("docs", "", "private", 10, &Default::default())
        .unwrap();
    assert_eq!(hits.len(), 1);
}

#[tokio::test]
async fn strict_text_publication_preserves_document_engine_unique_claims() {
    use crate::index::{IndexDef, IndexEngine, canonical_field};
    use std::collections::HashMap;

    let engine = crate::query::engine::test_engine().await;
    let (path, is_array) = canonical_field("email");
    let definition = Arc::new(IndexDef {
        name: "email".into(),
        collection: "rows".into(),
        path,
        unique: true,
        case_insensitive: false,
        is_array,
        predicate: None,
        engine: IndexEngine::Document,
    });
    let fields = |body: &str| {
        Value::Object(HashMap::from([
            ("email".into(), Value::String("shared".into())),
            ("body".into(), Value::String(body.into())),
        ]))
    };
    engine
        .indexes
        .install(
            Arc::clone(&definition),
            [("document".into(), fields("old"))],
        )
        .unwrap();

    let strict = prepare_strict_derived_publication(
        &engine,
        "rows",
        &[("strict", Some(fields("strictfresh")))],
        TextStamp::UNVERSIONED,
        false,
    )
    .await
    .unwrap();
    strict.expose(UNNUMBERED_COMMIT).handle();

    assert_eq!(
        engine
            .indexes
            .lookup_eq(&definition, &Value::String("shared".into())),
        ["document"],
    );
    let hits = engine
        .fts_state
        .manager
        .lock()
        .unwrap()
        .search("rows", "", "strictfresh", 10, &Default::default())
        .unwrap();
    assert_eq!(hits.len(), 1);
}
