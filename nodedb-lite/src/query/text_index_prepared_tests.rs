// SPDX-License-Identifier: Apache-2.0

//! Derived source candidates reserve outbound entries without acquiring queue IO.

use super::*;
use std::sync::Arc;

use crate::storage::pagedb_storage::PagedbStorageMem;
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
                UNVERSIONED,
                true,
                |_| None,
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
        UNVERSIONED,
        false,
        |_| None,
    )
    .await
    .unwrap();
    assert!(candidate.take_outbound().is_none());
    candidate.publish();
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
