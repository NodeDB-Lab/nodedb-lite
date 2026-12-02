// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::engine::fts::manager::index_key;
use crate::engine::fts::manager::registry::{resident_index, test_governor};

fn tokens(words: &[&str]) -> Vec<String> {
    words.iter().map(|w| (*w).to_owned()).collect()
}

/// Doc 1 indexed at 10 and updated at 20. A cut at 15 hides the live
/// text and reads the ended tokens in their original order.
#[test]
fn an_update_ends_the_version_with_its_tokens() {
    let mut idx = resident_index(test_governor());
    let doc = Surrogate(1);
    index_at(
        "c",
        &mut idx,
        &index_key("c", ""),
        doc,
        &tokens(&["alpha", "beta", "alpha"]),
        10,
    )
    .expect("index");
    retract_at("c", &mut idx, &index_key("c", ""), doc, 20).expect("retract");
    index_at(
        "c",
        &mut idx,
        &index_key("c", ""),
        doc,
        &tokens(&["gamma"]),
        20,
    )
    .expect("index");

    let view = cut_view_at("c", &idx, &index_key("c", ""), 15)
        .expect("view")
        .expect("the cut differs from the live index");
    assert!(view.hides(doc));
    let ended = view.doc(doc).expect("the ended version");
    assert_eq!(ended.tokens, tokens(&["alpha", "beta", "alpha"]));
    assert!(
        cut_view_at("c", &idx, &index_key("c", ""), 20)
            .expect("view")
            .is_none()
    );
}

/// An unversioned write keeps no history.
#[test]
fn an_unversioned_write_keeps_no_history() {
    let mut idx = resident_index(test_governor());
    let doc = Surrogate(1);
    index_at(
        "c",
        &mut idx,
        &index_key("c", ""),
        doc,
        &tokens(&["alpha"]),
        UNVERSIONED,
    )
    .expect("index");
    retract_at("c", &mut idx, &index_key("c", ""), doc, UNVERSIONED).expect("retract");
    assert!(
        cut_view_at("c", &idx, &index_key("c", ""), 5)
            .expect("view")
            .is_none()
    );
}

/// The manager purge bounds the history of each collection with a
/// horizon, and keeps the whole history of one without.
#[test]
fn a_manager_purge_bounds_history_per_collection() {
    use std::collections::HashMap;

    use nodedb_types::Value;

    let mut mgr = FtsCollectionManager::new(test_governor());
    let body = |text: &str| HashMap::from([("body".to_owned(), Value::String(text.into()))]);
    for collection in ["plain", "kept"] {
        for (round, text) in ["alpha", "beta", "gamma"].into_iter().enumerate() {
            let ordinal = 10 * (round as i64 + 1);
            mgr.index_document_fields_at(
                collection,
                "d1",
                &body(text),
                crate::engine::fts::manager::TextStamp::kept(ordinal),
            )
            .expect("index");
        }
    }
    let ended_at = |mgr: &FtsCollectionManager, collection: &str, at: i64| {
        let idx = mgr
            .indices
            .get(&index_key(collection, ""))
            .expect("whole-document index");
        cut_view_at(collection, idx, &index_key(collection, ""), at)
            .expect("view")
            .is_some()
    };
    assert!(ended_at(&mgr, "plain", 15));
    let dropped = mgr
        .purge_versions_below(
            &|collection| (collection == "plain").then_some(30),
            i64::MIN,
        )
        .expect("purge");
    assert_eq!(dropped, 4, "two ended versions in each plain index");
    assert!(!ended_at(&mgr, "plain", 15), "the plain history is purged");
    assert!(!ended_at(&mgr, "plain", 25));
    assert!(
        ended_at(&mgr, "kept", 15),
        "a collection without a horizon keeps it"
    );
    assert!(ended_at(&mgr, "kept", 25));
}

/// A purge at the horizon drops the versions ended at or below it.
#[test]
fn a_purge_drops_the_versions_below_the_horizon() {
    let mut idx = resident_index(test_governor());
    let doc = Surrogate(1);
    index_at(
        "c",
        &mut idx,
        &index_key("c", ""),
        doc,
        &tokens(&["alpha"]),
        10,
    )
    .expect("index");
    retract_at("c", &mut idx, &index_key("c", ""), doc, 20).expect("retract");
    assert!(
        cut_view_at("c", &idx, &index_key("c", ""), 15)
            .expect("view")
            .is_some()
    );
    assert_eq!(purge_below("c", &mut idx, 25).expect("purge"), 1);
    assert!(
        cut_view_at("c", &idx, &index_key("c", ""), 15)
            .expect("view")
            .is_none()
    );
}
