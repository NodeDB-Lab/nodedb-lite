// SPDX-License-Identifier: BUSL-1.1

//! Unit tests for `LocalCollectionState`.

use loro::LoroValue;
use nodedb_types::Value;

use super::super::CrdtEngine;
use super::super::local_rows::{StoredNode, build_state, decode_node, encode_node};
use super::super::prepared_native::CrdtListEdit;
use super::super::row_write::CrdtUnitWrite;
use super::LocalCollectionState;
use crate::error::LiteError;

#[test]
fn ordmap_tracks_exact_byte_size_across_inserts_updates_and_deletes() {
    let mut state = LocalCollectionState::default();
    assert_eq!(state.byte_size(), 0);
    assert!(state.is_empty());

    state
        .apply_write(
            "docs",
            "a",
            CrdtUnitWrite::Upsert(&[("title", LoroValue::String("hello".into()))]),
        )
        .unwrap();
    let after_a = state.byte_size();
    assert!(after_a > 0);
    assert_eq!(state.len(), 1);

    // O(1) CoW clone shares backing and keeps identical accounting.
    let snapshot = state.clone();
    state
        .apply_write(
            "docs",
            "a",
            CrdtUnitWrite::SetFields(&[("body", LoroValue::String("world-longer".into()))]),
        )
        .unwrap();
    assert!(state.byte_size() > after_a);
    assert_eq!(snapshot.byte_size(), after_a);

    state
        .apply_write(
            "docs",
            "b",
            CrdtUnitWrite::Upsert(&[("n", LoroValue::I64(7))]),
        )
        .unwrap();
    assert_eq!(state.row_ids(), vec!["a", "b"]);

    state
        .apply_write("docs", "a", CrdtUnitWrite::Delete)
        .unwrap();
    state
        .apply_write("docs", "b", CrdtUnitWrite::Delete)
        .unwrap();
    assert_eq!(state.byte_size(), 0);
    assert!(state.is_empty());
    assert_eq!(snapshot.len(), 1);
}

#[test]
fn nested_stored_node_containers_round_trip_and_block_lists_mutate() {
    let mut state = LocalCollectionState::from_rows(&[(
        "doc".to_owned(),
        StoredNode::Map {
            entries: vec![
                ("count".to_owned(), StoredNode::Counter { value: 3.5 }),
                (
                    "meta".to_owned(),
                    StoredNode::Map {
                        entries: vec![(
                            "tags".to_owned(),
                            StoredNode::List {
                                items: vec![StoredNode::Scalar {
                                    value: Value::String("x".into()),
                                }],
                            },
                        )],
                    },
                ),
                (
                    "note".to_owned(),
                    StoredNode::Text {
                        text: "hello".into(),
                    },
                ),
            ],
        },
    )]);

    let block0 = vec![("id".to_owned(), LoroValue::String("b0".into()))];
    let block1 = vec![("id".to_owned(), LoroValue::String("b1".into()))];
    state
        .apply_list_edit(
            "pages",
            "doc",
            CrdtListEdit::Insert {
                list_path: "content.blocks",
                index: 0,
                fields: &block0,
            },
        )
        .unwrap();
    state
        .apply_list_edit(
            "pages",
            "doc",
            CrdtListEdit::Insert {
                list_path: "content.blocks",
                index: 1,
                fields: &block1,
            },
        )
        .unwrap();
    state
        .apply_list_edit(
            "pages",
            "doc",
            CrdtListEdit::Move {
                list_path: "content.blocks",
                from_index: 0,
                to_index: 1,
            },
        )
        .unwrap();
    state
        .apply_list_edit(
            "pages",
            "doc",
            CrdtListEdit::Delete {
                list_path: "content.blocks",
                index: 1,
            },
        )
        .unwrap();

    // Scalar write shadowing a container must be rejected cleanly.
    assert!(matches!(
        state.apply_write(
            "pages",
            "doc",
            CrdtUnitWrite::SetFields(&[("note", LoroValue::I64(1))])
        ),
        Err(LiteError::TypeMismatch { .. })
    ));

    let deep = state.read_row_deep("doc").unwrap();
    let LoroValue::Map(map) = deep else {
        panic!("expected deep map");
    };
    assert_eq!(map.get("count"), Some(&LoroValue::Double(3.5)));
    assert_eq!(map.get("note"), Some(&LoroValue::String("hello".into())));
    let Some(LoroValue::Map(content)) = map.get("content") else {
        panic!("expected content map");
    };
    let Some(LoroValue::List(blocks)) = content.get("blocks") else {
        panic!("expected blocks list");
    };
    assert_eq!(blocks.len(), 1);
    let LoroValue::Map(b) = &blocks[0] else {
        panic!("expected block map");
    };
    assert_eq!(b.get("id"), Some(&LoroValue::String("b1".into())));
}

#[test]
fn stored_node_all_variants_round_trip_encode_and_loro_views() {
    let node = StoredNode::Map {
        entries: vec![
            ("counter".to_owned(), StoredNode::Counter { value: 12.25 }),
            (
                "list".to_owned(),
                StoredNode::List {
                    items: vec![StoredNode::Scalar {
                        value: Value::Integer(42),
                    }],
                },
            ),
            (
                "map".to_owned(),
                StoredNode::Map {
                    entries: vec![(
                        "nested".to_owned(),
                        StoredNode::Scalar {
                            value: Value::Bool(true),
                        },
                    )],
                },
            ),
            (
                "movable".to_owned(),
                StoredNode::MovableList {
                    items: vec![StoredNode::Map {
                        entries: vec![(
                            "k".to_owned(),
                            StoredNode::Scalar {
                                value: Value::String("v".into()),
                            },
                        )],
                    }],
                },
            ),
            (
                "scalar".to_owned(),
                StoredNode::Scalar {
                    value: Value::String("hi".into()),
                },
            ),
            (
                "text".to_owned(),
                StoredNode::Text {
                    text: "body".into(),
                },
            ),
        ],
    };

    let bytes = encode_node(&node).unwrap();
    let decoded = decode_node(b"r1", &bytes).unwrap();
    assert_eq!(decoded, node);

    let state = LocalCollectionState::from_rows(&[("r1".to_owned(), decoded.clone())]);
    let loro_state = build_state(1, "docs", &[("r1".to_owned(), decoded.clone())]).unwrap();
    assert_eq!(
        state.read_row_deep("r1"),
        loro_state.read_row_deep("docs", "r1")
    );
    assert_eq!(
        state.read_field("r1", "scalar"),
        loro_state.read_field("docs", "r1", "scalar")
    );
    assert_eq!(
        state.read_field("r1", "counter"),
        loro_state.read_field("docs", "r1", "counter")
    );
    assert_eq!(
        state.read_field("r1", "text"),
        loro_state.read_field("docs", "r1", "text")
    );
    let extracted = CrdtEngine::stored_rows("docs", &loro_state).unwrap();
    assert_eq!(extracted, vec![("r1".to_owned(), decoded)]);
}

#[test]
fn remove_fields_on_non_map_row_preserves_the_row() {
    let mut state = LocalCollectionState::from_rows(&[(
        "scalar".to_owned(),
        StoredNode::Scalar {
            value: Value::Integer(42),
        },
    )]);
    let removed = state
        .apply_write("docs", "scalar", CrdtUnitWrite::RemoveFields(&["a"]))
        .unwrap();
    assert_eq!(removed, 0);
    assert!(state.row_exists("scalar"));
    assert_eq!(state.read_row_deep("scalar"), Some(LoroValue::I64(42)));
}
