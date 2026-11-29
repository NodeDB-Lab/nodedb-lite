//! Nested values and snapshots shared by durable identity regressions.

use crate::{
    storage::{
        engine::{KvPair, StorageEngine},
        pagedb_storage::PagedbStorageMem,
    },
    sync::outbound::{PendingColumnarEntry, PendingTimeseriesBatch},
};
use nodedb_types::{Namespace, array_cell::ArrayCell, value::Value};
use std::collections::HashMap;

fn leaf(reverse: bool) -> Value {
    let mut fields = HashMap::with_capacity(if reverse { 128 } else { 0 });
    let mut keys: Vec<_> = (0..16).collect();
    if reverse {
        keys.reverse();
    }
    for key in keys {
        fields.insert(format!("key-{key:02}"), Value::Integer(key));
    }
    Value::Object(fields)
}
pub(super) fn row(reverse: bool) -> Vec<Value> {
    let mut fields = vec![
        ("array", Value::Array(vec![leaf(reverse)])),
        ("set", Value::Set(vec![leaf(reverse)])),
        (
            "range",
            Value::Range {
                start: Some(Box::new(leaf(reverse))),
                end: Some(Box::new(leaf(!reverse))),
                inclusive: true,
            },
        ),
        (
            "cell",
            Value::ArrayCell(ArrayCell {
                coords: vec![leaf(reverse)],
                attrs: vec![leaf(!reverse)],
                system_time: Some(91),
            }),
        ),
        ("zero", Value::Float(-0.0)),
        ("nan", Value::Float(f64::from_bits(0x7ff8_0000_0000_0001))),
    ];
    if reverse {
        fields.reverse();
    }
    let mut object = HashMap::with_capacity(if reverse { 64 } else { 0 });
    for (key, value) in fields {
        object.insert(key.into(), value);
    }
    vec![Value::Object(object), Value::String("tail".into())]
}
#[derive(Debug, Clone, Copy)]
pub(super) enum Change {
    NestedContent,
    SignedZero,
    NaNPayload,
    ColumnOrder,
    Collection,
    Metadata,
}
pub(super) const CHANGES: [Change; 6] = [
    Change::NestedContent,
    Change::SignedZero,
    Change::NaNPayload,
    Change::ColumnOrder,
    Change::Collection,
    Change::Metadata,
];
fn change_row(row: &mut [Value], change: Change) {
    if matches!(change, Change::ColumnOrder) {
        row.swap(0, 1);
        return;
    }
    let Value::Object(fields) = &mut row[0] else {
        panic!("expected nested Object");
    };
    match change {
        Change::NestedContent => {
            let Some(Value::Array(values)) = fields.get_mut("array") else {
                panic!("expected Array");
            };
            let Value::Object(nested) = &mut values[0] else {
                panic!("expected nested Object");
            };
            nested.insert("key-00".into(), Value::Integer(99));
        }
        Change::SignedZero => {
            fields.insert("zero".into(), Value::Float(0.0));
        }
        Change::NaNPayload => {
            fields.insert(
                "nan".into(),
                Value::Float(f64::from_bits(0x7ff8_0000_0000_0002)),
            );
        }
        Change::ColumnOrder | Change::Collection | Change::Metadata => {
            panic!("expected row content change")
        }
    }
}
pub(super) fn change_columnar(entry: &mut PendingColumnarEntry, change: Change) {
    let PendingColumnarEntry::Insert(batch) = entry else {
        panic!("expected an insert entry");
    };
    match change {
        Change::Collection => batch.collection = "other".into(),
        Change::Metadata => batch.schema_bytes.reverse(),
        _ => change_row(&mut batch.rows[0], change),
    }
}
pub(super) fn change_timeseries(batch: &mut PendingTimeseriesBatch, change: Change) {
    match change {
        Change::Collection => batch.collection = "other".into(),
        Change::Metadata => batch.column_names.reverse(),
        _ => change_row(&mut batch.rows[0], change),
    }
}
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Snapshot {
    pub entry: Option<Vec<u8>>,
    pub frontiers: Vec<KvPair>,
}
pub(super) async fn snapshot(
    storage: &PagedbStorageMem,
    namespace: Namespace,
    key: &[u8],
) -> Snapshot {
    Snapshot {
        entry: storage.get(namespace, key).await.unwrap(),
        frontiers: storage
            .scan_prefix(Namespace::Meta, b"sync.stream_seq:")
            .await
            .unwrap(),
    }
}
