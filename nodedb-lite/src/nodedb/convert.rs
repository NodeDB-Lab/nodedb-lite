//! Value conversion helpers between `nodedb_types` and `loro` value types.
//!
//! Every Loro value Lite writes or reads goes through
//! `nodedb_crdt::loro_value`, the one encoding Origin and every sync peer
//! share. A kind Loro holds natively keeps its Loro form. Every other kind
//! (a UUID, a decimal, an instant, bytes) is a Loro binary holding the
//! value's tagged MessagePack, so it keeps its exact type across sync. A
//! Loro binary that is not a tagged value is an error, never read as bytes.

use std::collections::HashMap;

use loro::LoroValue;

use nodedb_types::document::Document;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::document_ops::field_rules::PreparedFields;

/// The Loro form of `v`.
pub(crate) fn value_to_loro(v: &Value) -> Result<LoroValue, LiteError> {
    nodedb_crdt::loro_value::value_to_loro(v).map_err(LiteError::from)
}

/// The Loro form of each field of `fields`, in iteration order.
///
/// Only a field set the schemaless field rules judged converts, so every
/// stored document field met its declared type.
pub(crate) fn loro_fields<'a>(
    fields: &'a PreparedFields<'_>,
) -> Result<Vec<(&'a str, LoroValue)>, LiteError> {
    fields
        .fields()
        .iter()
        .map(|(name, value)| Ok((name.as_str(), value_to_loro(value)?)))
        .collect()
}

/// The Loro form of each field of `fields`, keyed by an owned name.
pub(crate) fn owned_loro_fields(
    fields: &PreparedFields<'_>,
) -> Result<Vec<(String, LoroValue)>, LiteError> {
    Ok(nodedb_crdt::loro_value::fields_to_loro_map(fields.fields())
        .map_err(LiteError::from)?
        .into_iter()
        .collect())
}

/// Convert a `LoroValue` (row) into a `Document`. A row that is not a map
/// has no fields.
pub(crate) fn loro_value_to_document(id: &str, value: &LoroValue) -> Result<Document, LiteError> {
    let mut doc = Document::new(id);
    if let LoroValue::Map(map) = value {
        for (k, v) in map.iter() {
            doc.set(k.to_string(), loro_value_to_value(v)?);
        }
    }
    Ok(doc)
}

/// The fields of a Loro row. A row that is not a map has no fields.
pub(crate) fn loro_row_fields(value: &LoroValue) -> Result<HashMap<String, Value>, LiteError> {
    Ok(loro_value_to_document("", value)?.fields)
}

/// Encode document fields as a native MessagePack map without adding an ID.
pub(crate) fn document_to_msgpack(doc: &Document) -> Result<Vec<u8>, crate::error::LiteError> {
    encode_document_fields(&doc.fields)
}

/// Encode one fields-only document map with the canonical native codec.
/// The ordered-map writer keeps the given top-level order, so the fields
/// go in byte order of their names here. The shared writer puts the keys
/// of every nested object in byte order. One map always encodes to the
/// same bytes.
pub(crate) fn encode_document_fields(
    fields: &std::collections::HashMap<String, Value>,
) -> Result<Vec<u8>, crate::error::LiteError> {
    let mut fields: Vec<_> = fields
        .iter()
        .map(|(name, value)| (name.as_str(), value))
        .collect();
    fields.sort_unstable_by_key(|(name, _)| *name);
    nodedb_types::json_msgpack::ordered_map_to_msgpack(&fields).map_err(|error| {
        crate::error::LiteError::Serialization {
            detail: format!("encode document fields: {error}"),
        }
    })
}

/// Decode one fields-only document body: a plain MessagePack map, or a
/// native tagged object `[7, {field: tagged value}]` as Origin stores and
/// syncs a typed row. Either keeps every field's type.
pub(crate) fn decode_document_fields(
    bytes: &[u8],
) -> Result<std::collections::HashMap<String, Value>, crate::error::LiteError> {
    let value = nodedb_types::decode_object(bytes).map_err(|error| {
        crate::error::LiteError::Serialization {
            detail: format!("decode document fields: {error}"),
        }
    })?;
    match value {
        Value::Object(fields) => Ok(fields),
        other => Err(crate::error::LiteError::Serialization {
            detail: format!(
                "document payload is {}, expected an object",
                other.type_name()
            ),
        }),
    }
}

/// The value `v` encodes. A nested container reference reads as `Null`.
pub(crate) fn loro_value_to_value(v: &LoroValue) -> Result<Value, LiteError> {
    nodedb_crdt::loro_value::loro_to_value(v).map_err(LiteError::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_values_round_trip_through_loro_and_raw_binary_is_refused() {
        for value in [
            Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
            Value::Decimal("12.50".parse().expect("decimal")),
            Value::Bytes(vec![0, 128, 255]),
            Value::Object(HashMap::from([("n".into(), Value::Integer(1))])),
        ] {
            let loro = value_to_loro(&value).expect("encode");
            assert_eq!(loro_value_to_value(&loro).expect("decode"), value);
        }
        let raw = LoroValue::Binary(vec![0xc1].into());
        assert!(matches!(
            loro_value_to_value(&raw),
            Err(LiteError::DataException { .. })
        ));
    }

    #[test]
    fn a_native_document_body_decodes_with_its_types() {
        let fields = HashMap::from([(
            "price".to_string(),
            Value::Decimal("12.50".parse().expect("decimal")),
        )]);
        let native = zerompk::to_msgpack_vec(&Value::Object(fields.clone())).expect("native");
        assert_eq!(decode_document_fields(&native).expect("decode"), fields);
    }

    #[test]
    fn document_bodies_keep_native_values_in_a_fields_only_map() {
        let mut document = Document::new("outside");
        document.fields = HashMap::from([
            ("binary".into(), Value::Bytes(vec![0, 128, 255])),
            ("integer".into(), Value::Integer(i64::MAX)),
            ("float".into(), Value::Float(1.000_000_000_000_000_2)),
            (
                "nested".into(),
                Value::Object(HashMap::from([(
                    "items".into(),
                    Value::Array(vec![
                        Value::Bool(true),
                        Value::Null,
                        Value::Bytes(vec![255]),
                    ]),
                )])),
            ),
        ]);
        let bytes = document_to_msgpack(&document).expect("document encoding");
        assert!(matches!(bytes[0], 0x80..=0x8f | 0xde | 0xdf));
        let fields = decode_document_fields(&bytes).expect("document decoding");
        assert_eq!(fields, document.fields);
        assert!(!fields.contains_key("id"));
    }

    #[test]
    fn document_body_decoder_rejects_invalid_and_non_object_payloads() {
        for bytes in [vec![0xc1], vec![], vec![0x91, 0x01], vec![0xc0], vec![0x01]] {
            assert!(matches!(
                decode_document_fields(&bytes),
                Err(crate::error::LiteError::Serialization { .. })
            ));
        }
        assert!(
            decode_document_fields(&[0x80])
                .expect("empty map")
                .is_empty()
        );
    }
}
