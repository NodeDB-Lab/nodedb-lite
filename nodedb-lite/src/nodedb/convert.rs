//! Value conversion helpers between `noedb_types` and `loro` value types.

use loro::LoroValue;

use nodedb_types::document::Document;
use nodedb_types::value::Value;

/// Convert `nodedb_types::Value` to `LoroValue`.
pub(crate) fn value_to_loro(v: &Value) -> LoroValue {
    match v {
        Value::Null => LoroValue::Null,
        Value::Bool(b) => LoroValue::Bool(*b),
        Value::Integer(i) => LoroValue::I64(*i),
        Value::Float(f) => LoroValue::Double(*f),
        Value::String(s) => LoroValue::String(s.clone().into()),
        Value::Bytes(b) => LoroValue::Binary(b.clone().into()),
        // Arrays and objects keep their structure, so an array index, the
        // SQL document functions and a sync peer all see elements and keys.
        // A row written before this stored them as JSON text; that text
        // reads back as the string it is, as it always did.
        Value::Array(items) => LoroValue::List(
            items
                .iter()
                .map(value_to_loro)
                .collect::<Vec<LoroValue>>()
                .into(),
        ),
        Value::Object(map) => LoroValue::Map(
            map.iter()
                .map(|(k, v)| (k.clone(), value_to_loro(v)))
                .collect::<std::collections::HashMap<String, LoroValue>>()
                .into(),
        ),
        Value::Set(_) => {
            // A set has no Loro counterpart that reads back as a set.
            let json = sonic_rs::to_string(v).unwrap_or_default();
            LoroValue::String(json.into())
        }
        Value::Regex(p) => LoroValue::String(p.clone().into()),
        Value::Range {
            start,
            end,
            inclusive,
        } => {
            let s = start
                .as_deref()
                .map(|b| sonic_rs::to_string(b).unwrap_or_default())
                .unwrap_or_default();
            let e = end
                .as_deref()
                .map(|b| sonic_rs::to_string(b).unwrap_or_default())
                .unwrap_or_default();
            let display = if *inclusive {
                format!("{s}..={e}")
            } else {
                format!("{s}..{e}")
            };
            LoroValue::String(display.into())
        }
        Value::Record { table, id } => LoroValue::String(format!("{table}:{id}").into()),
        Value::Uuid(s) | Value::Ulid(s) => LoroValue::String(s.clone().into()),
        Value::DateTime(dt) => LoroValue::String(dt.to_iso8601().into()),
        Value::Duration(d) => LoroValue::String(d.to_human().into()),
        Value::Decimal(d) => LoroValue::String(d.to_string().into()),
        Value::Geometry(g) => LoroValue::String(sonic_rs::to_string(g).unwrap_or_default().into()),
        Value::ArrayCell(_) => LoroValue::Null,
        _ => LoroValue::Null,
    }
}

/// Convert a `LoroValue` (row) into a `Document`.
pub(crate) fn loro_value_to_document(id: &str, value: &LoroValue) -> Document {
    let mut doc = Document::new(id);
    if let LoroValue::Map(map) = value {
        for (k, v) in map.iter() {
            doc.set(k.to_string(), loro_value_to_value(v));
        }
    }
    doc
}

/// Encode document fields as a native MessagePack map without adding an ID.
pub(crate) fn document_to_msgpack(doc: &Document) -> Result<Vec<u8>, crate::error::LiteError> {
    encode_document_fields(&doc.fields)
}

/// Encode one fields-only document map with the canonical native codec.
pub(crate) fn encode_document_fields(
    fields: &std::collections::HashMap<String, Value>,
) -> Result<Vec<u8>, crate::error::LiteError> {
    let fields: Vec<_> = fields
        .iter()
        .map(|(name, value)| (name.as_str(), value))
        .collect();
    nodedb_types::json_msgpack::ordered_map_to_msgpack(&fields).map_err(|error| {
        crate::error::LiteError::Serialization {
            detail: format!("encode document fields: {error}"),
        }
    })
}

/// Decode one fields-only native MessagePack map.
pub(crate) fn decode_document_fields(
    bytes: &[u8],
) -> Result<std::collections::HashMap<String, Value>, crate::error::LiteError> {
    let value = nodedb_types::json_msgpack::value_from_msgpack(bytes).map_err(|error| {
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

/// Convert `LoroValue` to `nodedb_types::Value`.
pub(crate) fn loro_value_to_value(v: &LoroValue) -> Value {
    match v {
        LoroValue::Null => Value::Null,
        LoroValue::Bool(b) => Value::Bool(*b),
        LoroValue::I64(i) => Value::Integer(*i),
        LoroValue::Double(f) => Value::Float(*f),
        LoroValue::String(s) => Value::String(s.to_string()),
        LoroValue::Binary(b) => Value::Bytes(b.to_vec()),
        LoroValue::List(arr) => Value::Array(arr.iter().map(loro_value_to_value).collect()),
        LoroValue::Map(map) => Value::Object(
            map.iter()
                .map(|(k, v)| (k.to_string(), loro_value_to_value(v)))
                .collect(),
        ),
        _ => Value::Null,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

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
