// SPDX-License-Identifier: Apache-2.0

//! Native fields-only document envelopes for SQL reads.

use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::nodedb::convert::{decode_document_fields, encode_document_fields, loro_value_to_value};

/// Column header of a schemaless document read.
pub(crate) fn columns() -> Vec<String> {
    vec!["id".into(), "document".into()]
}

/// One materialized CRDT document in the native envelope.
pub(crate) fn crdt_row(id: &str, doc: &loro::LoroValue) -> Result<Vec<Value>, LiteError> {
    value_row(id, loro_value_to_value(doc))
}

/// One document value in the native envelope.
pub(crate) fn value_row(id: &str, doc: Value) -> Result<Vec<Value>, LiteError> {
    let Value::Object(fields) = doc else {
        return Err(LiteError::Serialization {
            detail: format!("document '{id}' is {}, expected an object", doc.type_name()),
        });
    };
    Ok(vec![
        Value::String(id.to_string()),
        Value::Bytes(encode_document_fields(&fields)?),
    ])
}

/// One stored native document body in the envelope.
pub(crate) fn body_row(id: &str, body: &[u8]) -> Result<Vec<Value>, LiteError> {
    decode_document_fields(body)?;
    Ok(vec![
        Value::String(id.to_string()),
        Value::Bytes(body.to_vec()),
    ])
}
