// SPDX-License-Identifier: Apache-2.0

//! Native fields-only document envelopes for SQL reads.

use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::nodedb::convert::{decode_document_fields, encode_document_fields, loro_value_to_value};

/// The envelope column that holds a document's id.
pub(crate) const ID_COLUMN: &str = "id";

/// The envelope column that holds a document's fields as MessagePack.
pub(crate) const DOCUMENT_COLUMN: &str = "document";

/// Column header of a schemaless document read.
pub(crate) fn columns() -> Vec<String> {
    vec![ID_COLUMN.into(), DOCUMENT_COLUMN.into()]
}

/// One materialized CRDT document in the native envelope.
pub(crate) fn crdt_row(id: &str, doc: &loro::LoroValue) -> Result<Vec<Value>, LiteError> {
    value_row(id, loro_value_to_value(doc)?)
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

/// One stored document body in the envelope. A plain map body passes as
/// stored. A native tagged body, as Origin syncs a typed row, enters the
/// envelope as the plain map every envelope reader scans.
pub(crate) fn body_row(id: &str, body: &[u8]) -> Result<Vec<Value>, LiteError> {
    let fields = decode_document_fields(body)?;
    let body = match nodedb_types::ObjectView::new(body).map(nodedb_types::ObjectView::format) {
        Ok(nodedb_types::ObjectFormat::Native) => encode_document_fields(&fields)?,
        _ => body.to_vec(),
    };
    Ok(vec![Value::String(id.to_string()), Value::Bytes(body)])
}
