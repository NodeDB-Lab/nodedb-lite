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
#[cfg(test)]
pub(crate) fn columns() -> Vec<String> {
    columns_for(ID_COLUMN)
}

/// Column header of a schemaless document read keyed by `identity_column`.
pub(crate) fn columns_for(identity_column: &str) -> Vec<String> {
    vec![identity_column.to_owned(), DOCUMENT_COLUMN.into()]
}

/// Column header of a physical document read keyed by `identity_column`.
pub(crate) fn data_columns_for(identity_column: &str) -> Vec<String> {
    vec![identity_column.to_owned(), "data".into()]
}

/// The column name under which a schemaless read surfaces a row's identity.
pub(crate) async fn identity_column<S: crate::storage::engine::StorageEngine>(
    storage: &S,
    collection: &str,
) -> Result<String, LiteError> {
    Ok(
        crate::query::document_ops::unit::declared_primary_key_of(storage, collection)
            .await?
            .unwrap_or_else(|| ID_COLUMN.to_owned()),
    )
}

/// One materialized CRDT document in the native envelope.
pub(crate) fn crdt_row(id: &str, doc: &loro::LoroValue) -> Result<Vec<Value>, LiteError> {
    value_row(id, loro_value_to_value(doc)?)
}

/// One document value in the native envelope.
pub(crate) fn value_row(id: &str, doc: Value) -> Result<Vec<Value>, LiteError> {
    let Value::Object(mut fields) = doc else {
        return Err(LiteError::Serialization {
            detail: format!("document '{id}' is {}, expected an object", doc.type_name()),
        });
    };
    fields.remove(crate::nodedb::trait_impl::DOC_CAS_VERSION_FIELD);
    Ok(vec![
        Value::String(id.to_string()),
        Value::Bytes(encode_document_fields(&fields)?),
    ])
}

/// One stored document body in the envelope. A plain map body passes as
/// stored. A native tagged body, as Origin syncs a typed row, enters the
/// envelope as the plain map every envelope reader scans.
pub(crate) fn body_row(id: &str, body: &[u8]) -> Result<Vec<Value>, LiteError> {
    let mut fields = decode_document_fields(body)?;
    let removed = fields
        .remove(crate::nodedb::trait_impl::DOC_CAS_VERSION_FIELD)
        .is_some();
    let body = match nodedb_types::ObjectView::new(body).map(nodedb_types::ObjectView::format) {
        Ok(nodedb_types::ObjectFormat::Native) => encode_document_fields(&fields)?,
        _ if removed => encode_document_fields(&fields)?,
        _ => body.to_vec(),
    };
    Ok(vec![Value::String(id.to_string()), Value::Bytes(body)])
}
