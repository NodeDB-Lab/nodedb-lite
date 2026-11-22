// SPDX-License-Identifier: BUSL-1.1

//! Row fields the server owns, refused at every Lite CRDT row write.
//!
//! `_ts_system`, `_ts_valid_from` and `_ts_valid_until` name the audit
//! temporal columns on every CRDT collection. A local write that names one
//! is refused before the document or any index changes. Origin refuses the
//! same fields on every delta it receives.

use crate::error::LiteError;

use super::types::CrdtField;

/// Refuse a row write to `collection` whose `fields` name a reserved field.
/// The error is a constraint violation that names the field.
pub(super) fn refuse_reserved_fields(
    collection: &str,
    fields: &[CrdtField<'_>],
) -> Result<(), LiteError> {
    nodedb_crdt::reserved_fields::refuse_reserved_fields(
        collection,
        fields.iter().map(|(name, _)| *name),
    )
    .map_err(LiteError::from)
}
