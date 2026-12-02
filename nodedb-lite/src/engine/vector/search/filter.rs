// SPDX-License-Identifier: Apache-2.0

//! Metadata-filter evaluation against the row a vector is attached to: the
//! stored row of a strict or columnar collection, else the CRDT row.
//!
//! A filter reads the row's `Value` fields in place. A stored row is
//! borrowed, never copied, to be matched.

use std::borrow::Cow;
use std::collections::HashMap;

use nodedb_query::metadata_filter::{matches_metadata_fields, matches_metadata_filter_with};
use nodedb_types::filter::MetadataFilter;
use nodedb_types::value::Value;

use crate::engine::crdt::CrdtPublished;
use crate::engine::vector::IndexIdMap;
use crate::engine::vector::spans::{CutSets, IndexSpans};
use crate::error::LiteError;
use crate::nodedb::convert::loro_value_to_document;

/// Where a search reads the rows of `collection`.
#[derive(Clone, Copy)]
pub(super) struct RowSource<'a> {
    pub(super) crdt: &'a CrdtPublished,
    pub(super) native: Option<&'a NativeFields>,
    pub(super) collection: &'a str,
}

/// The user-visible fields of `doc_id`'s row in `collection`: every field
/// except the vector-internal ones named in `exclude_fields`. `None` when the
/// row does not exist.
pub(super) fn row_fields(
    crdt: &CrdtPublished,
    collection: &str,
    doc_id: &str,
    exclude_fields: &[&str],
) -> Result<Option<HashMap<String, Value>>, LiteError> {
    let Some(loro_val) = crdt.read(collection, doc_id) else {
        return Ok(None);
    };
    let doc = loro_value_to_document(doc_id, &loro_val)?;
    Ok(Some(
        doc.fields
            .into_iter()
            .filter(|(k, _)| !exclude_fields.contains(&k.as_str()))
            .collect(),
    ))
}

/// The stored fields of each row of a strict or columnar collection, by
/// the storage identity its vector index keys the row by.
pub(crate) type NativeFields = HashMap<String, HashMap<String, Value>>;

/// The user-visible fields of one row.
pub(super) enum RowFields<'a> {
    /// A stored row, borrowed. The fields named in `exclude` are hidden.
    Borrowed {
        fields: &'a HashMap<String, Value>,
        exclude: &'a [&'a str],
    },
    /// A row read into its own map, with no vector-internal field.
    Owned(HashMap<String, Value>),
}

impl Default for RowFields<'_> {
    /// A row with no field.
    fn default() -> Self {
        Self::Owned(HashMap::new())
    }
}

impl RowFields<'_> {
    /// Whether the row satisfies `filter`.
    pub(super) fn matches(&self, filter: &MetadataFilter) -> bool {
        match self {
            Self::Borrowed { fields, exclude } => {
                let lookup = |name: &str| {
                    if exclude.contains(&name) {
                        None
                    } else {
                        fields.get(name).map(Cow::Borrowed)
                    }
                };
                matches_metadata_filter_with(&lookup, filter)
            }
            Self::Owned(fields) => fields_match(fields, filter),
        }
    }

    /// The row's user-visible fields as an owned map.
    pub(super) fn into_owned(self) -> HashMap<String, Value> {
        match self {
            Self::Borrowed { fields, exclude } => fields
                .iter()
                .filter(|(name, _)| !exclude.contains(&name.as_str()))
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect(),
            Self::Owned(fields) => fields,
        }
    }
}

/// The user-visible fields of `doc_id`'s row in `collection`, without the
/// vector-internal ones named in `exclude_fields`.
///
/// `native` holds the stored rows of a strict or columnar collection. Such
/// a row is borrowed. An id `native` does not hold, as an explicit vector
/// write names, and every id of a schemaless collection read their CRDT
/// row. `None` when no row exists.
pub(super) fn search_fields<'a>(
    crdt: &CrdtPublished,
    native: Option<&'a NativeFields>,
    collection: &str,
    doc_id: &str,
    exclude_fields: &'a [&'a str],
) -> Result<Option<RowFields<'a>>, LiteError> {
    if let Some(fields) = native.and_then(|rows| rows.get(doc_id)) {
        return Ok(Some(RowFields::Borrowed {
            fields,
            exclude: exclude_fields,
        }));
    }
    Ok(row_fields(crdt, collection, doc_id, exclude_fields)?.map(RowFields::Owned))
}

/// Whether `fields` satisfy `filter`. The match reads each named field's
/// `Value` in place.
pub(crate) fn fields_match(fields: &HashMap<String, Value>, filter: &MetadataFilter) -> bool {
    matches_metadata_fields(fields, filter)
}

/// The nodes of one index whose rows satisfy `filter`. Vector-internal
/// fields never take part in the match.
///
/// `rows` reads each node's row, as [`search_fields`] does. When `cut_sets`
/// is present, live nodes in `hide` are skipped and ended nodes in `revive`
/// are admitted via `spans`.
pub(super) fn allowed_nodes(
    ids: Option<&IndexIdMap>,
    spans: Option<&IndexSpans>,
    cut_sets: Option<&CutSets>,
    rows: RowSource<'_>,
    filter: &MetadataFilter,
    exclude_fields: &[&str],
) -> Result<roaring::RoaringBitmap, LiteError> {
    let mut allowed = roaring::RoaringBitmap::new();
    let matches = |doc_id: &str| -> Result<bool, LiteError> {
        Ok(search_fields(
            rows.crdt,
            rows.native,
            rows.collection,
            doc_id,
            exclude_fields,
        )?
        .is_some_and(|fields| fields.matches(filter)))
    };
    if let Some(ids) = ids {
        for (doc_id, node) in ids.iter() {
            if cut_sets.is_some_and(|sets| sets.hide.contains(node)) {
                continue;
            }
            if matches(doc_id)? {
                allowed.insert(node);
            }
        }
    }
    if let (Some(sets), Some(spans)) = (cut_sets, spans) {
        for node in sets.revive.iter() {
            if let Some(doc_id) = spans.ended_doc(node)
                && matches(doc_id)?
            {
                allowed.insert(node);
            }
        }
    }
    Ok(allowed)
}
