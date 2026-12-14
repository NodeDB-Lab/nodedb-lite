// SPDX-License-Identifier: BUSL-1.1

//! Persistent CoW local-only collection state backed by `imbl::OrdMap`.

use std::sync::Arc;

use loro::LoroValue;
use nodedb_crdt::CrdtError;

use crate::error::LiteError;

use super::local_rows::{
    StoredNode, loro_to_value, sorted_map_get, sorted_map_get_mut, sorted_map_remove,
    sorted_map_upsert,
};
use super::prepared_native::CrdtListEdit;
use super::reserved_fields::refuse_reserved_fields;
use super::row_write::CrdtUnitWrite;

/// Per-entry structural overhead charged alongside key + node bytes.
const ENTRY_OVERHEAD_BYTES: usize = 64;

fn row_entry_bytes(id_len: usize, node: &StoredNode) -> usize {
    id_len
        .saturating_add(node.estimated_bytes())
        .saturating_add(ENTRY_OVERHEAD_BYTES)
}

/// Immutable, structurally shared local-only collection state.
///
/// Cloning is O(1) via `imbl::OrdMap`'s structural sharing. `byte_size` tracks
/// the exact sum of every live row's estimated footprint in O(1) per write.
#[derive(Clone, Default)]
pub(crate) struct LocalCollectionState {
    rows: imbl::OrdMap<String, Arc<StoredNode>>,
    byte_size: usize,
}

impl LocalCollectionState {
    /// Build a state from pre-sorted or unsorted `(id, StoredNode)` pairs.
    pub(crate) fn from_rows(rows: &[(String, StoredNode)]) -> Self {
        let mut state = Self::default();
        for (id, node) in rows {
            state.insert_row(id.clone(), Arc::new(node.clone()));
        }
        state
    }

    pub(crate) fn len(&self) -> usize {
        self.rows.len()
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub(crate) fn byte_size(&self) -> usize {
        self.byte_size
    }

    pub(crate) fn get(&self, doc_id: &str) -> Option<&Arc<StoredNode>> {
        self.rows.get(doc_id)
    }

    pub(crate) fn row_exists(&self, doc_id: &str) -> bool {
        self.rows.contains_key(doc_id)
    }

    pub(crate) fn row_ids(&self) -> Vec<String> {
        self.rows.keys().cloned().collect()
    }

    pub(crate) fn read_field(&self, doc_id: &str, field: &str) -> Option<LoroValue> {
        self.rows.get(doc_id)?.read_field(field).ok().flatten()
    }

    pub(crate) fn read_row(&self, doc_id: &str) -> Option<LoroValue> {
        self.rows.get(doc_id)?.to_loro_shallow().ok()
    }

    pub(crate) fn read_row_deep(&self, doc_id: &str) -> Option<LoroValue> {
        self.rows.get(doc_id)?.to_loro_deep().ok()
    }

    pub(crate) fn scan_documents(&self) -> Vec<(String, LoroValue)> {
        self.rows
            .iter()
            .filter_map(|(id, node)| node.to_loro_deep().ok().map(|v| (id.clone(), v)))
            .collect()
    }

    pub(crate) fn stored_rows(&self) -> Vec<(String, StoredNode)> {
        self.rows
            .iter()
            .map(|(id, node)| (id.clone(), (**node).clone()))
            .collect()
    }

    /// Estimate the footprint of `ids` currently stored in this collection in O(K log N).
    pub(crate) fn rows_byte_estimate<'a>(&self, ids: impl IntoIterator<Item = &'a str>) -> usize {
        ids.into_iter().fold(0usize, |acc, id| {
            let entry = self
                .rows
                .get(id)
                .map_or(0, |node| row_entry_bytes(id.len(), node));
            acc.saturating_add(entry)
        })
    }

    pub(crate) fn insert_row(&mut self, id: String, node: Arc<StoredNode>) {
        let id_len = id.len();
        let new_bytes = row_entry_bytes(id_len, &node);
        match self.rows.insert(id, node) {
            Some(prev) => {
                let old_bytes = row_entry_bytes(id_len, &prev);
                self.byte_size = self
                    .byte_size
                    .saturating_sub(old_bytes)
                    .saturating_add(new_bytes);
            }
            None => {
                self.byte_size = self.byte_size.saturating_add(new_bytes);
            }
        }
    }

    pub(crate) fn remove_row(&mut self, id: &str) -> Option<Arc<StoredNode>> {
        let prev = self.rows.remove(id)?;
        let old_bytes = row_entry_bytes(id.len(), &prev);
        self.byte_size = self.byte_size.saturating_sub(old_bytes);
        Some(prev)
    }

    #[cfg(test)]
    pub(crate) fn clear(&mut self) -> usize {
        let count = self.rows.len();
        self.rows.clear();
        self.byte_size = 0;
        count
    }

    #[cfg(test)]
    pub(crate) fn apply_write(
        &mut self,
        collection: &str,
        doc_id: &str,
        write: CrdtUnitWrite<'_>,
    ) -> Result<usize, LiteError> {
        let current = self.rows.get(doc_id).map(Arc::as_ref);
        let outcome = compute_row_write(collection, doc_id, current, write)?;
        match outcome.next {
            Some(node) => {
                if !matches!(write, CrdtUnitWrite::RemoveFields(_)) || outcome.removed > 0 {
                    self.insert_row(doc_id.to_owned(), Arc::new(node));
                }
            }
            None => {
                self.remove_row(doc_id);
            }
        }
        Ok(outcome.removed)
    }

    #[cfg(test)]
    pub(crate) fn apply_list_edit(
        &mut self,
        collection: &str,
        doc_id: &str,
        edit: CrdtListEdit<'_>,
    ) -> Result<(), LiteError> {
        let current = self.rows.get(doc_id).map(Arc::as_ref);
        if let Some(updated) = compute_list_edit(collection, doc_id, current, edit)? {
            self.insert_row(doc_id.to_owned(), Arc::new(updated));
        }
        Ok(())
    }
}

pub(super) struct RowWriteOutcome {
    pub(super) next: Option<StoredNode>,
    pub(super) removed: usize,
}

/// Compute the next `StoredNode` for one row write without mutating `current`.
pub(super) fn compute_row_write(
    collection: &str,
    doc_id: &str,
    current: Option<&StoredNode>,
    write: CrdtUnitWrite<'_>,
) -> Result<RowWriteOutcome, LiteError> {
    match write {
        CrdtUnitWrite::Upsert(fields) => {
            refuse_reserved_fields(collection, fields)?;
            let mut decoded = Vec::with_capacity(fields.len());
            for (name, value) in fields {
                decoded.push((*name, loro_to_value(value)?));
            }
            let mut entries = match current {
                Some(StoredNode::Map { entries }) => {
                    for &(name, _) in &decoded {
                        if let Some(existing) = sorted_map_get(entries, name)
                            && !matches!(existing, StoredNode::Scalar { .. })
                        {
                            return Err(LiteError::crdt(
                                "CRDT upsert",
                                CrdtError::ScalarFieldShadowsContainer {
                                    collection: collection.to_string(),
                                    row_id: doc_id.to_string(),
                                    field: name.to_string(),
                                },
                            ));
                        }
                    }
                    entries
                        .iter()
                        .filter(|(_, val)| !matches!(val, StoredNode::Scalar { .. }))
                        .cloned()
                        .collect()
                }
                _ => Vec::with_capacity(decoded.len()),
            };
            for (name, value) in decoded {
                sorted_map_upsert(&mut entries, name.to_owned(), StoredNode::Scalar { value });
            }
            Ok(RowWriteOutcome {
                next: Some(StoredNode::Map { entries }),
                removed: 0,
            })
        }
        CrdtUnitWrite::SetFields(fields) => {
            refuse_reserved_fields(collection, fields)?;
            let mut decoded = Vec::with_capacity(fields.len());
            for (name, value) in fields {
                decoded.push((*name, loro_to_value(value)?));
            }
            let mut entries = match current {
                Some(StoredNode::Map { entries }) => {
                    for &(name, _) in &decoded {
                        if let Some(existing) = sorted_map_get(entries, name)
                            && !matches!(existing, StoredNode::Scalar { .. })
                        {
                            return Err(LiteError::crdt(
                                "CRDT set_fields",
                                CrdtError::ScalarFieldShadowsContainer {
                                    collection: collection.to_string(),
                                    row_id: doc_id.to_string(),
                                    field: name.to_string(),
                                },
                            ));
                        }
                    }
                    entries.clone()
                }
                _ => Vec::with_capacity(decoded.len()),
            };
            for (name, value) in decoded {
                sorted_map_upsert(&mut entries, name.to_owned(), StoredNode::Scalar { value });
            }
            Ok(RowWriteOutcome {
                next: Some(StoredNode::Map { entries }),
                removed: 0,
            })
        }
        CrdtUnitWrite::RemoveFields(fields) => {
            let Some(node) = current else {
                return Ok(RowWriteOutcome {
                    next: None,
                    removed: 0,
                });
            };
            let StoredNode::Map { entries } = node else {
                return Ok(RowWriteOutcome {
                    next: Some(node.clone()),
                    removed: 0,
                });
            };
            for &field in fields {
                if let Some(existing) = sorted_map_get(entries, field)
                    && !matches!(existing, StoredNode::Scalar { .. })
                {
                    return Err(LiteError::crdt(
                        "CRDT remove_fields",
                        CrdtError::ScalarFieldShadowsContainer {
                            collection: collection.to_string(),
                            row_id: doc_id.to_string(),
                            field: field.to_string(),
                        },
                    ));
                }
            }
            let mut next_entries = entries.clone();
            let mut removed = 0usize;
            for &field in fields {
                if sorted_map_remove(&mut next_entries, field) {
                    removed += 1;
                }
            }
            Ok(RowWriteOutcome {
                next: Some(StoredNode::Map {
                    entries: next_entries,
                }),
                removed,
            })
        }
        CrdtUnitWrite::Delete => Ok(RowWriteOutcome {
            next: None,
            removed: 0,
        }),
    }
}

fn split_list_path(list_path: &str) -> (Vec<&str>, &str) {
    match list_path.rsplit_once('.') {
        Some((parents, last)) => (parents.split('.').collect(), last),
        None => (Vec::new(), list_path),
    }
}

fn path_unresolved(list_path: &str, segment: &str) -> CrdtError {
    CrdtError::BlockListPathUnresolved {
        list_path: list_path.to_string(),
        segment: segment.to_string(),
    }
}

/// Compute the updated `StoredNode` for one `CrdtListEdit`.
/// Returns `Ok(None)` for a no-op self-move after verifying row existence.
pub(super) fn compute_list_edit(
    collection: &str,
    doc_id: &str,
    current: Option<&StoredNode>,
    edit: CrdtListEdit<'_>,
) -> Result<Option<StoredNode>, LiteError> {
    let op_name = match edit {
        CrdtListEdit::Insert { .. } => "list_insert",
        CrdtListEdit::Delete { .. } => "list_delete",
        CrdtListEdit::Move { .. } => "list_move",
    };
    let Some(StoredNode::Map { entries }) = current else {
        return Err(LiteError::crdt(
            op_name,
            CrdtError::BlockListRowAbsent {
                collection: collection.to_string(),
                row_id: doc_id.to_string(),
            },
        ));
    };
    if let CrdtListEdit::Move {
        from_index,
        to_index,
        ..
    } = edit
        && from_index == to_index
    {
        return Ok(None);
    }

    let (list_path, create) = match edit {
        CrdtListEdit::Insert { list_path, .. } => (list_path, true),
        CrdtListEdit::Delete { list_path, .. } | CrdtListEdit::Move { list_path, .. } => {
            (list_path, false)
        }
    };
    let (parents, last) = split_list_path(list_path);

    // Pre-validate insert payload before cloning the row map.
    let new_block = match edit {
        CrdtListEdit::Insert { fields, .. } => {
            let mut block_entries = Vec::with_capacity(fields.len());
            for (name, value) in fields {
                sorted_map_upsert(
                    &mut block_entries,
                    name.clone(),
                    StoredNode::Scalar {
                        value: loro_to_value(value)?,
                    },
                );
            }
            Some(StoredNode::Map {
                entries: block_entries,
            })
        }
        _ => None,
    };

    let mut next_entries = entries.clone();
    let mut current_entries = &mut next_entries;
    for segment in parents {
        if sorted_map_get(current_entries, segment).is_none() {
            if !create {
                return Err(LiteError::crdt(
                    op_name,
                    path_unresolved(list_path, segment),
                ));
            }
            sorted_map_upsert(
                current_entries,
                segment.to_owned(),
                StoredNode::Map {
                    entries: Vec::new(),
                },
            );
        }
        let Some(StoredNode::Map { entries: child }) = sorted_map_get_mut(current_entries, segment)
        else {
            return Err(LiteError::crdt(
                op_name,
                path_unresolved(list_path, segment),
            ));
        };
        current_entries = child;
    }

    if sorted_map_get(current_entries, last).is_none() {
        if !create {
            return Err(LiteError::crdt(op_name, path_unresolved(list_path, last)));
        }
        sorted_map_upsert(
            current_entries,
            last.to_owned(),
            StoredNode::MovableList { items: Vec::new() },
        );
    }

    let items = match sorted_map_get_mut(current_entries, last) {
        Some(StoredNode::MovableList { items }) => items,
        Some(StoredNode::List { .. }) => {
            return Err(LiteError::crdt(
                op_name,
                CrdtError::BlockListNotMovable {
                    list_path: list_path.to_string(),
                },
            ));
        }
        _ => {
            return Err(LiteError::crdt(op_name, path_unresolved(list_path, last)));
        }
    };

    match edit {
        CrdtListEdit::Insert { index, .. } => {
            let at = index.min(items.len());
            if let Some(block) = new_block {
                items.insert(at, block);
            }
        }
        CrdtListEdit::Delete { index, .. } => {
            if index >= items.len() {
                return Err(LiteError::crdt(
                    op_name,
                    CrdtError::BlockListIndexOutOfBounds {
                        list_path: list_path.to_string(),
                        index,
                        len: items.len(),
                    },
                ));
            }
            items.remove(index);
        }
        CrdtListEdit::Move {
            from_index,
            to_index,
            ..
        } => {
            let len = items.len();
            for index in [from_index, to_index] {
                if index >= len {
                    return Err(LiteError::crdt(
                        op_name,
                        CrdtError::BlockListIndexOutOfBounds {
                            list_path: list_path.to_string(),
                            index,
                            len,
                        },
                    ));
                }
            }
            let block = items.remove(from_index);
            items.insert(to_index, block);
        }
    }

    Ok(Some(StoredNode::Map {
        entries: next_entries,
    }))
}

#[cfg(test)]
#[path = "local_store_tests.rs"]
mod tests;
