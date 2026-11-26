// SPDX-License-Identifier: BUSL-1.1

//! The Loro update that clears one document at every depth, then deletes it.
//!
//! Deleting a document's key leaves its child containers dead, and a Loro
//! snapshot still stores the state of a dead container. Clearing every child
//! first leaves those states empty, so a checkpoint holds no old value.

use loro::{Container, LoroDoc, LoroMap, ValueOrContainer};
use nodedb_crdt::CrdtState;

use crate::error::LiteError;

use super::local_rows::structural_copy;

/// The update that clears document `doc_id` of `collection` in `state` and
/// then deletes it, authored by `peer_id`. `None` when the document is absent.
///
/// The clearing commits as its own change, before the delete. A checkpoint
/// at the current frontier keeps only the delete change, so a removed value
/// that an operation carries, such as a counter decrement, is not kept.
pub(super) fn purge_update(
    collection: &str,
    doc_id: &str,
    state: &CrdtState,
    peer_id: u64,
) -> Result<Option<Vec<u8>>, LiteError> {
    let doc = structural_copy(collection, state)?;
    doc.set_peer_id(peer_id)
        .map_err(|error| purge_error(collection, error))?;
    let root = doc.get_map(collection);
    let Some(row) = root.get(doc_id) else {
        return Ok(None);
    };
    let before = doc.oplog_vv();
    clear(collection, row)?;
    doc.commit();
    root.delete(doc_id)
        .map_err(|error| purge_error(collection, error))?;
    doc.commit();
    export_since(collection, &doc, &before).map(Some)
}

fn export_since(
    collection: &str,
    doc: &LoroDoc,
    before: &loro::VersionVector,
) -> Result<Vec<u8>, LiteError> {
    doc.export(loro::ExportMode::updates(before))
        .map_err(|error| LiteError::Storage {
            detail: format!("purge update of '{collection}' failed to export: {error}"),
        })
}

fn purge_error(collection: &str, error: loro::LoroError) -> LiteError {
    LiteError::Storage {
        detail: format!("purge of a document in '{collection}' failed: {error}"),
    }
}

/// Remove every value inside `value`, at every depth.
fn clear(collection: &str, value: ValueOrContainer) -> Result<(), LiteError> {
    let fail = |error| purge_error(collection, error);
    let ValueOrContainer::Container(container) = value else {
        return Ok(());
    };
    match container {
        Container::Map(map) => clear_map(collection, &map),
        Container::List(list) => {
            for index in 0..list.len() {
                if let Some(child) = list.get(index) {
                    clear(collection, child)?;
                }
            }
            match list.len() {
                0 => Ok(()),
                len => list.delete(0, len).map_err(fail),
            }
        }
        Container::MovableList(list) => {
            for index in 0..list.len() {
                if let Some(child) = list.get(index) {
                    clear(collection, child)?;
                }
            }
            match list.len() {
                0 => Ok(()),
                len => list.delete(0, len).map_err(fail),
            }
        }
        Container::Text(text) => match text.len_unicode() {
            0 => Ok(()),
            len => text.delete(0, len).map_err(fail),
        },
        Container::Counter(counter) => {
            let value = counter.get_value();
            if value == 0.0 {
                return Ok(());
            }
            counter.decrement(value).map_err(fail)
        }
        Container::Tree(tree) => {
            for node in tree.nodes() {
                let meta = tree.get_meta(node).map_err(fail)?;
                clear_map(collection, &meta)?;
            }
            for root in tree.roots() {
                tree.delete(root).map_err(fail)?;
            }
            Ok(())
        }
        Container::Unknown(_) => Err(LiteError::Unsupported {
            detail: format!(
                "a document in '{collection}' holds a container this version cannot read, \
                 so its values cannot be purged. Upgrade before purging it"
            ),
        }),
    }
}

fn clear_map(collection: &str, map: &LoroMap) -> Result<(), LiteError> {
    let keys: Vec<String> = map.keys().map(|key| key.to_string()).collect();
    for key in keys {
        if let Some(child) = map.get(&key) {
            clear(collection, child)?;
        }
        map.delete(&key)
            .map_err(|error| purge_error(collection, error))?;
    }
    Ok(())
}
