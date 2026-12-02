// SPDX-License-Identifier: Apache-2.0

//! Durable source rows of the CSR node labels.
//!
//! Every labeled node of a graph collection has one source row in
//! `Namespace::Graph`. The row holds the whole label set of the node. It
//! commits in the batch of the write that changes the set, before the live
//! CSR takes the change. A CSR checkpoint holds no node labels. An open
//! installs every label from these rows, on the restored or rebuilt CSRs.
//!
//! Key: `graph:label:` ++ `u32be(len collection)` ++ `collection` ++ `node`.
//! The collection prefix selects every row of a drop and of a purge.
//!
//! Value: MessagePack `LabelRow { format_version: 1, labels }`, with the
//! labels sorted. A node with no label has no row.
//!
//! Labels are keyed by node name. A node id depends on CSR build order, so
//! an id-keyed restore labels the wrong nodes.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use nodedb_mem::ScopedMemory;
use nodedb_types::Namespace;

use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};

use super::CsrIndex;

/// The prefix of every node label source row.
const LABEL_PREFIX: &[u8] = b"graph:label:";
const FORMAT: u32 = 1;
/// The distinct node label names one CSR holds: one bit each of its bitset.
pub(crate) const MAX_NODE_LABEL_NAMES: usize = 64;

#[derive(zerompk::ToMessagePack, zerompk::FromMessagePack)]
struct LabelRow {
    format_version: u32,
    labels: Vec<String>,
}

pub(super) fn collection_prefix(collection: &str) -> Result<Vec<u8>, LiteError> {
    let length = u32::try_from(collection.len()).map_err(|_| LiteError::ProgramLimitExceeded {
        detail: format!(
            "graph collection name has {} bytes, over {}. Use a shorter name",
            collection.len(),
            u32::MAX
        ),
    })?;
    let mut key = LABEL_PREFIX.to_vec();
    key.extend_from_slice(&length.to_be_bytes());
    key.extend_from_slice(collection.as_bytes());
    Ok(key)
}

/// The source row key of `node` in graph collection `collection`.
fn label_key(collection: &str, node: &str) -> Result<Vec<u8>, LiteError> {
    let mut key = collection_prefix(collection)?;
    key.extend_from_slice(node.as_bytes());
    Ok(key)
}

/// The `(collection, node)` a source row key names. `None` for a key that
/// is not a node label source row key.
fn decode_key(key: &[u8]) -> Option<(String, String)> {
    let rest = key.strip_prefix(LABEL_PREFIX)?;
    let (length, rest) = rest.split_at_checked(4)?;
    let length = usize::try_from(u32::from_be_bytes(length.try_into().ok()?)).ok()?;
    let (collection, node) = rest.split_at_checked(length)?;
    let collection = std::str::from_utf8(collection).ok()?;
    let node = std::str::from_utf8(node).ok()?;
    Some((collection.to_owned(), node.to_owned()))
}

fn corrupted(collection: &str, node: &str, detail: impl std::fmt::Display) -> LiteError {
    LiteError::Corrupted {
        detail: format!(
            "node label source row of '{collection}'/'{node}': {detail}. Restore the database from a backup"
        ),
    }
}

/// The labels source row `value` of `collection`/`node` holds.
fn decode_row(collection: &str, node: &str, value: &[u8]) -> Result<Vec<String>, LiteError> {
    let row: LabelRow =
        zerompk::from_msgpack(value).map_err(|error| corrupted(collection, node, error))?;
    if row.format_version != FORMAT {
        return Err(corrupted(
            collection,
            node,
            format!("format version {} is not {FORMAT}", row.format_version),
        ));
    }
    Ok(row.labels)
}

/// The node label sets a unit writes, each the whole set of its node after
/// every change the unit staged on it.
#[derive(Default)]
pub(crate) struct NodeLabelRows {
    rows: BTreeMap<(String, String), BTreeSet<String>>,
}

impl NodeLabelRows {
    /// Add `labels` to `node` of `collection` when `set` is `true`, remove
    /// them when it is `false`. The first change of a node starts from its
    /// stored row. Later changes start from the result of the one before.
    pub(crate) async fn change<S: StorageEngine>(
        &mut self,
        storage: &S,
        collection: &str,
        node: &str,
        labels: &[String],
        set: bool,
    ) -> Result<(), LiteError> {
        let slot = (collection.to_owned(), node.to_owned());
        let row = match self.rows.entry(slot) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let key = label_key(collection, node)?;
                let stored = match storage.get(Namespace::Graph, &key).await? {
                    Some(value) => decode_row(collection, node, &value)?,
                    None => Vec::new(),
                };
                entry.insert(stored.into_iter().collect())
            }
        };
        for label in labels {
            if set {
                row.insert(label.clone());
            } else {
                row.remove(label);
            }
        }
        Ok(())
    }

    /// The source row writes of every changed set, with the incomplete CSR
    /// checkpoint state when there is one. An empty set removes its row.
    pub(crate) fn into_writes(self) -> Result<Vec<WriteOp>, LiteError> {
        if self.rows.is_empty() {
            return Ok(Vec::new());
        }
        let mut writes = Vec::with_capacity(self.rows.len() + 1);
        for ((collection, node), labels) in self.rows {
            let key = label_key(&collection, &node)?;
            if labels.is_empty() {
                writes.push(WriteOp::Delete {
                    ns: Namespace::Graph,
                    key,
                });
                continue;
            }
            let row = LabelRow {
                format_version: FORMAT,
                labels: labels.into_iter().collect(),
            };
            let value =
                zerompk::to_msgpack_vec(&row).map_err(|error| LiteError::Serialization {
                    detail: format!("node label source row of '{collection}'/'{node}': {error}"),
                })?;
            writes.push(WriteOp::Put {
                ns: Namespace::Graph,
                key,
                value,
            });
        }
        writes.push(super::checkpoint::incomplete_op()?);
        Ok(writes)
    }
}

/// The stored label set of one node.
pub(crate) struct StoredLabels {
    collection: String,
    node: String,
    labels: Vec<String>,
}

/// Every stored node label set, in key order.
///
/// An unreadable row fails with `Corrupted`: nothing else holds the labels.
pub(crate) async fn read_all<S: StorageEngine>(
    storage: &S,
) -> Result<Vec<StoredLabels>, LiteError> {
    let mut stored = Vec::new();
    for (key, value) in storage.scan_prefix(Namespace::Graph, LABEL_PREFIX).await? {
        let Some((collection, node)) = decode_key(&key) else {
            return Err(LiteError::Corrupted {
                detail: format!(
                    "node label source key {key:02X?} does not decode. Restore the database from a backup"
                ),
            });
        };
        let labels = decode_row(&collection, &node, &value)?;
        stored.push(StoredLabels {
            collection,
            node,
            labels,
        });
    }
    Ok(stored)
}

/// Install the label sets `stored` on the CSRs of `csr_map`.
///
/// A collection with labels and no CSR gets a new CSR that holds only its
/// labels.
pub(crate) fn install(
    csr_map: &mut HashMap<String, Arc<CsrIndex>>,
    stored: Vec<StoredLabels>,
    memory: &ScopedMemory,
) -> Result<(), LiteError> {
    for StoredLabels {
        collection,
        node,
        labels,
    } in stored
    {
        let slot = csr_map
            .entry(collection.clone())
            .or_insert_with(|| Arc::new(CsrIndex::new(memory.clone())));
        let csr = super::published::cow_csr_mut(slot, memory)?;
        for label in labels {
            let installed = csr.add_node_label(&node, &label).map_err(|error| {
                LiteError::Storage {
                    detail: format!(
                        "installing label '{label}' of node '{collection}'/'{node}' failed: {error}"
                    ),
                }
            })?;
            if !installed {
                return Err(LiteError::Storage {
                    detail: format!(
                        "installing label '{label}' of node '{collection}'/'{node}' passed the {MAX_NODE_LABEL_NAMES} distinct node labels of the CSR"
                    ),
                });
            }
        }
    }
    Ok(())
}

/// Install every stored node label on the CSRs of `csr_map`.
pub(crate) async fn restore<S: StorageEngine>(
    storage: &S,
    csr_map: &mut HashMap<String, Arc<CsrIndex>>,
    memory: &ScopedMemory,
) -> Result<(), LiteError> {
    install(csr_map, read_all(storage).await?, memory)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::graph_ops::test_memory as memory;
    use crate::storage::pagedb_storage::PagedbStorageMem;

    fn labels_of(csr: &CsrIndex, name: &str) -> Vec<String> {
        let Some(id) = csr.node_id_raw(name) else {
            return Vec::new();
        };
        let mut labels: Vec<String> = csr.node_labels(id).into_iter().map(str::to_owned).collect();
        labels.sort();
        labels
    }

    #[test]
    fn keys_roundtrip_and_stay_under_their_collection_prefix() {
        for collection in ["", "g", "a:b", "g\0", "文"] {
            for node in ["", "n", "\0", "😀"] {
                let key = label_key(collection, node).unwrap();
                assert_eq!(
                    decode_key(&key).unwrap(),
                    (collection.to_owned(), node.to_owned())
                );
                assert!(key.starts_with(&collection_prefix(collection).unwrap()));
            }
        }
        assert!(decode_key(b"graph:_seg_idx:g").is_none());
        assert!(
            !label_key("gg", "n")
                .unwrap()
                .starts_with(&collection_prefix("g").unwrap())
        );
    }

    #[tokio::test]
    async fn changes_chain_from_the_stored_row_and_install_by_node_name() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let mut first = NodeLabelRows::default();
        let set = ["Person".to_string(), "Admin".to_string()];
        first.change(&storage, "g", "b", &set, true).await.unwrap();
        first
            .change(&storage, "g", "lonely", &["Tag".to_string()], true)
            .await
            .unwrap();
        storage
            .batch_write(&first.into_writes().unwrap())
            .await
            .unwrap();

        let mut second = NodeLabelRows::default();
        second
            .change(&storage, "g", "b", &["Admin".to_string()], false)
            .await
            .unwrap();
        second
            .change(&storage, "g", "lonely", &["Tag".to_string()], false)
            .await
            .unwrap();
        storage
            .batch_write(&second.into_writes().unwrap())
            .await
            .unwrap();

        // The restored CSR interns its nodes in another order.
        let mut csr = CsrIndex::new(memory());
        csr.add_edge("b", "E", "a").unwrap();
        let mut map = HashMap::new();
        map.insert("g".to_string(), Arc::new(csr));
        restore(&storage, &mut map, &memory()).await.unwrap();
        let csr = &map["g"];
        assert_eq!(labels_of(csr, "b"), vec!["Person".to_string()]);
        assert!(labels_of(csr, "a").is_empty());
        assert!(
            csr.node_id_raw("lonely").is_none(),
            "an emptied set leaves no row"
        );
    }

    #[tokio::test]
    async fn a_collection_delete_removes_only_its_rows() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let mut rows = NodeLabelRows::default();
        let label = ["L".to_string()];
        rows.change(&storage, "g", "a", &label, true).await.unwrap();
        rows.change(&storage, "gg", "a", &label, true)
            .await
            .unwrap();
        storage
            .batch_write(&rows.into_writes().unwrap())
            .await
            .unwrap();

        let deletes = crate::engine::graph::label_clear::collection_deletes(&storage, "g")
            .await
            .unwrap();
        // One row delete and the incomplete checkpoint state.
        assert_eq!(deletes.len(), 2);
        storage.batch_write(&deletes).await.unwrap();
        let mut map = HashMap::new();
        restore(&storage, &mut map, &memory()).await.unwrap();
        assert!(!map.contains_key("g"));
        assert_eq!(labels_of(&map["gg"], "a"), vec!["L".to_string()]);
        assert!(
            crate::engine::graph::label_clear::collection_deletes(&storage, "g")
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn an_unreadable_row_fails_the_install() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        storage
            .put(Namespace::Graph, &label_key("g", "a").unwrap(), b"\xc1")
            .await
            .unwrap();
        let mut map = HashMap::new();
        let error = restore(&storage, &mut map, &memory()).await.unwrap_err();
        assert!(matches!(error, LiteError::Corrupted { .. }));
    }
}
