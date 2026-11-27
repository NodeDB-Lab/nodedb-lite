// SPDX-License-Identifier: Apache-2.0

//! The node label checkpoint of every CSR.
//!
//! A CSR checkpoint holds nodes and edges, not node labels. Node labels live
//! only in the CSR, so each flush stores them in one Meta row, in the batch
//! that stores the CSR collection catalog. An open installs them on the
//! restored CSRs. A rebuild from the edge rows keeps them.
//!
//! Labels are keyed by node name. A node id depends on CSR build order, so
//! an id-keyed restore labels the wrong nodes.

use std::collections::HashMap;

use nodedb_mem::ScopedMemory;
use nodedb_types::Namespace;

use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};

use super::CsrIndex;

const KEY: &[u8] = b"meta:csr_node_labels";
const FORMAT: u32 = 1;

/// The labeled nodes of one CSR, as `(node, labels)`, sorted by node.
type LabeledNodes = Vec<(String, Vec<String>)>;

#[derive(zerompk::ToMessagePack, zerompk::FromMessagePack)]
struct NodeLabelCheckpoint {
    format_version: u32,
    /// `(collection, labeled nodes)`, sorted by collection.
    collections: Vec<(String, LabeledNodes)>,
}

/// The write that stores the node labels of every CSR in `csr_map`.
pub(crate) fn checkpoint_op(csr_map: &HashMap<String, CsrIndex>) -> Result<WriteOp, LiteError> {
    let mut collections: Vec<(String, LabeledNodes)> = csr_map
        .iter()
        .map(|(collection, csr)| {
            let mut nodes: LabeledNodes = csr
                .labeled_nodes()
                .into_iter()
                .map(|(node, labels)| {
                    let labels = labels.into_iter().map(str::to_owned).collect();
                    (node.to_owned(), labels)
                })
                .collect();
            nodes.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            (collection.clone(), nodes)
        })
        .filter(|(_, nodes)| !nodes.is_empty())
        .collect();
    collections.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    let checkpoint = NodeLabelCheckpoint {
        format_version: FORMAT,
        collections,
    };
    let bytes = zerompk::to_msgpack_vec(&checkpoint).map_err(|error| LiteError::Serialization {
        detail: format!("CSR node label checkpoint: {error}"),
    })?;
    Ok(WriteOp::Put {
        ns: Namespace::Meta,
        key: KEY.to_vec(),
        value: crate::storage::checksum::wrap(&bytes),
    })
}

/// Install the stored node labels on the CSRs of `csr_map`.
///
/// A collection with labels and no restored CSR gets a new CSR that holds
/// only its labels. The open then rebuilds its edges from the edge rows.
/// An unreadable checkpoint fails the open: nothing else holds the labels.
pub(crate) async fn restore<S: StorageEngine>(
    storage: &S,
    csr_map: &mut HashMap<String, CsrIndex>,
    memory: &ScopedMemory,
) -> Result<(), LiteError> {
    let Some(envelope) = storage.get(Namespace::Meta, KEY).await? else {
        return Ok(());
    };
    let corrupted = |detail: String| LiteError::Corrupted {
        detail: format!("CSR node label checkpoint: {detail}. Restore the database from a backup"),
    };
    let bytes = crate::storage::checksum::unwrap(&envelope)
        .ok_or_else(|| corrupted("checksum mismatch".into()))?;
    let checkpoint = zerompk::from_msgpack::<NodeLabelCheckpoint>(&bytes)
        .map_err(|error| corrupted(error.to_string()))?;
    if checkpoint.format_version != FORMAT {
        return Err(corrupted(format!(
            "format version {} is not {FORMAT}",
            checkpoint.format_version
        )));
    }
    for (collection, nodes) in checkpoint.collections {
        let csr = csr_map
            .entry(collection.clone())
            .or_insert_with(|| CsrIndex::new(memory.clone()));
        for (node, labels) in nodes {
            for label in labels {
                let installed = csr.add_node_label(&node, &label).map_err(|error| {
                    LiteError::Storage {
                        detail: format!(
                            "restoring label '{label}' of node '{collection}'/'{node}' failed: {error}"
                        ),
                    }
                })?;
                if !installed {
                    return Err(LiteError::Storage {
                        detail: format!(
                            "restoring label '{label}' of node '{collection}'/'{node}' passed the distinct node label limit of the CSR"
                        ),
                    });
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::graph_ops::test_memory as memory;
    use crate::storage::pagedb_storage::PagedbStorageMem;

    #[tokio::test]
    async fn labels_round_trip_by_node_name() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let mut csr = CsrIndex::new(memory());
        csr.add_edge("a", "E", "b").unwrap();
        csr.add_node_label("b", "Person").unwrap();
        csr.add_node_label("lonely", "Tag").unwrap();
        let mut live = HashMap::new();
        live.insert("g".to_string(), csr);
        storage
            .batch_write(&[checkpoint_op(&live).unwrap()])
            .await
            .unwrap();

        // The restored CSR interns its nodes in another order.
        let mut restored_csr = CsrIndex::new(memory());
        restored_csr.add_edge("b", "E", "a").unwrap();
        let mut restored = HashMap::new();
        restored.insert("g".to_string(), restored_csr);
        restore(&storage, &mut restored, &memory()).await.unwrap();
        let csr = &restored["g"];
        let labels = |name: &str| -> Vec<String> {
            let id = csr.node_id_raw(name).unwrap();
            csr.node_labels(id).into_iter().map(str::to_owned).collect()
        };
        assert_eq!(labels("b"), vec!["Person".to_string()]);
        assert_eq!(labels("lonely"), vec!["Tag".to_string()]);
        assert!(labels("a").is_empty());
    }

    #[tokio::test]
    async fn an_unreadable_checkpoint_fails_the_restore() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        storage.put(Namespace::Meta, KEY, b"\xc1").await.unwrap();
        let mut map = HashMap::new();
        let error = restore(&storage, &mut map, &memory()).await.unwrap_err();
        assert!(matches!(error, LiteError::Corrupted { .. }));
    }
}
