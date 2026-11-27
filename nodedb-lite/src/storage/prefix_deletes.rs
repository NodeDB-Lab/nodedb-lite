// SPDX-License-Identifier: Apache-2.0

//! The writes that remove every key under one prefix of a namespace.

use nodedb_types::Namespace;

use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};

const PAGE: usize = 128;

/// The first key past every key that starts with `prefix`. `None` when no
/// such key exists.
fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < u8::MAX {
            end.push(last + 1);
            return Some(end);
        }
    }
    None
}

/// A delete for every key of `ns` that starts with `prefix`, in key order.
pub(crate) async fn deletes_under<S: StorageEngine>(
    storage: &S,
    ns: Namespace,
    prefix: &[u8],
) -> Result<Vec<WriteOp>, LiteError> {
    let end = prefix_end(prefix);
    let mut deletes = Vec::new();
    let mut start = prefix.to_vec();
    loop {
        let keys = storage
            .scan_keys_range(ns, Some(&start), end.as_deref(), PAGE)
            .await?;
        let Some(last) = keys.last() else {
            return Ok(deletes);
        };
        start = last.clone();
        start.push(0);
        deletes.extend(keys.into_iter().map(|key| WriteOp::Delete { ns, key }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::pagedb_storage::PagedbStorageMem;

    #[test]
    fn the_end_follows_every_key_under_the_prefix() {
        assert_eq!(prefix_end(b"ab"), Some(b"ac".to_vec()));
        assert_eq!(prefix_end(b"a\xff"), Some(b"b".to_vec()));
        assert_eq!(prefix_end(b"\xff\xff"), None);
    }

    #[tokio::test]
    async fn only_keys_under_the_prefix_are_deleted() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        for key in [&b"p"[..], b"p\x00", b"pa", b"pz", b"q", b"o"] {
            storage.put(Namespace::Graph, key, b"v").await.unwrap();
        }
        let deletes = deletes_under(&storage, Namespace::Graph, b"p")
            .await
            .unwrap();
        let keys: Vec<Vec<u8>> = deletes
            .into_iter()
            .map(|write| match write {
                WriteOp::Delete { key, .. } => key,
                WriteOp::Put { key, .. } => key,
            })
            .collect();
        assert_eq!(
            keys,
            vec![
                b"p".to_vec(),
                b"p\x00".to_vec(),
                b"pa".to_vec(),
                b"pz".to_vec()
            ]
        );
    }
}
