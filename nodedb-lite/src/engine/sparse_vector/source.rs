// SPDX-License-Identifier: Apache-2.0

//! Durable source rows of the public sparse writes.
//!
//! A public sparse insert or delete commits one source row in
//! `Namespace::Vector`. The row commits in the same batch as the
//! incomplete checkpoint state. A document write of the same document
//! removes the rows of that document in its batch, since its derived
//! entries replace every sparse entry of the document. A flush stores the
//! checkpoint, removes every row and writes the complete state in one
//! batch. An open that finds the state incomplete loads the checkpoint and
//! then applies every row.
//!
//! Key: `sparse_source:` ++ `u32be(len collection)` ++ `collection` ++
//! `u32be(len doc_id)` ++ `doc_id` ++ `field`. `field` is the normalized
//! field of [`SparseIndexKey`]. The collection and document prefixes select
//! every row of a clear and of a document write. Every key sorts outside the
//! checkpoint range `sparse:` to `sparse;`.
//!
//! Value: MessagePack `SourceRow { format_version: 1, ordinal, entries }`.
//! `ordinal` is the system-time ordinal of the write that stored the row.
//! `entries` holds the sorted `(dimension, weight)` pairs of an insert. It
//! is `None` for a delete, which removes the entry the checkpoint holds.

use nodedb_types::{Namespace, SparseVector};

use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::prefix_deletes::deletes_under;
use crate::storage::source_key::{push_component, read_component};

use super::key::SparseIndexKey;

/// The prefix of every source row.
pub(crate) const SOURCE_PREFIX: &[u8] = b"sparse_source:";
const FORMAT: u32 = 1;

#[derive(zerompk::ToMessagePack, zerompk::FromMessagePack)]
struct SourceRow {
    format_version: u32,
    ordinal: i64,
    entries: Option<Vec<(u32, f32)>>,
}

/// One stored source row.
pub(crate) struct StoredSparseSource {
    pub(crate) key: SparseIndexKey,
    pub(crate) doc_id: String,
    /// The vector of an insert. `None` for a delete.
    pub(crate) vector: Option<SparseVector>,
}

fn collection_prefix(collection: &str) -> Result<Vec<u8>, LiteError> {
    let mut key = SOURCE_PREFIX.to_vec();
    push_component(&mut key, "sparse", "collection", collection)?;
    Ok(key)
}

fn document_prefix(collection: &str, doc_id: &str) -> Result<Vec<u8>, LiteError> {
    let mut key = collection_prefix(collection)?;
    push_component(&mut key, "sparse", "document id", doc_id)?;
    Ok(key)
}

/// The source row key of index `key` for `doc_id`.
pub(crate) fn source_key(key: &SparseIndexKey, doc_id: &str) -> Result<Vec<u8>, LiteError> {
    let mut out = document_prefix(key.collection(), doc_id)?;
    out.extend_from_slice(key.field().as_bytes());
    Ok(out)
}

/// The index and document a source row key names. `None` for a key that
/// is not a source row key.
pub(crate) fn decode_key(key: &[u8]) -> Option<(SparseIndexKey, String)> {
    let mut rest = key.strip_prefix(SOURCE_PREFIX)?;
    let collection = read_component(&mut rest)?;
    let doc_id = read_component(&mut rest)?;
    let field = std::str::from_utf8(rest).ok()?;
    if field.is_empty() {
        return None;
    }
    Some((SparseIndexKey::new(collection, field), doc_id.to_owned()))
}

/// The write that stores the source row of index `key` for `doc_id`,
/// written at `ordinal`. `vector` is `None` for a delete.
pub(crate) fn put_op(
    key: &SparseIndexKey,
    doc_id: &str,
    vector: Option<&SparseVector>,
    ordinal: i64,
) -> Result<WriteOp, LiteError> {
    let row = SourceRow {
        format_version: FORMAT,
        ordinal,
        entries: vector.map(|vector| vector.entries().to_vec()),
    };
    let value = zerompk::to_msgpack_vec(&row).map_err(|error| LiteError::Serialization {
        detail: format!(
            "sparse source row of {:?}.{:?} for {doc_id:?}: {error}",
            key.collection(),
            key.field()
        ),
    })?;
    Ok(WriteOp::Put {
        ns: Namespace::Vector,
        key: source_key(key, doc_id)?,
        value,
    })
}

/// The write that removes the source row of index `key` for `doc_id`.
pub(crate) fn delete_op(key: &SparseIndexKey, doc_id: &str) -> Result<WriteOp, LiteError> {
    Ok(WriteOp::Delete {
        ns: Namespace::Vector,
        key: source_key(key, doc_id)?,
    })
}

/// The writes that remove every source row of `collection`.
pub(crate) async fn collection_deletes<S: StorageEngine>(
    storage: &S,
    collection: &str,
) -> Result<Vec<WriteOp>, LiteError> {
    deletes_under(storage, Namespace::Vector, &collection_prefix(collection)?).await
}

/// The writes that remove every source row.
pub(crate) async fn all_deletes<S: StorageEngine>(storage: &S) -> Result<Vec<WriteOp>, LiteError> {
    deletes_under(storage, Namespace::Vector, SOURCE_PREFIX).await
}

fn invalid_row(key: &[u8], detail: impl std::fmt::Display) -> LiteError {
    LiteError::Serialization {
        detail: format!("sparse source row {key:02X?}: {detail}. Restore a valid backup"),
    }
}

/// Every stored source row, in key order.
///
/// Fails with `Serialization` for a row that does not decode, so an open
/// never applies a partial set.
pub(crate) async fn read_all<S: StorageEngine>(
    storage: &S,
) -> Result<Vec<StoredSparseSource>, LiteError> {
    let mut rows = Vec::new();
    for (raw, value) in storage
        .scan_prefix(Namespace::Vector, SOURCE_PREFIX)
        .await?
    {
        let Some((key, doc_id)) = decode_key(&raw) else {
            return Err(invalid_row(&raw, "the key does not decode"));
        };
        let row: SourceRow =
            zerompk::from_msgpack(&value).map_err(|error| invalid_row(&raw, error))?;
        if row.format_version != FORMAT {
            return Err(invalid_row(
                &raw,
                format!("format {} is not {FORMAT}", row.format_version),
            ));
        }
        let vector = row
            .entries
            .map(SparseVector::from_entries)
            .transpose()
            .map_err(|error| invalid_row(&raw, error))?;
        rows.push(StoredSparseSource {
            key,
            doc_id,
            vector,
        });
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::pagedb_storage::PagedbStorageMem;

    fn vector(entries: &[(u32, f32)]) -> SparseVector {
        SparseVector::from_entries(entries.to_vec()).unwrap()
    }

    #[test]
    fn keys_roundtrip_and_sort_outside_the_checkpoint_range() {
        for collection in ["", "a:b", "a\0b", "文"] {
            for doc in ["", "d", "\0", "😀"] {
                for field in ["", "terms", "b:c"] {
                    let index = SparseIndexKey::new(collection, field);
                    let key = source_key(&index, doc).unwrap();
                    assert_eq!(decode_key(&key).unwrap(), (index, doc.to_owned()));
                    assert!(key.as_slice() > b"sparse;".as_slice());
                }
            }
        }
        assert!(decode_key(b"sparse:\xFF\x00").is_none());
    }

    #[tokio::test]
    async fn rows_roundtrip_and_prefix_deletes_select_their_scope() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let terms = SparseIndexKey::new("c", "terms");
        let ops = vec![
            put_op(&terms, "a", Some(&vector(&[(1, 2.0)])), 7).unwrap(),
            put_op(&terms, "b", None, 8).unwrap(),
            put_op(&SparseIndexKey::new("cc", "terms"), "a", None, 9).unwrap(),
        ];
        storage.batch_write(&ops).await.unwrap();
        let rows = read_all(&storage).await.unwrap();
        assert_eq!(rows.len(), 3);
        assert!(rows.iter().any(|row| row.key == terms
            && row.doc_id == "a"
            && row.vector.as_ref() == Some(&vector(&[(1, 2.0)]))));
        assert!(
            rows.iter()
                .any(|row| row.key == terms && row.doc_id == "b" && row.vector.is_none())
        );

        let deletes = collection_deletes(&storage, "c").await.unwrap();
        assert_eq!(deletes.len(), 2);
        storage.batch_write(&deletes).await.unwrap();
        let left = read_all(&storage).await.unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].key.collection(), "cc");
        assert_eq!(all_deletes(&storage).await.unwrap().len(), 1);
    }
}
