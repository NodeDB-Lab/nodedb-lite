// SPDX-License-Identifier: Apache-2.0

//! Durable source rows of the live R-tree entries.
//!
//! Every live entry of a spatial index has one source row in
//! `Namespace::Spatial`. The row commits in the same batch as the write
//! that creates, replaces or removes the entry. An open that cannot trust
//! the flushed checkpoint rebuilds every R-tree from these rows.
//!
//! Key: `spatial:source:` ++ `u32be(len collection)` ++ `collection` ++
//! `u32be(len doc_id)` ++ `doc_id` ++ `field`. The collection and document
//! prefixes select every row of a truncate and of a purge.
//!
//! Value: MessagePack `SourceRow { format_version: 1, ordinal, geometry }`.
//! `ordinal` is the system-time ordinal of the write that stored the row.

use nodedb_types::Namespace;
use nodedb_types::geometry::SridGeometry;

use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};

/// The prefix of every source row. Every checkpoint key sorts before it.
pub(crate) const SOURCE_PREFIX: &[u8] = b"spatial:source:";
/// The first key past every source row.
pub(crate) const SOURCE_END: &[u8] = b"spatial:source;";
const FORMAT: u32 = 1;
const PAGE: usize = 128;

#[derive(zerompk::ToMessagePack, zerompk::FromMessagePack)]
struct SourceRow {
    format_version: u32,
    ordinal: i64,
    geometry: SridGeometry,
}

/// One stored source row.
pub(crate) struct StoredSource {
    pub(crate) collection: String,
    pub(crate) field: String,
    pub(crate) doc_id: String,
    pub(crate) ordinal: i64,
    pub(crate) geometry: SridGeometry,
}

fn push_component(key: &mut Vec<u8>, name: &str, value: &str) -> Result<(), LiteError> {
    let length = u32::try_from(value.len()).map_err(|_| LiteError::ProgramLimitExceeded {
        detail: format!(
            "spatial source {name} has {} bytes, over {}. Use a shorter {name}",
            value.len(),
            u32::MAX
        ),
    })?;
    key.extend_from_slice(&length.to_be_bytes());
    key.extend_from_slice(value.as_bytes());
    Ok(())
}

fn collection_prefix(collection: &str) -> Result<Vec<u8>, LiteError> {
    let mut key = SOURCE_PREFIX.to_vec();
    push_component(&mut key, "collection", collection)?;
    Ok(key)
}

fn document_prefix(collection: &str, doc_id: &str) -> Result<Vec<u8>, LiteError> {
    let mut key = collection_prefix(collection)?;
    push_component(&mut key, "document id", doc_id)?;
    Ok(key)
}

/// The source row key of `collection.field` for `doc_id`.
pub(crate) fn source_key(
    collection: &str,
    field: &str,
    doc_id: &str,
) -> Result<Vec<u8>, LiteError> {
    let mut key = document_prefix(collection, doc_id)?;
    key.extend_from_slice(field.as_bytes());
    Ok(key)
}

fn read_component<'a>(input: &mut &'a [u8]) -> Option<&'a str> {
    let (length, rest) = input.split_at_checked(4)?;
    let length = usize::try_from(u32::from_be_bytes(length.try_into().ok()?)).ok()?;
    let (value, rest) = rest.split_at_checked(length)?;
    *input = rest;
    std::str::from_utf8(value).ok()
}

/// The `(collection, field, doc_id)` a source row key names. `None` for a
/// key that is not a source row key.
pub(crate) fn decode_key(key: &[u8]) -> Option<(String, String, String)> {
    let mut rest = key.strip_prefix(SOURCE_PREFIX)?;
    let collection = read_component(&mut rest)?;
    let doc_id = read_component(&mut rest)?;
    let field = std::str::from_utf8(rest).ok()?;
    Some((collection.to_owned(), field.to_owned(), doc_id.to_owned()))
}

/// The write that stores `geometry` as the source row of `collection.field`
/// for `doc_id`, written at `ordinal`.
pub(crate) fn put_op(
    collection: &str,
    field: &str,
    doc_id: &str,
    geometry: &SridGeometry,
    ordinal: i64,
) -> Result<WriteOp, LiteError> {
    let row = SourceRow {
        format_version: FORMAT,
        ordinal,
        geometry: geometry.clone(),
    };
    let value = zerompk::to_msgpack_vec(&row).map_err(|error| LiteError::Serialization {
        detail: format!("spatial source row of {collection:?}.{field:?} for {doc_id:?}: {error}"),
    })?;
    Ok(WriteOp::Put {
        ns: Namespace::Spatial,
        key: source_key(collection, field, doc_id)?,
        value,
    })
}

/// The write that removes the source row of `collection.field` for `doc_id`.
pub(crate) fn delete_op(collection: &str, field: &str, doc_id: &str) -> Result<WriteOp, LiteError> {
    Ok(WriteOp::Delete {
        ns: Namespace::Spatial,
        key: source_key(collection, field, doc_id)?,
    })
}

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

async fn deletes_under<S: StorageEngine>(
    storage: &S,
    prefix: &[u8],
) -> Result<Vec<WriteOp>, LiteError> {
    let end = prefix_end(prefix);
    let mut deletes = Vec::new();
    let mut start = prefix.to_vec();
    loop {
        let keys = storage
            .scan_keys_range(Namespace::Spatial, Some(&start), end.as_deref(), PAGE)
            .await?;
        let Some(last) = keys.last() else {
            return Ok(deletes);
        };
        start = last.clone();
        start.push(0);
        deletes.extend(keys.into_iter().map(|key| WriteOp::Delete {
            ns: Namespace::Spatial,
            key,
        }));
    }
}

/// The writes that remove every source row of `collection`.
pub(crate) async fn collection_deletes<S: StorageEngine>(
    storage: &S,
    collection: &str,
) -> Result<Vec<WriteOp>, LiteError> {
    deletes_under(storage, &collection_prefix(collection)?).await
}

/// The writes that remove every source row of `doc_id` in `collection`.
pub(crate) async fn document_deletes<S: StorageEngine>(
    storage: &S,
    collection: &str,
    doc_id: &str,
) -> Result<Vec<WriteOp>, LiteError> {
    deletes_under(storage, &document_prefix(collection, doc_id)?).await
}

/// Every stored source row, in key order.
///
/// Fails with `Serialization` for a row that does not decode, so an open
/// never rebuilds from a partial set.
pub(crate) async fn read_all<S: StorageEngine>(
    storage: &S,
) -> Result<Vec<StoredSource>, LiteError> {
    let mut rows = Vec::new();
    for (key, value) in storage
        .scan_prefix(Namespace::Spatial, SOURCE_PREFIX)
        .await?
    {
        let Some((collection, field, doc_id)) = decode_key(&key) else {
            return Err(LiteError::Serialization {
                detail: format!(
                    "spatial source key {key:02X?} does not decode. Restore a valid backup"
                ),
            });
        };
        let row: SourceRow = zerompk::from_msgpack(&value).map_err(|error| {
            LiteError::Serialization {
                detail: format!(
                    "spatial source row of {collection:?}.{field:?} for {doc_id:?}: {error}. Restore a valid backup"
                ),
            }
        })?;
        if row.format_version != FORMAT {
            return Err(LiteError::Serialization {
                detail: format!(
                    "spatial source row of {collection:?}.{field:?} for {doc_id:?} has format {}, not {FORMAT}. Restore a valid backup",
                    row.format_version
                ),
            });
        }
        rows.push(StoredSource {
            collection,
            field,
            doc_id,
            ordinal: row.ordinal,
            geometry: row.geometry,
        });
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use nodedb_types::geometry::Geometry;

    use super::*;
    use crate::storage::pagedb_storage::PagedbStorageMem;

    fn point() -> SridGeometry {
        SridGeometry::wgs84(Geometry::point(1.0, 2.0))
    }

    #[test]
    fn keys_roundtrip_and_sort_inside_the_source_range() {
        for collection in ["", "a:b", "a\0b", "文"] {
            for doc in ["", "d", "\0", "😀"] {
                for field in ["", "loc", "b:c"] {
                    let key = source_key(collection, field, doc).unwrap();
                    assert_eq!(
                        decode_key(&key).unwrap(),
                        (collection.to_owned(), field.to_owned(), doc.to_owned())
                    );
                    assert!(key.as_slice() >= SOURCE_PREFIX && key.as_slice() < SOURCE_END);
                }
            }
        }
        assert!(decode_key(b"spatial:rtree:k00").is_none());
    }

    #[tokio::test]
    async fn rows_roundtrip_and_prefix_deletes_select_their_scope() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let ops = vec![
            put_op("c", "loc", "a", &point(), 7).unwrap(),
            put_op("c", "loc", "b", &point(), 8).unwrap(),
            put_op("c", "alt", "a", &point(), 9).unwrap(),
            put_op("cc", "loc", "a", &point(), 10).unwrap(),
        ];
        storage.batch_write(&ops).await.unwrap();
        let rows = read_all(&storage).await.unwrap();
        assert_eq!(rows.len(), 4);
        assert!(rows.iter().any(|row| row.collection == "c"
            && row.field == "alt"
            && row.doc_id == "a"
            && row.ordinal == 9
            && row.geometry == point()));

        assert_eq!(document_deletes(&storage, "c", "a").await.unwrap().len(), 2);
        let deletes = collection_deletes(&storage, "c").await.unwrap();
        assert_eq!(deletes.len(), 3);
        storage.batch_write(&deletes).await.unwrap();
        let left = read_all(&storage).await.unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].collection, "cc");
    }
}
