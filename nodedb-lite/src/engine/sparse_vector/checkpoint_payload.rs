// SPDX-License-Identifier: Apache-2.0

//! Strict document-vector payload reconstruction.

use nodedb_types::SparseVector;
use nodedb_types::error::NodeDbResult;
use zerompk::{FromMessagePack, Read, SliceReader};

use super::checkpoint::SerDocument;
use super::index::SparseInvertedIndex;
use super::key::invalid_checkpoint;

pub(super) fn decode_documents(key: &[u8], bytes: &[u8]) -> NodeDbResult<SparseInvertedIndex> {
    let mut reader = SliceReader::new(bytes);
    let documents = Vec::<SerDocument>::read(&mut reader)
        .map_err(|error| invalid_checkpoint(key, format!("invalid document payload: {error}")))?;
    if !matches!(reader.peek_marker(), Err(zerompk::Error::BufferTooSmall)) {
        return Err(invalid_checkpoint(
            key,
            "document payload contains trailing bytes",
        ));
    }
    if documents.len() > u32::MAX as usize {
        return Err(invalid_checkpoint(
            key,
            "document count exceeds the sparse index ID limit",
        ));
    }
    let mut index = SparseInvertedIndex::new();
    for (id, entries) in documents {
        if index.contains_document(&id) {
            return Err(invalid_checkpoint(
                key,
                format!("duplicate document ID {id:?}"),
            ));
        }
        if entries
            .iter()
            .any(|(_, weight)| !weight.is_finite() || *weight == 0.0)
            || entries.windows(2).any(|pair| pair[0].0 >= pair[1].0)
        {
            return Err(invalid_checkpoint(
                key,
                format!("noncanonical sparse entries for document {id:?}"),
            ));
        }
        let vector = SparseVector::from_entries(entries).map_err(|error| {
            invalid_checkpoint(key, format!("invalid vector for document {id:?}: {error}"))
        })?;
        index.insert(&id, &vector);
    }
    Ok(index)
}
