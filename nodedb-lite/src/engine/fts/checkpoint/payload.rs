// SPDX-License-Identifier: Apache-2.0

//! Exact payload decoding without retaining an entire posting segment.

use nodedb_types::error::NodeDbResult;
use zerompk::{FromMessagePack, Read, SliceReader};

use super::format::SerPosting;
use super::keys::invalid;

pub(super) fn decode<'de, T: FromMessagePack<'de>>(
    key: &[u8],
    bytes: &'de [u8],
) -> NodeDbResult<T> {
    let mut reader = SliceReader::new(bytes);
    let value = T::read(&mut reader).map_err(|error| invalid(key, error))?;
    finish(key, &mut reader)?;
    Ok(value)
}

fn finish(key: &[u8], reader: &mut SliceReader<'_>) -> NodeDbResult<()> {
    if !matches!(reader.peek_marker(), Err(zerompk::Error::BufferTooSmall)) {
        return Err(invalid(key, "payload contains trailing bytes"));
    }
    Ok(())
}

pub(super) fn metadata(key: &[u8], subkey: &str, bytes: &[u8]) -> NodeDbResult<()> {
    match subkey {
        "fieldnorms" => Ok(()),
        "analyzer" | "language" => std::str::from_utf8(bytes)
            .map(|_| ())
            .map_err(|_| invalid(key, "metadata is not UTF-8")),
        "fuzzy" if bytes == b"0" || bytes == b"1" => Ok(()),
        _ => Err(invalid(key, "invalid metadata payload")),
    }
}

pub(super) fn posting(key: &[u8], posting: &SerPosting) -> NodeDbResult<()> {
    if posting.0 == 0 || posting.0 == u32::MAX || posting.1 == 0 {
        return Err(invalid(
            key,
            "posting has an unassigned surrogate or zero frequency",
        ));
    }
    if (!posting.3.is_empty() && posting.3.len() != posting.1 as usize)
        || posting.3.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err(invalid(
            key,
            "posting positions disagree with its frequency or order",
        ));
    }
    Ok(())
}

pub(super) fn postings(
    key: &[u8],
    postings: &[SerPosting],
    mut visit: impl FnMut(&SerPosting) -> NodeDbResult<()>,
) -> NodeDbResult<()> {
    let mut previous = None;
    for value in postings {
        posting(key, value)?;
        if previous.is_some_and(|id| id >= value.0) {
            return Err(invalid(key, "posting surrogates are not strictly ordered"));
        }
        previous = Some(value.0);
        visit(value)?;
    }
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
pub(super) fn segment(
    key: &[u8],
    bytes: &[u8],
    mut visit: impl FnMut(&str, Vec<SerPosting>) -> NodeDbResult<()>,
) -> NodeDbResult<()> {
    let mut reader = SliceReader::new(bytes);
    let count = reader
        .read_array_len()
        .map_err(|error| invalid(key, error))?;
    let mut previous: Option<String> = None;
    for _ in 0..count {
        let (term, values) =
            <(String, Vec<SerPosting>)>::read(&mut reader).map_err(|error| invalid(key, error))?;
        if term.is_empty() || previous.as_ref().is_some_and(|before| before >= &term) {
            return Err(invalid(
                key,
                "segment terms are empty, duplicated, or unordered",
            ));
        }
        visit(&term, values)?;
        previous = Some(term);
    }
    finish(key, &mut reader)
}
