// SPDX-License-Identifier: Apache-2.0

//! Shared `ReadTxn` reader for length-prefixed pagedb segments.

use pagedb::vfs::Vfs;
use pagedb::{PagedbError, ReadTxn};

use crate::error::LiteError;

/// Open a pagedb segment and strip its 8-byte little-endian length prefix.
pub(crate) async fn open_length_prefixed_segment<V: Vfs + Clone>(
    txn: &ReadTxn<'_, V>,
    segment_name: &str,
    kind: &str,
    label: &str,
) -> Result<Option<Box<[u8]>>, LiteError> {
    let reader = match txn.open_segment(segment_name).await {
        Ok(r) => r,
        Err(PagedbError::NotFound) => return Ok(None),
        Err(e) => return Err(LiteError::from(e)),
    };

    let meta_page_count = reader.meta().page_count;
    let index_pages = u64::from(reader.index_page_count());
    let data_page_count = meta_page_count
        .checked_sub(2 + index_pages)
        .ok_or_else(|| LiteError::Storage {
            detail: format!(
                "{kind} segment '{label}' page_count={meta_page_count} too small \
                 (index_pages={index_pages})"
            ),
        })?;

    if data_page_count == 0 {
        return Ok(Some(Box::default()));
    }

    let count_u32 = u32::try_from(data_page_count).map_err(|_| LiteError::Storage {
        detail: format!("{kind} segment '{label}' has too many data pages: {data_page_count}"),
    })?;

    let pages = reader
        .read_range(1, count_u32)
        .await
        .map_err(|e| LiteError::Storage {
            detail: format!("pagedb {kind} segment read_range failed for '{label}': {e}"),
        })?;

    let total: usize = pages.iter().map(|p| p.len()).sum();
    let mut flat = Vec::with_capacity(total);
    for page in pages {
        flat.extend_from_slice(&page);
    }

    if flat.len() < 8 {
        return Err(LiteError::Storage {
            detail: format!(
                "{kind} segment '{label}' too small to contain length prefix: {} bytes",
                flat.len()
            ),
        });
    }
    let prefix: [u8; 8] = flat[..8].try_into().map_err(|_| LiteError::Storage {
        detail: format!("{kind} segment '{label}' has an invalid length prefix"),
    })?;
    let byte_len = usize::try_from(u64::from_le_bytes(prefix)).map_err(|_| LiteError::Storage {
        detail: format!("{kind} segment '{label}' byte length exceeds addressable memory"),
    })?;
    let end = 8_usize
        .checked_add(byte_len)
        .ok_or_else(|| LiteError::Storage {
            detail: format!("{kind} segment '{label}' length prefix overflows: {byte_len}"),
        })?;
    if end > flat.len() {
        return Err(LiteError::Storage {
            detail: format!(
                "{kind} segment '{label}' declared byte_len={byte_len} exceeds \
                 available data ({} bytes after prefix)",
                flat.len() - 8
            ),
        });
    }

    flat.copy_within(8..end, 0);
    flat.truncate(byte_len);
    Ok(Some(flat.into_boxed_slice()))
}
