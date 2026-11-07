// SPDX-License-Identifier: Apache-2.0

//! Every stored version of a collection's documents, in bounded pages.

use std::collections::HashMap;

use nodedb_types::{Namespace, Value};

use super::super::key::{coll_prefix, parse_sys_from};
use super::super::value::decode_value;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

/// One stored version of one document.
pub(crate) struct DocumentVersion {
    pub id: String,
    /// The system-time ordinal the version starts at.
    pub system_from: i64,
    /// The body of a live version. `None` for a tombstone or an erased
    /// version: the document is absent from `system_from`.
    pub fields: Option<HashMap<String, Value>>,
}

/// One page of [`document_version_page`].
pub(crate) struct DocumentVersionPage {
    pub versions: Vec<DocumentVersion>,
    /// The key the next page starts after. `None` when the page is empty.
    pub last_key: Option<Vec<u8>>,
}

/// The versions of `collection` stored after `after_key`, at most
/// `max_records` of them in at most `max_bytes`. Versions come in key order:
/// by document id, then by ascending system time.
pub(crate) async fn document_version_page<S: StorageEngine>(
    storage: &S,
    collection: &str,
    after_key: Option<&[u8]>,
    max_records: usize,
    max_bytes: usize,
) -> Result<DocumentVersionPage, LiteError> {
    let prefix = coll_prefix(collection);
    let scan = storage
        .scan_prefix_from_budgeted(
            Namespace::DocumentHistory,
            &prefix,
            after_key,
            max_records,
            max_bytes,
        )
        .await?;
    let mut page = DocumentVersionPage {
        versions: Vec::with_capacity(scan.entries.len()),
        last_key: None,
    };
    for (key, value) in scan.entries {
        let rest = key.get(prefix.len()..).unwrap_or_default();
        let nul = rest
            .iter()
            .rposition(|&b| b == 0)
            .ok_or_else(|| invalid(collection, "a version key has no NUL separator".into()))?;
        let id = std::str::from_utf8(&rest[..nul])
            .map_err(|error| invalid(collection, format!("a version id is not UTF-8: {error}")))?
            .to_owned();
        let system_from = parse_sys_from(&key)
            .ok_or_else(|| invalid(collection, format!("version of '{id}' has no system time")))?;
        let version = decode_value(&value)?;
        let fields = if version.is_live() {
            Some(object_fields(collection, &id, &version.body)?)
        } else {
            None
        };
        page.versions.push(DocumentVersion {
            id,
            system_from,
            fields,
        });
        page.last_key = Some(key);
    }
    Ok(page)
}

/// The fields of the stored MessagePack `body` of document `id`. An empty
/// body has no fields.
pub(super) fn object_fields(
    collection: &str,
    id: &str,
    body: &[u8],
) -> Result<HashMap<String, Value>, LiteError> {
    if body.is_empty() {
        return Ok(HashMap::new());
    }
    match nodedb_types::json_msgpack::value_from_msgpack(body)
        .map_err(|error| invalid(collection, format!("document '{id}': {error}")))?
    {
        Value::Object(fields) => Ok(fields),
        other => Err(invalid(
            collection,
            format!("document '{id}' is {}, expected object", other.type_name()),
        )),
    }
}

fn invalid(collection: &str, detail: String) -> LiteError {
    LiteError::Serialization {
        detail: format!("document history of '{collection}': {detail}"),
    }
}

#[cfg(test)]
mod tests {
    use super::super::write::{versioned_put, versioned_tombstone};
    use super::*;
    use crate::storage::pagedb_storage::PagedbStorageMem;

    fn body(text: &str) -> Vec<u8> {
        nodedb_types::json_msgpack::value_to_msgpack(&Value::Object(HashMap::from([(
            "title".into(),
            Value::String(text.into()),
        )])))
        .expect("body")
    }

    #[tokio::test]
    async fn pages_list_every_version_by_id_then_system_time() {
        let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
        versioned_put(&storage, "docs", "b", &body("one"), 30, None, None)
            .await
            .expect("put");
        versioned_put(&storage, "docs", "a", &body("two"), 10, None, None)
            .await
            .expect("put");
        versioned_tombstone(&storage, "docs", "a", 20, None)
            .await
            .expect("tombstone");

        let mut seen = Vec::new();
        let mut cursor: Option<Vec<u8>> = None;
        loop {
            let page = document_version_page(&storage, "docs", cursor.as_deref(), 1, 4096)
                .await
                .expect("page");
            let Some(last) = page.last_key else {
                break;
            };
            for v in page.versions {
                seen.push((v.id, v.system_from, v.fields.is_some()));
            }
            cursor = Some(last);
        }
        assert_eq!(
            seen,
            vec![
                ("a".to_owned(), 10, true),
                ("a".to_owned(), 20, false),
                ("b".to_owned(), 30, true),
            ]
        );
    }
}
