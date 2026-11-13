// SPDX-License-Identifier: Apache-2.0
//! Public native text boundaries retain exact internal source identities.

use super::*;
use crate::engine::index_integration::row_id;

/// Resolve public allowed labels without using labels as native storage identities.
pub(crate) async fn native_text_allowed_ids<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    allowed: Option<&std::collections::HashSet<String>>,
) -> Result<Option<std::collections::HashSet<String>>, LiteError> {
    let Some(allowed) = allowed else {
        return Ok(None);
    };
    let mut identities = std::collections::HashSet::new();
    if let Some(schema) = engine.strict.schema(collection) {
        let mut cursor = None;
        loop {
            let page = engine
                .strict
                .text_rows_page(collection, cursor.as_deref(), 1024, 1024 * 1024)
                .await?;
            if page.entries.is_empty() {
                break;
            }
            for (key, values) in page.entries {
                if allowed.contains(&row_id(&schema.columns, &values)) {
                    identities.insert(engine.strict.storage_id_for_row(collection, &values)?);
                }
                cursor = Some(key);
            }
        }
        return Ok(Some(identities));
    }
    if let Some(schema) = engine.columnar.schema(collection)? {
        for values in engine.columnar.list_rows(collection).await? {
            if allowed.contains(&row_id(&schema.columns, &values)) {
                identities.insert(engine.columnar.storage_id_for_row(collection, &values)?);
            }
        }
        return Ok(Some(identities));
    }
    Ok(None)
}

/// Hydrate native hits through exact storage identities, then derive public display labels.
pub(crate) async fn hydrate_native_text_hits<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    hits: &mut [nodedb_types::result::SearchResult],
) -> Result<(), LiteError> {
    if let Some(schema) = engine.strict.schema(collection) {
        for hit in hits {
            let values = engine
                .strict
                .row_by_doc_id(collection, &hit.id)
                .await?
                .ok_or_else(|| LiteError::Storage {
                    detail: format!(
                        "text hit '{}' in strict collection '{collection}' has no source row",
                        hit.id
                    ),
                })?;
            hit.id = row_id(&schema.columns, &values);
            hit.metadata = schema
                .columns
                .iter()
                .zip(values)
                .map(|(column, value)| (column.name.clone(), value))
                .collect();
        }
        return Ok(());
    }
    let Some(schema) = engine.columnar.schema(collection)? else {
        return Ok(());
    };
    let descriptor =
        crate::nodedb::collection::identity::load_descriptor(engine.storage.as_ref(), collection)
            .await?;
    let private = descriptor.as_ref().and_then(|descriptor| {
        crate::nodedb::collection::identity::private_storage_index(descriptor, &schema)
    });
    for hit in hits {
        let values = engine
            .columnar
            .get_by_storage_id(collection, &hit.id)
            .await?
            .ok_or_else(|| LiteError::Storage {
                detail: format!(
                    "text hit '{}' in columnar collection '{collection}' has no source row",
                    hit.id
                ),
            })?;
        hit.id = row_id(&schema.columns, &values);
        hit.metadata = schema
            .columns
            .iter()
            .zip(values)
            .enumerate()
            .filter(|(index, _)| Some(*index) != private)
            .map(|(_, (column, value))| (column.name.clone(), value))
            .collect();
    }
    Ok(())
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "text_index_hydration_tests.rs"]
mod tests;
