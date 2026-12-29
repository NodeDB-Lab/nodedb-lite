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
    #[cfg(feature = "columnar")]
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

/// One native row a hit names: its public id and its public fields.
pub(crate) struct NativeRow {
    /// The row's primary-key cells, as every read of the row shows them.
    pub(crate) id: String,
    /// The row's public fields, by column name.
    pub(crate) fields: std::collections::HashMap<String, Value>,
}

/// The native row each of `ids` names, in order.
///
/// An index of a strict or columnar collection keys each row by its exact
/// storage identity. `None` stands in place of an id that is no storage
/// identity or names no stored row. `Ok(None)` answers a collection neither
/// the strict nor the columnar engine holds: its ids are public already.
pub(crate) async fn native_rows<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    ids: &[String],
) -> Result<Option<Vec<Option<NativeRow>>>, LiteError> {
    let is_identity = |id: &str| crate::index::key::key_of_doc_id(id).is_some();
    if let Some(schema) = engine.strict.schema(collection) {
        let mut rows = Vec::with_capacity(ids.len());
        for id in ids {
            let values = if is_identity(id) {
                engine.strict.row_by_doc_id(collection, id).await?
            } else {
                None
            };
            rows.push(values.map(|values| {
                NativeRow {
                    id: row_id(&schema.columns, &values),
                    fields: schema
                        .columns
                        .iter()
                        .zip(values)
                        .map(|(column, value)| (column.name.clone(), value))
                        .collect(),
                }
            }));
        }
        return Ok(Some(rows));
    }
    #[cfg(not(feature = "columnar"))]
    return Ok(None);
    #[cfg(feature = "columnar")]
    {
        let Some(schema) = engine.columnar.schema(collection)? else {
            return Ok(None);
        };
        let descriptor = crate::nodedb::collection::identity::load_descriptor(
            engine.storage.as_ref(),
            collection,
        )
        .await?;
        let private = descriptor.as_ref().and_then(|descriptor| {
            crate::nodedb::collection::identity::private_storage_index(descriptor, &schema)
        });
        let mut rows = Vec::with_capacity(ids.len());
        for id in ids {
            let values = if is_identity(id) {
                engine.columnar.get_by_storage_id(collection, id).await?
            } else {
                None
            };
            rows.push(values.map(|values| {
                NativeRow {
                    id: row_id(&schema.columns, &values),
                    fields: schema
                        .columns
                        .iter()
                        .zip(values)
                        .enumerate()
                        .filter(|(index, _)| Some(*index) != private)
                        .map(|(_, (column, value))| (column.name.clone(), value))
                        .collect(),
                }
            }));
        }
        Ok(Some(rows))
    }
}

/// The stored fields of every row the vector index `key` of `collection`
/// holds, by storage identity, for a metadata-filtered vector search.
/// `None` for a collection neither the strict nor the columnar engine holds:
/// its rows are CRDT documents.
#[cfg(feature = "vector")]
pub(crate) async fn native_index_fields<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    key: &crate::engine::vector::VectorIndexKey,
    collection: &str,
) -> Result<Option<crate::engine::vector::search::NativeFields>, LiteError> {
    use crate::nodedb::lock_ext::LockExt;

    if engine.strict.schema(collection).is_none() && {
        #[cfg(feature = "columnar")]
        {
            engine.columnar.schema(collection)?.is_none()
        }
        #[cfg(not(feature = "columnar"))]
        {
            true
        }
    } {
        return Ok(None);
    }
    let scoped = crate::storage::snapshot_scope::scoped_pin();
    if let Some(pin) = &scoped {
        pin.check_collection(collection)?;
    }
    let ids: Vec<String> = {
        let id_map = engine.vector_state.vector_id_map.lock_or_recover();
        let spans = engine.vector_state.node_spans.lock_or_recover();
        let mut seen = std::collections::HashSet::new();
        let mut docs = Vec::new();
        if let Some(index_ids) = id_map.index(key) {
            for (id, _) in index_ids.iter() {
                if seen.insert(id.to_owned()) {
                    docs.push(id.to_owned());
                }
            }
        }
        if let (Some(pin), Some(index_spans)) = (&scoped, spans.index(key)) {
            let sets = index_spans.cut_sets(pin.cut().ordinal);
            for node in sets.revive.iter() {
                if let Some(doc_id) = index_spans.ended_doc(node)
                    && seen.insert(doc_id.to_owned())
                {
                    docs.push(doc_id.to_owned());
                }
            }
        }
        docs
    };
    let Some(rows) = native_rows(engine, collection, &ids).await? else {
        return Ok(None);
    };
    Ok(Some(
        ids.into_iter()
            .zip(rows)
            .filter_map(|(id, row)| row.map(|row| (id, row.fields)))
            .collect(),
    ))
}

/// Hydrate native hits through exact storage identities, then derive public display labels.
pub(crate) async fn hydrate_native_text_hits<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    hits: &mut [nodedb_types::result::SearchResult],
) -> Result<(), LiteError> {
    let ids: Vec<String> = hits.iter().map(|hit| hit.id.clone()).collect();
    let Some(rows) = native_rows(engine, collection, &ids).await? else {
        return Ok(());
    };
    for (hit, row) in hits.iter_mut().zip(rows) {
        let row = row.ok_or_else(|| LiteError::Storage {
            detail: format!(
                "text hit '{}' in native collection '{collection}' has no source row",
                hit.id
            ),
        })?;
        hit.id = row.id;
        hit.metadata = row.fields;
    }
    Ok(())
}

/// Replace each storage identity of `ids` in `collection` with the public
/// id of the row it names, for a search's result boundary.
///
/// The stored keys stay storage identities. An id that names no row stays
/// as it is: an explicit sparse or vector write names any id. A read inside
/// a transaction block that wrote the collection names the block's rows.
pub(crate) async fn publish_native_ids<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    ids: &mut [String],
) -> Result<(), LiteError> {
    if let Some(staged) = staged_public_ids(engine, collection).await? {
        for id in ids.iter_mut() {
            if let Some(public) = staged.get(id.as_str()) {
                *id = public.clone();
            }
        }
        return Ok(());
    }
    let Some(rows) = native_rows(engine, collection, ids).await? else {
        return Ok(());
    };
    for (id, row) in ids.iter_mut().zip(rows) {
        if let Some(row) = row {
            *id = row.id;
        }
    }
    Ok(())
}

/// The public id of every row of `collection` by storage identity, with the
/// writes of the transaction block in scope merged. `None` when no block in
/// scope wrote the collection.
async fn staged_public_ids<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<Option<std::collections::HashMap<String, String>>, LiteError> {
    let Some(block) = crate::query::txn::scope::scoped_block() else {
        return Ok(None);
    };
    if let Some(schema) = engine.strict.schema(collection) {
        let Some(rows) = block
            .strict_rows(engine.storage.as_ref(), collection)
            .await?
        else {
            return Ok(None);
        };
        let mut ids = std::collections::HashMap::with_capacity(rows.len());
        for values in rows {
            ids.insert(
                engine.strict.storage_id_for_row(collection, &values)?,
                row_id(&schema.columns, &values),
            );
        }
        return Ok(Some(ids));
    }
    #[cfg(not(feature = "columnar"))]
    return Ok(None);
    #[cfg(feature = "columnar")]
    {
        let Some(schema) = engine.columnar.schema(collection)? else {
            return Ok(None);
        };
        let Some(rows) = block
            .columnar_rows(engine.storage.as_ref(), collection)
            .await?
        else {
            return Ok(None);
        };
        let mut ids = std::collections::HashMap::with_capacity(rows.len());
        for values in rows {
            ids.insert(
                engine.columnar.storage_id_for_row(collection, &values)?,
                row_id(&schema.columns, &values),
            );
        }
        Ok(Some(ids))
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "text_index_hydration_tests.rs"]
mod tests;
