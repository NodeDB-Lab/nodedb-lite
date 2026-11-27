// SPDX-License-Identifier: Apache-2.0
//! Native columnar effects prepare text, geohash, and sparse publication.

use super::*;

/// Prepare actual columnar effects, preserving each native history ordinal.
///
/// Columnar text keeps no history: each ended text lives until the purge.
pub(crate) async fn prepare_columnar_derived_publication<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    schema: &nodedb_types::columnar::ColumnarSchema,
    profile: &nodedb_types::columnar::ColumnarProfile,
    effects: &[crate::engine::columnar::store::ColumnarRowEffect],
) -> Result<PreparedDerivedPublication<S>, LiteError> {
    use crate::nodedb::LockExt;

    let descriptor =
        crate::nodedb::collection::identity::load_descriptor(engine.storage.as_ref(), collection)
            .await?;
    let private = descriptor.as_ref().and_then(|descriptor| {
        crate::nodedb::collection::identity::private_storage_index(descriptor, schema)
    });
    let crs = engine.crs_context();
    let mut materialized = Vec::with_capacity(effects.len());
    for effect in effects {
        let id = crate::engine::columnar::store::storage_id_for_encoded_key(&effect.encoded_key);
        let body = effect.values.as_ref().map(|values| {
            Value::Object(
                schema
                    .columns
                    .iter()
                    .zip(values)
                    .enumerate()
                    .filter(|(index, _)| Some(*index) != private)
                    .map(|(_, (column, value))| (column.name.clone(), value.clone()))
                    .collect(),
            )
        });
        let geohash = match &effect.values {
            Some(values) => {
                crate::engine::index_integration::geohash_text(schema, Some(profile), values, &crs)?
            }
            None => None,
        };
        materialized.push((id, body, effect.ordinal, geohash));
    }
    let sparse_rows: Vec<_> = materialized
        .iter()
        .map(|(id, body, _, _)| (id.as_str(), body.clone()))
        .collect();
    let mut sparse = engine
        .sparse_state
        .manager
        .lock_or_recover()
        .prepare_document_changes(collection, &sparse_rows)?;
    let mut writes = sparse.take_writes();
    let rows: Vec<_> = materialized
        .iter()
        .map(
            |(id, body, ordinal, geohash)| crate::engine::fts::manager::PreparedTextRow {
                id,
                body: body.as_ref(),
                stamp: TextStamp::transient(*ordinal),
                geohash: profile.is_spatial().then_some(geohash.as_deref()),
            },
        )
        .collect();
    let text = if crate::nodedb::collection::is_reserved_collection(collection) {
        None
    } else {
        Some(
            engine
                .fts_state
                .manager
                .lock_or_recover()
                .prepare_collection_versions(collection, &rows, true)?,
        )
    };
    #[cfg(not(target_arch = "wasm32"))]
    let outbound = if let (Some(queue), Some((_, entries))) = (outbound(engine), &text) {
        Some(queue.prepare_document_entries(collection, entries).await?)
    } else {
        None
    };
    writes.push(crate::engine::fts::checkpoint::checkpoint_incomplete_op()?);
    Ok(PreparedDerivedPublication {
        fts: std::sync::Arc::clone(&engine.fts_state),
        indexes: std::sync::Arc::clone(&engine.indexes),
        text: text.map(|(candidate, _)| candidate),
        document: None,
        sparse_state: std::sync::Arc::clone(&engine.sparse_state),
        sparse,
        #[cfg(not(target_arch = "wasm32"))]
        outbound,
        #[cfg(target_arch = "wasm32")]
        storage_type: std::marker::PhantomData,
        writes,
    })
}
