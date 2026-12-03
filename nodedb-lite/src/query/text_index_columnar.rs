// SPDX-License-Identifier: Apache-2.0
//! Native columnar effects prepare text, geohash, and sparse publication.

use std::sync::Arc;

use super::*;

/// Engine handles needed to stage native columnar derived publications.
pub(crate) struct ColumnarDerivedContext<'a, 'c, S: StorageEngine> {
    pub(crate) storage: &'a Arc<S>,
    pub(crate) fts: &'a Arc<crate::engine::fts::FtsState>,
    pub(crate) indexes: &'a Arc<crate::index::IndexCatalog>,
    pub(crate) sparse: &'a Arc<crate::engine::sparse_vector::SparseVectorState>,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fts_outbound: Option<&'a FtsOutbound<S>>,
    pub(crate) crs: &'a mut nodedb_crs::CrsContext<'c>,
}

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
    let mut crs = engine.crs_context();
    prepare_columnar_derived_with(
        ColumnarDerivedContext {
            storage: &engine.storage,
            fts: &engine.fts_state,
            indexes: &engine.indexes,
            sparse: &engine.sparse_state,
            #[cfg(not(target_arch = "wasm32"))]
            fts_outbound: outbound(engine),
            crs: &mut crs,
        },
        collection,
        schema,
        profile,
        effects,
    )
    .await
}

/// [`prepare_columnar_derived_publication`] using owned engine handles directly.
pub(crate) async fn prepare_columnar_derived_with<S: StorageEngine>(
    ctx: ColumnarDerivedContext<'_, '_, S>,
    collection: &str,
    schema: &nodedb_types::columnar::ColumnarSchema,
    profile: &nodedb_types::columnar::ColumnarProfile,
    effects: &[crate::engine::columnar::store::ColumnarRowEffect],
) -> Result<PreparedDerivedPublication<S>, LiteError> {
    use crate::nodedb::LockExt;

    let descriptor =
        crate::nodedb::collection::identity::load_descriptor(ctx.storage.as_ref(), collection)
            .await?;
    let private = descriptor.as_ref().and_then(|descriptor| {
        crate::nodedb::collection::identity::private_storage_index(descriptor, schema)
    });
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
            Some(values) => crate::engine::index_integration::geohash_text(
                schema,
                Some(profile),
                values,
                ctx.crs,
            )?,
            None => None,
        };
        materialized.push((id, body, effect.ordinal, geohash));
    }
    let sparse_rows: Vec<_> = materialized
        .iter()
        .map(|(id, body, ordinal, _)| (id.as_str(), body.as_ref(), *ordinal))
        .collect();
    let mut sparse = ctx
        .sparse
        .manager
        .lock_or_recover()
        .prepare_document_versions(collection, &sparse_rows)?;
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
            ctx.fts
                .manager
                .lock_or_recover()
                .prepare_collection_versions_degradable(collection, &rows, true)?,
        )
    };
    #[cfg(not(target_arch = "wasm32"))]
    let outbound = if let (Some(queue), Some((_, entries))) = (ctx.fts_outbound, &text) {
        Some(queue.prepare_document_entries(collection, entries).await?)
    } else {
        None
    };
    writes.push(crate::engine::fts::checkpoint::checkpoint_incomplete_op()?);
    Ok(PreparedDerivedPublication {
        fts: Arc::clone(ctx.fts),
        indexes: Arc::clone(ctx.indexes),
        text: text.map(|(candidate, _)| candidate),
        text_error: None,
        document: None,
        sparse_state: Arc::clone(ctx.sparse),
        sparse,
        #[cfg(not(target_arch = "wasm32"))]
        outbound,
        #[cfg(target_arch = "wasm32")]
        storage_type: std::marker::PhantomData,
        writes,
    })
}
