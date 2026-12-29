// SPDX-License-Identifier: Apache-2.0
//! SQL-visitor lowering for `DocumentIndexLookup`: an equality probe of a
//! secondary index, with residual filters applied after the fetch.

use nodedb_sql::DocumentIndexLookupVisitArgs;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::filter_convert::sql_value_to_value;
use crate::query::txn::block::TxnBlock;
use crate::query::txn::typed_view::staged_scan;
use crate::query::txn::view::staged;
use crate::storage::engine::StorageEngine;

use super::adapter::LiteFut;
use super::scan_post::{ScanPostArgs, apply_scan_post_processing_shaped};

pub(super) fn lower_document_index_lookup<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    txn: Option<&'a TxnBlock>,
    args: DocumentIndexLookupVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let DocumentIndexLookupVisitArgs {
        collection,
        engine: producer_engine,
        field,
        value,
        filters,
        projection,
        sort_keys,
        limit,
        offset,
        distinct,
        window_functions,
        case_insensitive,
        temporal,
        ..
    } = args;
    let collection = collection.to_string();
    let field = field.to_string();
    let temporal = *temporal;
    // The planner already lowercased the value for a case-insensitive index.
    let probe = sql_value_to_value(value)?;
    let filters = filters.to_vec();
    let sort_keys = sort_keys.to_vec();
    let window_functions = window_functions.to_vec();
    let projection = projection.to_vec();

    // The fetch returns every indexed match in full: residual filters,
    // ORDER BY, projection, OFFSET and LIMIT all run in post-processing.
    Ok(Box::pin(async move {
        #[cfg(feature = "vector")]
        let vector_primary =
            crate::query::document_ops::reads_vector_primary::declared(engine, &collection).await?;
        #[cfg(not(feature = "vector"))]
        let vector_primary = false;
        let shape = if vector_primary {
            crate::query::statement_rows::RowShape::Relational
        } else {
            crate::query::statement_rows::RowShape::from_engine(producer_engine)
        };
        // The index holds published entries only. A current lookup inside a
        // block that wrote the collection scans with the block's writes merged.
        let own_writes = if producer_engine == nodedb_sql::types::EngineType::DocumentSchemaless
            && !temporal.is_temporal()
            && !vector_primary
        {
            staged(txn, &collection)?
        } else {
            None
        };
        // A strict lookup inside a block that wrote the collection probes the
        // block's candidate rows.
        let typed_own_writes = if temporal.is_temporal() || vector_primary {
            None
        } else {
            staged_scan(engine, txn, &collection, producer_engine).await?
        };
        let scans = temporal.is_temporal()
            || vector_primary
            || own_writes.is_some()
            || typed_own_writes.is_some();
        let raw = if scans {
            let mut historical = match typed_own_writes {
                Some(rows) => rows,
                None => {
                    engine
                        .execute_scan_at(&collection, &producer_engine, &temporal)
                        .await?
                }
            };
            if let Some(rows) = &own_writes {
                let identity_col =
                    crate::query::document_rows::identity_column(&*engine.storage, &collection)
                        .await?;
                historical = rows.overlay_result(historical, &identity_col)?;
            }
            let (path, _) = crate::index::canonical_field(&field);
            let mut rows = Vec::with_capacity(historical.rows.len());
            for row in historical.rows {
                let public = shape.row_value(&historical.columns, &row)?;
                if crate::index::document::matches_field_probe(
                    &path,
                    case_insensitive,
                    &public,
                    &probe,
                ) {
                    rows.push(row);
                }
            }
            historical.rows = rows;
            historical
        } else {
            crate::query::document_ops::index_reads::indexed_fetch(
                engine,
                &collection,
                &field,
                &probe,
                usize::MAX,
                0,
            )
            .await?
        };
        // The planner retains every `also` equality in residual filters.
        // Only the driving equality is removed and replayed above.
        let crs = engine.crs_context();
        apply_scan_post_processing_shaped(
            raw,
            ScanPostArgs {
                filters: &filters,
                sort_keys: &sort_keys,
                window_specs: &window_functions,
                projection: &projection,
                sequences: engine.sequences(),
                limit,
                offset,
                distinct,
                crs: &crs,
            },
            shape,
        )
    }))
}
