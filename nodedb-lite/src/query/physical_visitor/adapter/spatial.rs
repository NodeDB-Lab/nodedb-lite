// SPDX-License-Identifier: Apache-2.0
//! SpatialOp dispatch for the Lite physical visitor.

use nodedb_physical::physical_plan::SpatialOp;
use nodedb_types::RlsWriteCheck;
use nodedb_types::result::QueryResult;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::fts::ordinal_admission::OrdinalAdmission;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::spatial_ops;
use crate::storage::engine::StorageEngine;

use super::LitePhysicalFut;
use super::policy::deny_policy;

pub(super) fn dispatch<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a TextMutationPermit>,
    op: &SpatialOp,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    match op {
        SpatialOp::Insert {
            collection,
            field,
            surrogate,
            geometry,
            provenance: _,
        } => {
            let col = collection.clone();
            let fld = field.clone();
            let sur = *surrogate;
            let geom = geometry.clone();
            Ok(Box::pin(async move {
                admitted(engine, permit, |admission| {
                    spatial_ops::writes::spatial_insert(
                        engine,
                        admission,
                        col.as_str(),
                        &fld,
                        sur,
                        &geom,
                    )
                })
                .await
            }))
        }

        SpatialOp::Delete {
            collection,
            field,
            surrogate,
            provenance: _,
        } => {
            let col = collection.clone();
            let fld = field.clone();
            let sur = *surrogate;
            Ok(Box::pin(async move {
                admitted(engine, permit, |admission| {
                    spatial_ops::writes::spatial_delete(engine, admission, col.as_str(), &fld, sur)
                })
                .await
            }))
        }

        SpatialOp::Scan {
            collection,
            field,
            predicate,
            query_geometry,
            distance_meters,
            attribute_filters,
            limit,
            projection,
            rls_filters,
            prefilter,
            system_time,
        } => {
            // Scan carries no rls_write_check slot: it never writes.
            deny_policy(
                "SpatialOp::Scan",
                None,
                &[rls_filters.as_slice()],
                &RlsWriteCheck::NoPolicyApplies,
            )?;
            let params = spatial_ops::reads::ScanParams {
                collection: collection.as_str().to_string(),
                field: field.clone(),
                predicate: *predicate,
                query_geometry: query_geometry.clone(),
                distance_meters: *distance_meters,
                attribute_filters: attribute_filters.clone(),
                limit: *limit,
                projection: projection.clone(),
                rls_filters: rls_filters.clone(),
                prefilter: prefilter.clone(),
                system_time: *system_time,
            };
            Ok(Box::pin(async move {
                spatial_ops::reads::spatial_scan(engine, params).await
            }))
        }
    }
}

/// Run the spatial write `write` under `permit`. With no permit the write
/// waits for write admission and holds it for the write.
async fn admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    write: impl FnOnce(OrdinalAdmission<'_>) -> Result<QueryResult, LiteError>,
) -> Result<QueryResult, LiteError> {
    match permit {
        Some(permit) => write(permit.ordinal_admission()),
        None => {
            let permit = engine.fts_state.admit_exclusive().await?;
            write(permit.ordinal_admission())
        }
    }
}
