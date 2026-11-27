// SPDX-License-Identifier: Apache-2.0
//! SpatialOp dispatch for the Lite physical visitor.

use nodedb_physical::physical_plan::SpatialOp;
use nodedb_types::geometry::SridGeometry;
use nodedb_types::result::QueryResult;
use nodedb_types::{RlsWriteCheck, Surrogate};

use crate::engine::fts::coordinator::TextMutationPermit;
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
            let write = SpatialWrite::Insert {
                collection: collection.as_str().to_owned(),
                field: field.clone(),
                surrogate: *surrogate,
                geometry: geometry.clone(),
            };
            Ok(Box::pin(admitted(engine, permit, write)))
        }

        SpatialOp::Delete {
            collection,
            field,
            surrogate,
            provenance: _,
        } => {
            let write = SpatialWrite::Delete {
                collection: collection.as_str().to_owned(),
                field: field.clone(),
                surrogate: *surrogate,
            };
            Ok(Box::pin(admitted(engine, permit, write)))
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

/// One spatial write of a plan.
enum SpatialWrite {
    Insert {
        collection: String,
        field: String,
        surrogate: Surrogate,
        geometry: SridGeometry,
    },
    Delete {
        collection: String,
        field: String,
        surrogate: Option<Surrogate>,
    },
}

/// Run `write` under `permit`. With no permit the write waits for write
/// admission and holds it until its commit resolves.
async fn admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    write: SpatialWrite,
) -> Result<QueryResult, LiteError> {
    match permit {
        Some(permit) => run(engine, permit, &write).await,
        None => {
            let guard = engine.fts_state.admit_mutation().await?;
            let result = run(engine, guard.permit(), &write).await;
            guard.finish(result)
        }
    }
}

async fn run<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    write: &SpatialWrite,
) -> Result<QueryResult, LiteError> {
    match write {
        SpatialWrite::Insert {
            collection,
            field,
            surrogate,
            geometry,
        } => {
            spatial_ops::writes::spatial_insert(
                engine, permit, collection, field, *surrogate, geometry,
            )
            .await
        }
        SpatialWrite::Delete {
            collection,
            field,
            surrogate,
        } => {
            spatial_ops::writes::spatial_delete(engine, permit, collection, field, *surrogate).await
        }
    }
}
