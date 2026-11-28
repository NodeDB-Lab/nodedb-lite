// SPDX-License-Identifier: Apache-2.0
//! `TRUNCATE` of a columnar-family collection.
//!
//! Lite keeps plain, timeseries, and spatial collections in the columnar
//! engine under a profile, so one clear serves all three: the columnar
//! rows and segments, every R-tree and sparse entry the collection owns,
//! and every sample the timeseries metric engine holds under the same name.

use nodedb_types::result::QueryResult;

use crate::engine::columnar::{TruncateEnd, TruncateMode};
use crate::engine::fts::manager::TextStamp;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::truncate::truncated;
use crate::storage::engine::StorageEngine;

/// Clear a columnar, timeseries, or spatial collection while keeping it
/// registered with its schema. A bitemporal collection keeps its history.
/// Errors when the columnar engine has no such collection.
pub async fn truncate<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<QueryResult, LiteError> {
    truncate_coordinated(engine, None, collection, TruncateMode::Now).await
}

pub(crate) async fn truncate_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&crate::engine::fts::coordinator::TextMutationPermit>,
    collection: &str,
    mode: TruncateMode,
) -> Result<QueryResult, LiteError> {
    if let Some(permit) = permit {
        return truncate_admitted(engine, permit, collection, mode).await;
    }
    let guard = engine.fts_state.admit_mutation().await?;
    let result = truncate_admitted(engine, guard.permit(), collection, mode).await;
    guard.finish(result)
}

pub(crate) async fn truncate_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &crate::engine::fts::coordinator::TextMutationPermit,
    collection: &str,
    mode: TruncateMode,
) -> Result<QueryResult, LiteError> {
    crate::engine::fts::checkpoint::persist_checkpoint_incomplete(&*engine.storage).await?;
    if engine.columnar.schema(collection)?.is_none() {
        return Err(LiteError::collection_not_found("columnar", collection));
    }
    let end = mode.resolve(permit.ordinal_admission());
    let spatial =
        crate::query::spatial_ops::writes::prepare_clear(engine, permit, collection).await?;
    crate::query::timeseries_ops::truncate::truncate_source(
        engine, permit, collection, end, spatial,
    )
    .await?;
    clear_overlays(engine, collection, end)?;
    Ok(truncated())
}

/// Clear the text indexes of `collection` after source publication. The
/// R-tree entries clear in the truncate's own batch.
///
/// A truncate that closes its rows at an ordinal ends every text there. The
/// ended text keeps no history and lives until the purge. A truncate that
/// erases history drops every posting with no history.
pub(crate) fn clear_overlays<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    end: TruncateEnd,
) -> Result<(), LiteError> {
    {
        let mut manager = engine
            .fts_state
            .manager
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?;
        match end {
            TruncateEnd::CloseAt(ordinal) => {
                manager.end_collection_text(collection, TextStamp::transient(ordinal))?;
            }
            TruncateEnd::Erase => {
                manager.remove_collection_postings(collection)?;
                manager.ensure_declaration_indices()?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use nodedb_types::BoundingBox;
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};
    use nodedb_types::geometry::{Geometry, SridGeometry};
    use nodedb_types::timeseries::{MetricSample, TimeRange};
    use nodedb_types::value::Value;

    use super::*;
    use crate::query::engine::test_engine;

    async fn seed(engine: &LiteQueryEngine<crate::PagedbStorageMem>, profile: ColumnarProfile) {
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("v", ColumnType::Int64),
        ])
        .expect("schema");
        engine
            .columnar
            .create_collection("fam", schema, profile, false)
            .await
            .expect("create");
        for i in 1..=3 {
            engine
                .columnar
                .insert("fam", &[Value::Integer(i), Value::Integer(i * 10)], i)
                .await
                .expect("insert");
        }
    }

    #[tokio::test]
    async fn truncate_clears_rows_rtree_and_samples() {
        let engine = test_engine().await;
        seed(&engine, ColumnarProfile::Plain).await;
        engine
            .spatial
            .lock()
            .expect("spatial")
            .index_document(
                "fam",
                "loc",
                "1",
                &SridGeometry::wgs84(Geometry::point(1.0, 1.0)),
                &engine.crs_context(),
                1,
            )
            .expect("index");
        engine.timeseries.lock().expect("ts").ingest_metric(
            "fam",
            "cpu",
            Vec::new(),
            MetricSample {
                timestamp_ms: 1,
                value: 1.0,
            },
        );

        let r = truncate(&engine, "fam").await.expect("truncate");
        assert_eq!(r.rows_affected, 0);
        assert_eq!(r.command.as_deref(), Some("TRUNCATE"));
        assert_eq!(engine.columnar.row_count("fam").expect("row count"), 0);
        assert!(engine.columnar.schema("fam").expect("schema").is_some());
        let bbox = BoundingBox::new(0.0, 0.0, 2.0, 2.0);
        assert!(
            engine
                .spatial
                .lock()
                .expect("spatial")
                .search("fam", "loc", &bbox)
                .is_empty()
        );
        assert!(
            engine
                .timeseries
                .lock()
                .expect("ts")
                .scan("fam", &TimeRange::new(0, i64::MAX))
                .expect("native rows")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn truncate_unknown_collection_is_an_error() {
        let engine = test_engine().await;
        assert!(truncate(&engine, "nope").await.is_err());
    }
}
