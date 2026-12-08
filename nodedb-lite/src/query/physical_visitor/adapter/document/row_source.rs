// SPDX-License-Identifier: Apache-2.0
//! Source relation evaluation under the target statement's mutation admission.

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::document_ops::sets::read_documents;
use crate::query::engine::LiteQueryEngine;
use crate::query::physical_visitor::adapter::LiteDataPlaneVisitor;
use crate::query::scan_filter_convert::decode_scan_filters;
use crate::query::statement_rows::RowShape;
use crate::storage::engine::StorageEngine;
use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan, RowSource};
use nodedb_query::expr::ComputedColumn;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::Value;
use std::collections::HashMap;

pub(super) async fn read_source<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    source: &RowSource,
    supplied: Option<&[Vec<u8>]>,
) -> Result<Vec<HashMap<String, Value>>, LiteError> {
    if let Some(rows) = supplied {
        return rows
            .iter()
            .map(|row| crate::nodedb::convert::decode_document_fields(row))
            .collect();
    }
    let (rows, column_map) = match source {
        RowSource::DocumentPages(page) => {
            let rows = read_documents(engine, page.collection.as_str(), page.system_time).await?;
            let rls = decode_scan_filters(&page.rls_filters)?;
            let filters = decode_scan_filters(&page.filters)?;
            let crs = engine.crs_context();
            let mut selected = Vec::new();
            let mut skipped = 0;
            for (_, fields) in rows {
                if !ScanFilter::rls_then_where_value(
                    &rls,
                    &filters,
                    &Value::Object(fields.clone()),
                    &crs,
                )? {
                    continue;
                }
                if skipped < page.offset {
                    skipped += 1;
                    continue;
                }
                if page.limit.is_some_and(|limit| selected.len() >= limit) {
                    break;
                }
                selected.push(fields);
            }
            (selected, &page.column_map)
        }
        RowSource::Query(query) => {
            let mut visitor = LiteDataPlaneVisitor {
                engine,
                permit: Some(permit),
            };
            let result = nodedb_physical::dispatch(&mut visitor, &query.plan)?.await?;
            let shape = match query.plan.as_ref() {
                PhysicalPlan::Document(
                    DocumentOp::PointGet { collection, .. }
                    | DocumentOp::Scan { collection, .. }
                    | DocumentOp::RangeScan { collection, .. }
                    | DocumentOp::IndexedFetch { collection, .. }
                    | DocumentOp::IndexLookup { collection, .. },
                ) if !crate::query::document_ops::is_strict(engine, collection.as_str()) => {
                    RowShape::NativeDocumentEnvelope
                }
                _ => RowShape::Relational,
            };
            let rows = result
                .rows
                .iter()
                .map(|row| match shape.row_value(&result.columns, row)? {
                    Value::Object(fields) => Ok(fields),
                    _ => Err(LiteError::Serialization {
                        detail: "source relation row must be an object".into(),
                    }),
                })
                .collect::<Result<Vec<_>, LiteError>>()?;
            (rows, &query.column_map)
        }
    };
    if column_map.is_empty() {
        return Ok(rows);
    }
    let columns: Vec<ComputedColumn> =
        zerompk::from_msgpack(column_map).map_err(|error| LiteError::Serialization {
            detail: format!("decode source column map: {error}"),
        })?;
    let crs = engine.crs_context();
    rows.into_iter()
        .map(|fields| {
            let row = Value::Object(fields);
            columns
                .iter()
                .map(|column| Ok((column.alias.clone(), column.expr.eval(&row, &crs)?)))
                .collect::<Result<HashMap<_, _>, LiteError>>()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_physical::physical_plan::DocumentPageSource;
    use nodedb_query::expr::SqlExpr;
    use nodedb_query::scan_filter::FilterOp;
    use nodedb_types::{DatabaseId, QualifiedCollection, SystemTimeScope};

    #[tokio::test]
    async fn page_filter_offset_limit_and_map_preserve_source_semantics() {
        let engine = crate::query::engine::test_engine().await;
        for (id, number) in [("a", 1), ("b", 2), ("c", 3), ("d", 4)] {
            let body = zerompk::to_msgpack_vec(&Value::Object(HashMap::from([(
                "n".into(),
                Value::Integer(number),
            )])))
            .expect("body");
            crate::query::document_ops::writes::point_put(&engine, "source", id, &body)
                .await
                .expect("seed");
        }
        let filters = zerompk::to_msgpack_vec(&vec![ScanFilter {
            field: "n".into(),
            op: FilterOp::Gt,
            value: Value::Integer(1),
            clauses: Vec::new(),
            expr: None,
        }])
        .expect("filters");
        let column_map = zerompk::to_msgpack_vec(&vec![ComputedColumn {
            alias: "copied".into(),
            expr: SqlExpr::Column("n".into()),
        }])
        .expect("column map");
        let source = RowSource::DocumentPages(DocumentPageSource {
            collection: QualifiedCollection::from_stored(DatabaseId::DEFAULT, "source".into())
                .expect("collection"),
            filters,
            rls_filters: Vec::new(),
            system_time: SystemTimeScope::Current,
            offset: 1,
            limit: Some(1),
            column_map,
        });
        let guard = engine.fts_state.admit_mutation().await.expect("admit");
        let result = read_source(&engine, guard.permit(), &source, None).await;
        let rows = guard.finish(result).expect("source relation");
        assert_eq!(
            rows,
            vec![HashMap::from([("copied".into(), Value::Integer(3))])]
        );
    }

    #[tokio::test]
    async fn coordinator_rows_use_native_map_encoding_without_reapplying_source_map() {
        let engine = crate::query::engine::test_engine().await;
        let source = RowSource::whole_collection(
            QualifiedCollection::from_stored(DatabaseId::DEFAULT, "absent".into())
                .expect("collection"),
        );
        let fields = HashMap::from([
            ("id".into(), Value::String("source".into())),
            ("n".into(), Value::Integer(7)),
        ]);
        let bytes = nodedb_types::json_msgpack::value_to_msgpack(&Value::Object(fields.clone()))
            .expect("native map");
        let guard = engine.fts_state.admit_mutation().await.expect("admit");
        let result = read_source(&engine, guard.permit(), &source, Some(&[bytes])).await;
        assert_eq!(guard.finish(result).expect("supplied source"), vec![fields]);
    }
}
