// SPDX-License-Identifier: Apache-2.0

//! Prepare RETURNING from actual rows before source publication.

use std::collections::BTreeSet;

use nodedb_crs::CrsContext;
use nodedb_physical::physical_plan::document::{ReturningColumns, ReturningItem, ReturningSpec};
use nodedb_query::expr::SqlExpr;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::{Value, result::QueryResult};

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::statement_rows::RowShape;
use crate::storage::engine::StorageEngine;

use super::unit::DocumentWriteOptions;

enum Item {
    Column { source: String, output: String },
    Computed { expression: SqlExpr, output: String },
}

pub(crate) fn prepare_result<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    rows: &[Value],
    options: DocumentWriteOptions<'_>,
    affected: u64,
    crs: &CrsContext<'_>,
) -> Result<QueryResult, LiteError> {
    prepare_result_ordered(engine, rows, options, affected, crs, &[])
}

pub(crate) fn prepare_result_ordered<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    rows: &[Value],
    options: DocumentWriteOptions<'_>,
    affected: u64,
    crs: &CrsContext<'_>,
    source_columns: &[String],
) -> Result<QueryResult, LiteError> {
    if let Some(clause) = options.sql_returning {
        let star = ReturningSpec {
            columns: ReturningColumns::Star,
            precommit: None,
        };
        let mut result = project_rows_ordered(
            rows,
            Some(&star),
            options.read_filters,
            affected,
            options.command,
            crs,
            source_columns,
        )?;
        crate::query::visitor::projection::project_scan_result_shaped(
            &mut result,
            &clause.projection,
            &[],
            &engine.sequences,
            crs,
            RowShape::Relational,
        )?;
        return Ok(result);
    }
    project_rows_ordered(
        rows,
        options.returning,
        options.read_filters,
        affected,
        options.command,
        crs,
        source_columns,
    )
}

pub(crate) fn project_rows(
    rows: &[Value],
    spec: Option<&ReturningSpec>,
    read_filters: &[u8],
    affected: u64,
    command: &'static str,
    crs: &CrsContext<'_>,
) -> Result<QueryResult, LiteError> {
    project_rows_ordered(rows, spec, read_filters, affected, command, crs, &[])
}

pub(crate) fn project_rows_ordered(
    rows: &[Value],
    spec: Option<&ReturningSpec>,
    read_filters: &[u8],
    affected: u64,
    command: &'static str,
    crs: &CrsContext<'_>,
    source_columns: &[String],
) -> Result<QueryResult, LiteError> {
    let Some(spec) = spec else {
        return Ok(QueryResult {
            rows_affected: affected,
            command: Some(command.into()),
            ..QueryResult::empty()
        });
    };
    let filters: Vec<ScanFilter> = if read_filters.is_empty() {
        Vec::new()
    } else {
        zerompk::from_msgpack(read_filters).map_err(|error| LiteError::Serialization {
            detail: format!("decode RETURNING read policy: {error}"),
        })?
    };
    let visible = rows
        .iter()
        .filter_map(
            |row| match ScanFilter::all_match_value(&filters, row, crs) {
                Ok(true) => Some(Ok(row)),
                Ok(false) => None,
                Err(error) => Some(Err(LiteError::from(error))),
            },
        )
        .collect::<Result<Vec<_>, _>>()?;
    let additional_columns = visible
        .iter()
        .map(|row| match row {
            Value::Object(fields) => Ok(fields.keys()),
            _ => Err(LiteError::Corrupted {
                detail: "RETURNING source row is not an object".into(),
            }),
        })
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .flatten()
        .cloned()
        .collect::<BTreeSet<_>>();
    let mut seen = BTreeSet::new();
    let mut star_columns = Vec::new();
    for column in source_columns.iter().chain(additional_columns.iter()) {
        if seen.insert(column.clone()) {
            star_columns.push(column.clone());
        }
    }
    let mut items = Vec::new();
    let append_star = |items: &mut Vec<Item>| {
        items.extend(star_columns.iter().map(|name| Item::Column {
            source: name.clone(),
            output: name.clone(),
        }));
    };
    match &spec.columns {
        ReturningColumns::Star => append_star(&mut items),
        ReturningColumns::Named(projection) => {
            for item in projection {
                match item {
                    ReturningItem::Star => append_star(&mut items),
                    ReturningItem::Column { name, alias } => items.push(Item::Column {
                        source: name.clone(),
                        output: alias.clone().unwrap_or_else(|| name.clone()),
                    }),
                    ReturningItem::Computed { expression, name } => {
                        let expression =
                            zerompk::from_msgpack::<SqlExpr>(expression).map_err(|error| {
                                LiteError::Serialization {
                                    detail: format!(
                                        "decode RETURNING expression '{name}': {error}"
                                    ),
                                }
                            })?;
                        items.push(Item::Computed {
                            expression,
                            output: name.clone(),
                        });
                    }
                }
            }
        }
    }
    let columns = items
        .iter()
        .map(|item| match item {
            Item::Column { output, .. } | Item::Computed { output, .. } => output.clone(),
        })
        .collect();
    let projected = visible
        .into_iter()
        .map(|row| {
            let Value::Object(source) = row else {
                return Err(LiteError::Corrupted {
                    detail: "RETURNING source row is not an object".into(),
                });
            };
            let mut scope = row.clone();
            let mut values = Vec::with_capacity(items.len());
            for item in &items {
                let (value, alias) = match item {
                    Item::Column { source: name, .. } => {
                        (source.get(name).cloned().unwrap_or(Value::Null), None)
                    }
                    Item::Computed { expression, output } => {
                        (expression.eval(&scope, crs)?, Some(output))
                    }
                };
                if let Some(alias) = alias
                    && !source.contains_key(alias)
                    && let Value::Object(fields) = &mut scope
                {
                    fields.insert(alias.clone(), value.clone());
                }
                values.push(value);
            }
            Ok(values)
        })
        .collect::<Result<Vec<_>, LiteError>>()?;
    Ok(QueryResult {
        columns,
        rows: projected,
        rows_affected: affected,
        command: Some(command.into()),
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use nodedb_physical::physical_plan::document::ReturningItem;
    use nodedb_query::scan_filter::FilterOp;

    use super::*;

    #[test]
    fn read_policy_redacts_returning_without_changing_affected_count() {
        let rows =
            [1, 2].map(|id| Value::Object(HashMap::from([("id".into(), Value::Integer(id))])));
        let filter = zerompk::to_msgpack_vec(&vec![ScanFilter {
            field: "id".into(),
            op: FilterOp::Eq,
            value: Value::Integer(2),
            clauses: Vec::new(),
            expr: None,
        }])
        .expect("read predicate");
        let spec = ReturningSpec {
            columns: ReturningColumns::Named(vec![ReturningItem::Column {
                name: "id".into(),
                alias: Some("key".into()),
            }]),
            precommit: None,
        };
        let result = project_rows(
            &rows,
            Some(&spec),
            &filter,
            2,
            "INSERT",
            &CrsContext::builtin_only(),
        )
        .expect("returning");
        assert_eq!(result.columns, ["key"]);
        assert_eq!(result.rows, [vec![Value::Integer(2)]]);
        assert_eq!(result.rows_affected, 2);
        assert!(
            project_rows(
                &rows,
                None,
                &[0xc1],
                2,
                "INSERT",
                &CrsContext::builtin_only()
            )
            .expect("unused read projection")
            .rows
            .is_empty()
        );
    }

    #[test]
    fn declared_order_drives_star_for_visible_empty_and_redacted_rows() {
        let rows = [Value::Object(HashMap::from([
            ("a".into(), Value::Integer(1)),
            ("z".into(), Value::Integer(2)),
            ("extra".into(), Value::Integer(3)),
        ]))];
        let columns = vec!["z".into(), "a".into()];
        let spec = ReturningSpec {
            columns: ReturningColumns::Named(vec![
                ReturningItem::Column {
                    name: "a".into(),
                    alias: Some("first".into()),
                },
                ReturningItem::Star,
            ]),
            precommit: None,
        };
        let crs = CrsContext::builtin_only();
        let result = project_rows_ordered(&rows, Some(&spec), &[], 1, "INSERT", &crs, &columns)
            .expect("visible projection");
        assert_eq!(result.columns, ["first", "z", "a", "extra"]);
        assert_eq!(
            result.rows,
            [vec![
                Value::Integer(1),
                Value::Integer(2),
                Value::Integer(1),
                Value::Integer(3)
            ]]
        );
        let empty = project_rows_ordered(&[], Some(&spec), &[], 0, "INSERT", &crs, &columns)
            .expect("empty projection");
        assert_eq!(empty.columns, ["first", "z", "a"]);
        assert!(empty.rows.is_empty());
        let filters = zerompk::to_msgpack_vec(&vec![ScanFilter {
            field: "a".into(),
            op: FilterOp::Eq,
            value: Value::Integer(9),
            clauses: Vec::new(),
            expr: None,
        }])
        .expect("read filter");
        let redacted =
            project_rows_ordered(&rows, Some(&spec), &filters, 1, "INSERT", &crs, &columns)
                .expect("redacted projection");
        assert_eq!(redacted.columns, ["first", "z", "a"]);
        assert!(redacted.rows.is_empty());
        assert_eq!(redacted.rows_affected, 1);
    }
}
