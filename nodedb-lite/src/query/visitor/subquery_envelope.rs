// SPDX-License-Identifier: Apache-2.0
//! The document envelope a star over a WHERE subquery's join keeps.
//!
//! A semi, anti or scalar cross join emits the rows of one relation. A star
//! over a schemaless relation reads each row as the envelope `(id,
//! document)`, as the plain read does. The join opens each envelope to read
//! its fields, and keeps the stored document beside them under a working
//! key. A star over the join rows then emits each row's id and kept
//! document, so the subquery leaves the star's shape unchanged. A tail that
//! sorts, cuts or deduplicates those rows keeps the envelopes.

use std::collections::HashSet;

use super::projection::is_star;
use nodedb_physical::physical_plan::query::JoinProjection;
use nodedb_query::working_field::WORKING_FIELD_MARK;
use nodedb_sql::types::SqlPlan;
use nodedb_sql::types::query::Projection;
use nodedb_types::Value;
use nodedb_types::result::QueryResult;

use crate::error::LiteError;
use crate::query::document_rows::{DOCUMENT_COLUMN, ID_COLUMN};
use crate::query::query_ops::joins::scalar_cross::{self, emits_relation_rows};
use crate::query::statement_rows::{RowShape, StatementResult};

/// The envelope position of the document payload.
const DOCUMENT_POSITION: usize = 1;

/// The working key a join row keeps its stored document under.
fn document_key() -> String {
    format!("{WORKING_FIELD_MARK}{DOCUMENT_COLUMN}")
}

/// Whether the row key `field` is a kept document, bare or qualified.
fn is_document_key(field: &str, key: &str) -> bool {
    field == key
        || field
            .rsplit_once('.')
            .is_some_and(|(_, column)| column == key)
}

/// Whether `projection` holds stars alone.
fn is_star_only(projection: &[Projection]) -> bool {
    !projection.is_empty() && projection.iter().all(is_star)
}

/// Whether a join of the physical name `join_type` keeps its left side's
/// documents: it emits one relation's rows, and its SELECT list is a star
/// or empty. An empty list feeds a later join of the chain.
pub(super) fn keeps_documents(join_type: &str, projection: &[Projection]) -> bool {
    emits_relation_rows(join_type) && (projection.is_empty() || is_star_only(projection))
}

/// The identity column carried by `side` when it holds a native document
/// envelope (`[identity, "document"]`). `None` otherwise.
pub(super) fn envelope_identity(side: &StatementResult) -> Option<String> {
    if side.shape == RowShape::NativeDocumentEnvelope
        && side.result.columns.get(1).map(String::as_str) == Some(DOCUMENT_COLUMN)
    {
        side.result.columns.first().cloned()
    } else {
        None
    }
}

/// The rows of the join side `side` with each envelope opened. With
/// `keep`, each envelope row also holds its stored document under the
/// working key.
pub(super) fn open_side(side: StatementResult, keep: bool) -> Result<QueryResult, LiteError> {
    if !keep || side.shape != RowShape::NativeDocumentEnvelope {
        return side.relational();
    }
    let documents: Vec<Value> = side
        .result
        .rows
        .iter()
        .map(|row| row.get(DOCUMENT_POSITION).cloned().unwrap_or(Value::Null))
        .collect();
    let mut opened = side.relational()?;
    opened.columns.push(document_key());
    for (row, document) in opened.rows.iter_mut().zip(documents) {
        row.push(document);
    }
    Ok(opened)
}

/// The projection that emits each row of a join of the physical name
/// `join_type` as its relation's envelope: the identity column, then the kept document.
/// `None` unless the join emits one relation's rows through a star, and
/// `left_fields` holds a kept document.
pub(super) fn envelope_projection(
    join_type: &str,
    projection: &[Projection],
    left_fields: &HashSet<String>,
    identity_column: Option<&str>,
) -> Option<Vec<JoinProjection>> {
    if !emits_relation_rows(join_type) || !is_star_only(projection) {
        return None;
    }
    let key = document_key();
    let kept = left_fields
        .iter()
        .find(|field| is_document_key(field, &key))?;
    let id_col = identity_column.unwrap_or(ID_COLUMN);
    let id = match kept.rsplit_once('.') {
        Some((qualifier, _)) => format!("{qualifier}.{id_col}"),
        None => id_col.to_string(),
    };
    Some(vec![
        JoinProjection {
            source: id,
            output: id_col.to_string(),
        },
        JoinProjection {
            source: kept.clone(),
            output: DOCUMENT_COLUMN.to_string(),
        },
    ])
}

/// Whether `plan` can emit document envelopes: a WHERE subquery's join
/// whose SELECT list is a star, or a tail that passes the whole rows of
/// such a plan through, as an ORDER BY, LIMIT or DISTINCT tail does.
fn carries_envelope(plan: &SqlPlan) -> bool {
    match plan {
        SqlPlan::Join {
            join_type,
            projection,
            ..
        } => {
            emits_relation_rows(scalar_cross::physical_join_type(*join_type))
                && is_star_only(projection)
        }
        SqlPlan::Subquery {
            input,
            projection,
            window_functions,
            ..
        } => passes_whole_rows(projection, !window_functions.is_empty()) && carries_envelope(input),
        _ => false,
    }
}

/// Whether a tail of the SELECT list `projection` passes each row through
/// whole: its list is empty or a star, and it evaluates no window.
fn passes_whole_rows(projection: &[Projection], has_windows: bool) -> bool {
    !has_windows && (projection.is_empty() || is_star_only(projection))
}

/// The shape a tail over `input` works on, whose rows came back as
/// `input_shape`. A tail that passes the envelopes of a WHERE subquery's
/// star join through whole keeps them, so it sorts, cuts and deduplicates
/// the envelope rows as the plain read does. Any other tail opens them.
pub(super) fn tail_shape(
    input: &SqlPlan,
    input_shape: RowShape,
    projection: &[Projection],
    has_windows: bool,
) -> RowShape {
    if input_shape == RowShape::NativeDocumentEnvelope
        && passes_whole_rows(projection, has_windows)
        && carries_envelope(input)
    {
        RowShape::NativeDocumentEnvelope
    } else {
        RowShape::Relational
    }
}

/// Whether `result`, the rows of the statement `plan`, are document
/// envelopes: the rows of a WHERE subquery's join whose star emitted its
/// relation's kept documents, or of a tail that passed them through.
pub(in crate::query) fn emits_envelope(plan: &SqlPlan, result: &QueryResult) -> bool {
    carries_envelope(plan)
        && result.columns.len() == 2
        && result.columns.get(1).map(String::as_str) == Some(DOCUMENT_COLUMN)
        && result
            .rows
            .iter()
            .all(|row| matches!(row.get(DOCUMENT_POSITION), Some(Value::Bytes(_))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::document_rows;

    fn envelope(rows: Vec<Vec<Value>>) -> StatementResult {
        StatementResult {
            result: QueryResult {
                columns: document_rows::columns(),
                rows,
                rows_affected: 0,
                command: None,
            },
            shape: RowShape::NativeDocumentEnvelope,
        }
    }

    #[test]
    fn an_opened_envelope_keeps_its_document_beside_the_fields() {
        let row = document_rows::value_row(
            "d1",
            Value::Object([("amount".to_string(), Value::Integer(4))].into()),
        )
        .expect("row");
        let document = row[DOCUMENT_POSITION].clone();
        let opened = open_side(envelope(vec![row]), true).expect("open");
        let at = |name: &str| {
            opened
                .columns
                .iter()
                .position(|column| column == name)
                .expect("column")
        };
        assert_eq!(opened.rows[0][at("amount")], Value::Integer(4));
        assert_eq!(opened.rows[0][at(&document_key())], document);
        let plain = open_side(envelope(Vec::new()), false).expect("open");
        assert!(!plain.columns.contains(&document_key()));
    }

    #[test]
    fn a_star_over_a_kept_document_emits_the_envelope() {
        let fields: HashSet<String> = ["t.amount".to_string(), format!("t.{}", document_key())]
            .into_iter()
            .collect();
        let star = [Projection::Star];
        let projection =
            envelope_projection(scalar_cross_name(), &star, &fields, None).expect("an envelope");
        assert_eq!(projection[0].source, "t.id");
        assert_eq!(projection[1].output, DOCUMENT_COLUMN);
        let custom = envelope_projection(scalar_cross_name(), &star, &fields, Some("sku"))
            .expect("custom envelope");
        assert_eq!(custom[0].source, "t.sku");
        assert_eq!(custom[0].output, "sku");
        assert!(envelope_projection("inner", &star, &fields, None).is_none());
        assert!(envelope_projection(scalar_cross_name(), &[], &fields, None).is_none());
        let open: HashSet<String> = ["t.amount".to_string()].into_iter().collect();
        assert!(envelope_projection(scalar_cross_name(), &star, &open, None).is_none());

        let join = SqlPlan::Join {
            left: Box::new(scan()),
            right: Box::new(scan()),
            on: Vec::new(),
            join_type: nodedb_sql::types::JoinType::ScalarCross,
            condition: None,
            limit: None,
            projection: vec![Projection::Star],
            filters: Vec::new(),
        };
        let custom_result = QueryResult {
            columns: document_rows::columns_for("sku"),
            rows: vec![vec![Value::String("p1".into()), Value::Bytes(vec![0x80])]],
            rows_affected: 0,
            command: None,
        };
        assert!(emits_envelope(&join, &custom_result));
    }

    fn scan() -> SqlPlan {
        SqlPlan::Scan {
            collection: "t".into(),
            alias: None,
            engine: nodedb_sql::types::query::EngineType::DocumentSchemaless,
            filters: Vec::new(),
            projection: Vec::new(),
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
            window_functions: Vec::new(),
            temporal: nodedb_sql::temporal::TemporalScope::default(),
        }
    }

    fn tail(input: SqlPlan, projection: Vec<Projection>) -> SqlPlan {
        SqlPlan::Subquery {
            input: Box::new(input),
            filters: Vec::new(),
            projection,
            window_functions: Vec::new(),
            sort_keys: Vec::new(),
            offset: 0,
            distinct: false,
            limit: Some(2),
        }
    }

    #[test]
    fn a_tail_keeps_the_envelopes_of_a_star_subquery_join_alone() {
        let join = SqlPlan::Join {
            left: Box::new(scan()),
            right: Box::new(scan()),
            on: Vec::new(),
            join_type: nodedb_sql::types::JoinType::ScalarCross,
            condition: None,
            limit: None,
            projection: vec![Projection::Star],
            filters: Vec::new(),
        };
        let envelope = RowShape::NativeDocumentEnvelope;
        assert_eq!(tail_shape(&join, envelope, &[], false), envelope);
        let nested = tail(join.clone(), Vec::new());
        assert_eq!(
            tail_shape(&nested, envelope, &[Projection::Star], false),
            envelope
        );
        assert_eq!(tail_shape(&join, envelope, &[], true), RowShape::Relational);
        assert_eq!(
            tail_shape(&join, RowShape::Relational, &[], false),
            RowShape::Relational
        );
        assert_eq!(
            tail_shape(&scan(), envelope, &[], false),
            RowShape::Relational
        );
        let named = tail(join, vec![Projection::Column("amount".into())]);
        assert_eq!(
            tail_shape(&named, envelope, &[], false),
            RowShape::Relational
        );
    }

    fn scalar_cross_name() -> &'static str {
        nodedb_physical::physical_plan::SCALAR_CROSS_JOIN
    }
}
