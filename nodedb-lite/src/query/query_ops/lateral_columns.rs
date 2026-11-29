// SPDX-License-Identifier: Apache-2.0
//! The columns a LATERAL relation exposes.
//!
//! The inner SELECT list of a LATERAL subquery names the columns of the
//! lateral relation. Each entry is a stored inner column, a column of the
//! outer row, an expression, or a star. The executor reads every stored
//! inner field, so the correlation and the join keys always resolve. The
//! list then narrows the fields the lateral relation shows.
//!
//! An expression reads inner columns unqualified and outer columns under
//! the marked outer qualifier, as the planner names them. It evaluates over
//! the inner fields beside the outer fields, each outer field keyed
//! `<mark>.<outer alias>.<name>`. So an expression reads the outer row even
//! when the inner relation has the outer relation's name.

use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_query::expr::ComputedColumn;
use nodedb_query::expr::SqlExpr as QExpr;
use nodedb_query::working_field::LATERAL_OUTER_QUALIFIER;
use nodedb_sql::types::SqlPlan;
use nodedb_sql::types::query::Projection;
use nodedb_sql::types_expr::SqlExpr;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::expr_convert::convert_sql_expr_qualified;

/// Where one exposed column reads its value.
#[derive(Debug, Clone, PartialEq)]
enum Source {
    /// A stored field of the inner row.
    Inner(String),
    /// A field of the outer row: the qualified name and the bare name.
    Outer { qualified: String, name: String },
    /// An expression evaluated per inner row.
    Expr(QExpr),
}

/// One exposed column of the lateral relation.
#[derive(Debug, Clone, PartialEq)]
struct Entry {
    source: Source,
    output: String,
}

/// The columns an inner SELECT list exposes.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct InnerColumns {
    /// A star keeps every stored inner field.
    star: bool,
    entries: Vec<Entry>,
}

impl InnerColumns {
    /// The columns `list` exposes. `None` when the list keeps every inner
    /// field unchanged: it is empty or holds only a star.
    pub(crate) fn of(list: &[Projection]) -> Result<Option<Self>, LiteError> {
        let mut star = false;
        let mut entries = Vec::with_capacity(list.len());
        for item in list {
            match item {
                Projection::Star | Projection::QualifiedStar(_) => star = true,
                Projection::Column(qualified) => {
                    let (table, name) = match qualified.rsplit_once('.') {
                        Some((table, name)) => (Some(table), name),
                        None => (None, qualified.as_str()),
                    };
                    entries.push(Entry {
                        source: source(table, name),
                        output: name.to_string(),
                    });
                }
                Projection::Computed {
                    expr: SqlExpr::Column { table, name },
                    alias,
                } => entries.push(Entry {
                    source: source(table.as_deref(), name),
                    output: alias.clone(),
                }),
                Projection::Computed { expr, alias } => {
                    // A qualified column keeps its qualifier as the key.
                    let keep = |key: &str| Ok::<_, LiteError>(key.to_string());
                    entries.push(Entry {
                        source: Source::Expr(convert_sql_expr_qualified(expr, &keep)?),
                        output: alias.clone(),
                    });
                }
                Projection::CpComputed { alias, .. } => {
                    return Err(LiteError::Unsupported {
                        detail: format!(
                            "LATERAL subquery selects the sequence accessor '{alias}'. \
                             Select it in the outer SELECT list"
                        ),
                    });
                }
            }
        }
        if entries.is_empty() {
            return Ok(None);
        }
        Ok(Some(Self { star, entries }))
    }

    /// Whether the relation shows every stored inner field.
    pub(crate) fn keeps_every_field(&self) -> bool {
        self.star
    }

    /// The output names of the named entries, in SELECT-list order.
    pub(crate) fn outputs(&self) -> impl Iterator<Item = &str> {
        self.entries.iter().map(|entry| entry.output.as_str())
    }

    /// Each inner entry whose output name differs from its field: the
    /// output name, then the inner field it reads.
    pub(crate) fn renames(&self) -> impl Iterator<Item = (&str, &str)> {
        self.entries.iter().filter_map(|entry| match &entry.source {
            Source::Inner(name) if *name != entry.output => {
                Some((entry.output.as_str(), name.as_str()))
            }
            Source::Inner(_) | Source::Outer { .. } | Source::Expr(_) => None,
        })
    }

    /// Each outer entry: the output name, then the qualified outer field it
    /// reads.
    pub(crate) fn outer_sources(&self) -> impl Iterator<Item = (&str, &str)> {
        self.entries.iter().filter_map(|entry| match &entry.source {
            Source::Outer { qualified, .. } => Some((entry.output.as_str(), qualified.as_str())),
            Source::Inner(_) | Source::Expr(_) => None,
        })
    }

    /// Each expression entry: the output name, then the expression.
    pub(crate) fn expressions(&self) -> impl Iterator<Item = (&str, &QExpr)> {
        self.entries.iter().filter_map(|entry| match &entry.source {
            Source::Expr(expr) => Some((entry.output.as_str(), expr)),
            Source::Inner(_) | Source::Outer { .. } => None,
        })
    }

    /// The lateral row `inner` exposes, beside `outer`. `outer_alias`
    /// qualifies the outer fields an expression reads.
    pub(crate) fn narrow(
        &self,
        inner: &HashMap<String, Value>,
        outer: &HashMap<String, Value>,
        outer_alias: &str,
        crs: &CrsContext<'_>,
    ) -> Result<HashMap<String, Value>, LiteError> {
        let mut row = if self.star {
            inner.clone()
        } else {
            HashMap::with_capacity(self.entries.len())
        };
        let mut scope = None;
        for entry in &self.entries {
            let value = match &entry.source {
                Source::Inner(name) => inner.get(name).cloned().unwrap_or(Value::Null),
                Source::Outer { qualified, name } => outer
                    .get(qualified)
                    .or_else(|| outer.get(name))
                    .cloned()
                    .unwrap_or(Value::Null),
                Source::Expr(expr) => {
                    let scope = scope.get_or_insert_with(|| eval_scope(inner, outer, outer_alias));
                    expr.eval(scope, crs)?
                }
            };
            row.insert(entry.output.clone(), value);
        }
        Ok(row)
    }
}

/// The document an inner expression reads: the inner fields under their
/// own names, and each outer field keyed `<mark>.<outer_alias>.<name>`. An
/// empty `outer_alias` marks a merged outer row, whose keys are already
/// qualified, so each outer field is keyed `<mark>.<key>`.
fn eval_scope(
    inner: &HashMap<String, Value>,
    outer: &HashMap<String, Value>,
    outer_alias: &str,
) -> Value {
    let mut fields = inner.clone();
    for (name, value) in outer {
        let key = if outer_alias.is_empty() {
            format!("{LATERAL_OUTER_QUALIFIER}.{name}")
        } else {
            format!("{LATERAL_OUTER_QUALIFIER}.{outer_alias}.{name}")
        };
        fields.insert(key, value.clone());
    }
    Value::Object(fields)
}

/// The evaluated inner entries a physical LATERAL op carries, as msgpack
/// `Vec<ComputedColumn>`. Empty bytes hold none.
pub(crate) fn decode_inner_computed(bytes: &[u8]) -> Result<Vec<ComputedColumn>, LiteError> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    zerompk::from_msgpack(bytes).map_err(|e| LiteError::Serialization {
        detail: format!("malformed LATERAL inner computed columns: {e}"),
    })
}

/// Add each column of `computed` to `inner` under its alias.
///
/// Every column reads the inner row as it stood before any of them joined
/// it, beside each `outer` field under the marked outer qualifier, as the
/// planner names outer columns.
pub(crate) fn extend_inner_row(
    inner: &mut HashMap<String, Value>,
    outer: &HashMap<String, Value>,
    outer_alias: &str,
    computed: &[ComputedColumn],
    crs: &CrsContext<'_>,
) -> Result<(), LiteError> {
    if computed.is_empty() {
        return Ok(());
    }
    let scope = eval_scope(inner, outer, outer_alias);
    for column in computed {
        let value = column.expr.eval(&scope, crs)?;
        inner.insert(column.alias.clone(), value);
    }
    Ok(())
}

/// An unqualified column is the inner relation's own. The planner keeps the
/// qualifier only on an outer column.
fn source(table: Option<&str>, name: &str) -> Source {
    match table {
        None => Source::Inner(name.to_string()),
        Some(table) => Source::Outer {
            qualified: format!("{table}.{name}"),
            name: name.to_string(),
        },
    }
}

/// `plan` without the SELECT list of a bare scan, and the columns that list
/// exposes. `None` when `plan` is not such a scan. A bare scan carries no
/// sort, limit, offset, DISTINCT or window, as a LATERAL inner side does.
///
/// A join reads every stored field of such a side, so a join key outside
/// the list still resolves.
pub(crate) fn unpruned_scan(plan: &SqlPlan) -> Result<Option<(SqlPlan, InnerColumns)>, LiteError> {
    let SqlPlan::Scan {
        projection,
        sort_keys,
        limit: None,
        offset: 0,
        distinct: false,
        window_functions,
        ..
    } = plan
    else {
        return Ok(None);
    };
    if !sort_keys.is_empty() || !window_functions.is_empty() {
        return Ok(None);
    }
    let Some(columns) = InnerColumns::of(projection)? else {
        return Ok(None);
    };
    let mut unpruned = plan.clone();
    if let SqlPlan::Scan { projection, .. } = &mut unpruned {
        projection.clear();
    }
    Ok(Some((unpruned, columns)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(fields: &[(&str, i64)]) -> HashMap<String, Value> {
        fields
            .iter()
            .map(|(name, value)| ((*name).to_string(), Value::Integer(*value)))
            .collect()
    }

    fn renamed(table: Option<&str>, name: &str, alias: &str) -> Projection {
        Projection::Computed {
            expr: SqlExpr::Column {
                table: table.map(str::to_string),
                name: name.into(),
            },
            alias: alias.into(),
        }
    }

    #[test]
    fn a_named_list_shows_only_its_columns_under_their_output_names() {
        let columns = InnerColumns::of(&[
            Projection::Column("amount".into()),
            renamed(None, "id", "order_id"),
            renamed(Some("u"), "name", "buyer"),
        ])
        .expect("convert")
        .expect("named list");
        let inner = row(&[("id", 7), ("amount", 30), ("cust_id", 1)]);
        let outer = row(&[("name", 5)]);
        assert_eq!(
            columns
                .narrow(&inner, &outer, "u", &CrsContext::builtin_only())
                .expect("narrow"),
            row(&[("amount", 30), ("order_id", 7), ("buyer", 5)])
        );
    }

    #[test]
    fn a_star_keeps_every_field_and_adds_the_renames() {
        let columns = InnerColumns::of(&[Projection::Star, renamed(None, "id", "order_id")])
            .expect("convert")
            .expect("star with a rename");
        let inner = row(&[("id", 7), ("amount", 30)]);
        assert_eq!(
            columns
                .narrow(&inner, &HashMap::new(), "u", &CrsContext::builtin_only())
                .expect("narrow"),
            row(&[("id", 7), ("amount", 30), ("order_id", 7)])
        );
    }

    #[test]
    fn an_empty_or_star_only_list_keeps_the_row_unchanged() {
        assert_eq!(InnerColumns::of(&[]).expect("convert"), None);
        assert_eq!(
            InnerColumns::of(&[Projection::Star]).expect("convert"),
            None
        );
    }

    /// The marked qualifier the planner gives outer relation `relation`.
    fn marked(relation: &str) -> String {
        format!("{LATERAL_OUTER_QUALIFIER}.{relation}")
    }

    #[test]
    fn an_expression_reads_inner_and_marked_outer_fields() {
        use nodedb_sql::types_expr::BinaryOp;
        let sum = Projection::Computed {
            expr: SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column {
                    table: None,
                    name: "amount".into(),
                }),
                op: BinaryOp::Add,
                right: Box::new(SqlExpr::Column {
                    table: Some(marked("u")),
                    name: "bonus".into(),
                }),
            },
            alias: "total".into(),
        };
        let columns = InnerColumns::of(&[sum])
            .expect("convert")
            .expect("expression list");
        let shown = columns
            .narrow(
                &row(&[("amount", 30)]),
                &row(&[("bonus", 5)]),
                "u",
                &CrsContext::builtin_only(),
            )
            .expect("narrow");
        assert_eq!(shown, row(&[("total", 35)]));
    }

    #[test]
    fn computed_columns_read_the_row_before_any_joins_it() {
        let read = |name: &str| QExpr::Column(name.into());
        let computed = vec![
            ComputedColumn {
                alias: "amount".into(),
                expr: QExpr::Negate(Box::new(read("amount"))),
            },
            ComputedColumn {
                alias: "copy".into(),
                expr: read("amount"),
            },
            ComputedColumn {
                alias: "bonus".into(),
                expr: read(&format!("{}.bonus", marked("u"))),
            },
            ComputedColumn {
                alias: "plain".into(),
                expr: read("u.bonus"),
            },
        ];
        let bytes = zerompk::to_msgpack_vec(&computed).expect("encode");
        let decoded = decode_inner_computed(&bytes).expect("decode");
        let mut inner = row(&[("amount", 30)]);
        extend_inner_row(
            &mut inner,
            &row(&[("bonus", 5)]),
            "u",
            &decoded,
            &CrsContext::builtin_only(),
        )
        .expect("extend");
        // `u.bonus` names no inner field and no marked outer field.
        let mut expected = row(&[("amount", -30), ("copy", 30), ("bonus", 5)]);
        expected.insert("plain".into(), Value::Null);
        assert_eq!(inner, expected);
        assert!(decode_inner_computed(&[]).expect("empty").is_empty());
    }
}
