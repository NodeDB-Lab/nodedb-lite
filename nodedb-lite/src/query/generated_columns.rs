// SPDX-License-Identifier: Apache-2.0

//! The `GENERATED ALWAYS AS (expr)` columns of one collection.
//!
//! Strict and schemaless collections compile their generated columns into
//! one [`GeneratedColumns`] and evaluate them by one rule:
//!
//! - The columns run in dependency order. A column that reads another
//!   generated column runs after it. A dependency cycle refuses the compile.
//! - Every expression reads one row object. Each computed value enters that
//!   object before the next column runs.
//! - An expression error fails the write. A division by zero is `22012`.

use std::collections::{HashMap, HashSet};

use nodedb_crs::CrsContext;
use nodedb_physical::physical_plan::document::merge_types::{MergeActionOp, MergeClauseOp};
use nodedb_query::expr::SqlExpr;
use nodedb_types::Value;
use nodedb_types::columnar::{ColumnDef, StrictSchema};

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

/// The constraint name a refused generated-column write carries. It renders
/// SQLSTATE `428C9`.
pub(crate) const GENERATED_ALWAYS: &str = "generated_always";

/// One generated column: its name, its expression and the fields the
/// expression reads.
#[derive(Debug, Clone)]
pub(crate) struct GeneratedColumn {
    name: String,
    expr: SqlExpr,
    deps: Vec<String>,
}

impl GeneratedColumn {
    /// The generated column `name` a stored strict column declares.
    ///
    /// `stored` is the serialized expression tree, as a synced schema
    /// carries it, or the expression text. A tree reads the fields
    /// `stored_deps` names. Text reads the fields it spells.
    pub(crate) fn from_stored(
        name: &str,
        stored: &str,
        stored_deps: &[String],
    ) -> Result<Self, LiteError> {
        if let Ok(expr) = sonic_rs::from_str::<SqlExpr>(stored) {
            return Ok(Self {
                name: name.to_owned(),
                expr,
                deps: stored_deps.to_vec(),
            });
        }
        let (expr, deps) =
            nodedb_query::expr_parse::parse_generated_expr(stored).map_err(|error| {
                LiteError::BadRequest {
                    detail: format!("generated column '{name}': {error}"),
                }
            })?;
        Ok(Self {
            name: name.to_owned(),
            expr,
            deps,
        })
    }

    /// The generated column `name` the raw type text `type_text` declares.
    /// `None` when the text has no `GENERATED` clause.
    pub(crate) fn from_type_text(name: &str, type_text: &str) -> Result<Option<Self>, LiteError> {
        let clause = nodedb_sql::ddl_ast::collection_type::parse_generated_clause(type_text)
            .map_err(|error| LiteError::BadRequest {
                detail: format!("generated column '{name}': {error}"),
            })?;
        let Some(clause) = clause else {
            return Ok(None);
        };
        let expr = sonic_rs::from_str::<SqlExpr>(&clause.expr_json).map_err(|error| {
            LiteError::Serialization {
                detail: format!("generated column '{name}': decode expression: {error}"),
            }
        })?;
        Ok(Some(Self {
            name: name.to_owned(),
            expr,
            deps: clause.deps,
        }))
    }

    /// The column name.
    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    /// The fields the expression reads.
    pub(crate) fn deps(&self) -> &[String] {
        &self.deps
    }
}

/// Which generated columns one write computes.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Recompute<'a> {
    /// Every generated column: a whole row.
    All,
    /// Each generated column that reads one of these fields, or reads a
    /// generated column this write computes.
    Reading(&'a [&'a str]),
}

/// The generated columns of one collection, in dependency order.
#[derive(Debug, Clone, Default)]
pub(crate) struct GeneratedColumns {
    ordered: Vec<GeneratedColumn>,
}

impl GeneratedColumns {
    /// Compile and order every declared generated column in `columns`,
    /// refusing unknown column dependencies and dependency cycles.
    pub(crate) fn from_columns(columns: &[ColumnDef]) -> Result<Self, LiteError> {
        let mut declared = Vec::new();
        for column in columns {
            if let Some(stored) = &column.generated_expr {
                let generated =
                    GeneratedColumn::from_stored(&column.name, stored, &column.generated_deps)?;
                for dependency in generated.deps() {
                    if !columns.iter().any(|c| c.name == *dependency) {
                        return Err(LiteError::BadRequest {
                            detail: format!(
                                "generated column '{}' names unknown column '{dependency}'",
                                column.name
                            ),
                        });
                    }
                }
                declared.push(generated);
            }
        }
        Self::order(declared)
    }

    /// Order `columns` so that each column runs after every generated column
    /// it reads. A dependency cycle is a bad request.
    pub(crate) fn order(mut columns: Vec<GeneratedColumn>) -> Result<Self, LiteError> {
        let mut ordered = Vec::with_capacity(columns.len());
        let mut unresolved: HashSet<String> =
            columns.iter().map(|column| column.name.clone()).collect();
        while !columns.is_empty() {
            let Some(index) = columns.iter().position(|column| {
                column
                    .deps
                    .iter()
                    .all(|dep| !unresolved.contains(dep.as_str()))
            }) else {
                let names: Vec<&str> = columns.iter().map(|column| column.name()).collect();
                return Err(LiteError::BadRequest {
                    detail: format!(
                        "generated columns contain a dependency cycle: {}",
                        names.join(", ")
                    ),
                });
            };
            let column = columns.remove(index);
            unresolved.remove(&column.name);
            ordered.push(column);
        }
        Ok(Self { ordered })
    }

    /// Whether the collection declares no generated column.
    pub(crate) fn is_empty(&self) -> bool {
        self.ordered.is_empty()
    }

    /// Whether `name` is a generated column.
    pub(crate) fn contains(&self, name: &str) -> bool {
        self.ordered.iter().any(|column| column.name == name)
    }

    /// Whether a generated column reads one of `fields`.
    pub(crate) fn reads_any(&self, fields: &[&str]) -> bool {
        self.ordered
            .iter()
            .any(|column| column.deps.iter().any(|dep| fields.contains(&dep.as_str())))
    }

    /// Compute the generated columns `recompute` selects over `row`, in
    /// dependency order, and store each value in `row`.
    ///
    /// `finish` maps each computed value to the value `row` stores, such as
    /// the value its declared type coerces it to. Returns the names of the
    /// computed columns, in the order they ran.
    pub(crate) fn evaluate(
        &self,
        row: &mut HashMap<String, Value>,
        recompute: Recompute<'_>,
        crs: &CrsContext<'_>,
        mut finish: impl FnMut(&str, Value) -> Result<Value, LiteError>,
    ) -> Result<Vec<String>, LiteError> {
        if self.ordered.is_empty() {
            return Ok(Vec::new());
        }
        let mut object = Value::Object(std::mem::take(row));
        let computed = self.evaluate_object(&mut object, recompute, crs, &mut finish);
        if let Value::Object(fields) = object {
            *row = fields;
        }
        computed
    }

    fn evaluate_object(
        &self,
        object: &mut Value,
        recompute: Recompute<'_>,
        crs: &CrsContext<'_>,
        finish: &mut impl FnMut(&str, Value) -> Result<Value, LiteError>,
    ) -> Result<Vec<String>, LiteError> {
        let mut computed: Vec<String> = Vec::new();
        for column in &self.ordered {
            let selected = match recompute {
                Recompute::All => true,
                Recompute::Reading(changed) => column
                    .deps
                    .iter()
                    .any(|dep| changed.contains(&dep.as_str()) || computed.contains(dep)),
            };
            if !selected {
                continue;
            }
            let value = finish(&column.name, column.expr.eval(object, crs)?)?;
            if let Value::Object(fields) = object {
                fields.insert(column.name.clone(), value);
            }
            computed.push(column.name.clone());
        }
        Ok(computed)
    }
}

fn generated_refusal(collection: &str, detail: String) -> LiteError {
    LiteError::ConstraintViolation {
        collection: collection.to_owned(),
        constraint: GENERATED_ALWAYS.to_owned(),
        detail,
    }
}

/// Refuse a write whose body supplies a generated column identified by `is_generated`.
pub(crate) fn refuse_supplied_generated_by<'n>(
    collection: &str,
    supplied: impl IntoIterator<Item = &'n str>,
    is_generated: impl Fn(&str) -> bool,
) -> Result<(), LiteError> {
    match supplied.into_iter().find(|name| is_generated(name)) {
        Some(column) => Err(generated_refusal(
            collection,
            format!("cannot insert a value into generated column '{column}'"),
        )),
        None => Ok(()),
    }
}

/// Refuse an assignment list that assigns a generated column identified by `is_generated`.
pub(crate) fn refuse_assigned_generated_by<'n>(
    collection: &str,
    assigned: impl IntoIterator<Item = &'n str>,
    is_generated: impl Fn(&str) -> bool,
) -> Result<(), LiteError> {
    match assigned.into_iter().find(|name| is_generated(name)) {
        Some(column) => Err(generated_refusal(
            collection,
            format!(
                "cannot UPDATE generated column '{column}': \
                 generated columns are computed automatically"
            ),
        )),
        None => Ok(()),
    }
}

/// Refuse any MERGE clause that assigns or inserts a generated column identified by `is_generated`.
pub(crate) fn refuse_merge_generated_by(
    collection: &str,
    clauses: &[MergeClauseOp],
    is_generated: impl Fn(&str) -> bool,
) -> Result<(), LiteError> {
    for clause in clauses {
        match &clause.action {
            MergeActionOp::Update { updates } => {
                refuse_assigned_generated_by(
                    collection,
                    updates.iter().map(|(name, _)| name.as_str()),
                    &is_generated,
                )?;
            }
            MergeActionOp::Insert { columns, .. } => {
                refuse_supplied_generated_by(
                    collection,
                    columns.iter().map(String::as_str),
                    &is_generated,
                )?;
            }
            MergeActionOp::Delete | MergeActionOp::DoNothing => {}
        }
    }
    Ok(())
}

fn strict_has_generated(schema: &StrictSchema) -> bool {
    schema
        .columns
        .iter()
        .any(|column| column.generated_expr.is_some())
}

fn strict_is_generated(schema: &StrictSchema, name: &str) -> bool {
    schema
        .columns
        .iter()
        .any(|column| column.name == name && column.generated_expr.is_some())
}

/// Refuse a write to strict `collection` whose body supplies a generated column.
pub(crate) fn refuse_strict_supplied_generated<'n>(
    collection: &str,
    schema: &StrictSchema,
    supplied: impl IntoIterator<Item = &'n str>,
) -> Result<(), LiteError> {
    if !strict_has_generated(schema) {
        return Ok(());
    }
    refuse_supplied_generated_by(collection, supplied, |name| {
        strict_is_generated(schema, name)
    })
}

/// Refuse an assignment list on strict `collection` that assigns a generated column.
pub(crate) fn refuse_strict_assigned_generated<'n>(
    collection: &str,
    schema: &StrictSchema,
    assigned: impl IntoIterator<Item = &'n str>,
) -> Result<(), LiteError> {
    if !strict_has_generated(schema) {
        return Ok(());
    }
    refuse_assigned_generated_by(collection, assigned, |name| {
        strict_is_generated(schema, name)
    })
}

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Refuse a write to `collection` whose body supplies a generated column.
    pub(crate) async fn refuse_supplied_generated<'n>(
        &self,
        collection: &str,
        supplied: impl IntoIterator<Item = &'n str>,
    ) -> Result<(), LiteError> {
        if let Some(schema) = self.strict.schema(collection) {
            return refuse_strict_supplied_generated(collection, &schema, supplied);
        }
        self.field_rules(collection)
            .await?
            .refuse_supplied_generated(supplied)
    }

    /// Refuse an assignment list on `collection` that assigns a generated column.
    pub(crate) async fn refuse_assigned_generated<'n>(
        &self,
        collection: &str,
        assigned: impl IntoIterator<Item = &'n str>,
    ) -> Result<(), LiteError> {
        if let Some(schema) = self.strict.schema(collection) {
            return refuse_strict_assigned_generated(collection, &schema, assigned);
        }
        self.field_rules(collection)
            .await?
            .refuse_assigned_generated(assigned)
    }

    /// Refuse any MERGE clause on `collection` that assigns or inserts a generated column.
    pub(crate) async fn refuse_merge_generated(
        &self,
        collection: &str,
        clauses: &[MergeClauseOp],
    ) -> Result<(), LiteError> {
        if let Some(schema) = self.strict.schema(collection) {
            if !strict_has_generated(&schema) {
                return Ok(());
            }
            return refuse_merge_generated_by(collection, clauses, |name| {
                strict_is_generated(&schema, name)
            });
        }
        self.field_rules(collection)
            .await?
            .refuse_merge_generated(clauses)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(name: &str, text: &str) -> GeneratedColumn {
        GeneratedColumn::from_stored(name, text, &[]).expect("parse")
    }

    fn row(fields: &[(&str, Value)]) -> HashMap<String, Value> {
        fields
            .iter()
            .map(|(name, value)| (name.to_string(), value.clone()))
            .collect()
    }

    /// A column that reads another generated column runs after it, in any
    /// declaration order.
    #[test]
    fn columns_run_in_dependency_order() {
        let columns =
            GeneratedColumns::order(vec![column("quad", "twice * 2"), column("twice", "n * 2")])
                .expect("order");
        let names: Vec<&str> = columns.ordered.iter().map(GeneratedColumn::name).collect();
        assert_eq!(names, ["twice", "quad"]);

        let mut fields = row(&[("n", Value::Integer(3))]);
        let crs = CrsContext::builtin_only();
        let computed = columns
            .evaluate(&mut fields, Recompute::All, &crs, |_, value| Ok(value))
            .expect("evaluate");
        assert_eq!(computed, ["twice", "quad"]);
        assert_eq!(fields.get("twice"), Some(&Value::Integer(6)));
        assert_eq!(fields.get("quad"), Some(&Value::Integer(12)));
        assert_eq!(fields.get("n"), Some(&Value::Integer(3)));
    }

    /// A dependency cycle refuses the compile.
    #[test]
    fn a_cycle_is_refused() {
        let error = GeneratedColumns::order(vec![column("a", "b + 1"), column("b", "a + 1")])
            .expect_err("cycle");
        assert!(matches!(error, LiteError::BadRequest { .. }), "{error:?}");
        let error =
            GeneratedColumns::order(vec![column("a", "a + 1")]).expect_err("self reference");
        assert!(matches!(error, LiteError::BadRequest { .. }), "{error:?}");
    }

    /// A recompute runs only the columns that read a changed field, and the
    /// columns that read those.
    #[test]
    fn a_recompute_runs_only_the_columns_reading_a_change() {
        let columns = GeneratedColumns::order(vec![
            column("twice", "n * 2"),
            column("quad", "twice * 2"),
            column("other", "m + 1"),
        ])
        .expect("order");
        let mut fields = row(&[("n", Value::Integer(1)), ("m", Value::Integer(1))]);
        let changed = ["n"];
        let crs = CrsContext::builtin_only();
        let computed = columns
            .evaluate(
                &mut fields,
                Recompute::Reading(&changed),
                &crs,
                |_, value| Ok(value),
            )
            .expect("evaluate");
        assert_eq!(computed, ["twice", "quad"]);
        assert!(!fields.contains_key("other"));
    }

    /// A serialized expression tree compiles as its text does.
    #[test]
    fn a_stored_tree_compiles() {
        let clause = nodedb_sql::ddl_ast::collection_type::parse_generated_clause(
            "INT GENERATED ALWAYS AS (n * 2)",
        )
        .expect("parse")
        .expect("clause");
        let tree =
            GeneratedColumn::from_stored("twice", &clause.expr_json, &clause.deps).expect("tree");
        let text = column("twice", "n * 2");
        assert_eq!(tree.expr, text.expr);
        assert_eq!(tree.deps(), text.deps());
    }

    /// A division by zero fails the evaluation.
    #[test]
    fn a_division_by_zero_fails() {
        let columns = GeneratedColumns::order(vec![column("q", "n / 0")]).expect("order");
        let mut fields = row(&[("n", Value::Integer(1))]);
        let crs = CrsContext::builtin_only();
        let error = columns
            .evaluate(&mut fields, Recompute::All, &crs, |_, value| Ok(value))
            .expect_err("division by zero");
        assert!(matches!(error, LiteError::DivisionByZero), "{error:?}");
        assert_eq!(fields.get("n"), Some(&Value::Integer(1)));
    }
}
