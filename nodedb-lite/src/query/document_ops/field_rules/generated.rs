// SPDX-License-Identifier: Apache-2.0

//! The `GENERATED ALWAYS AS` rules of a schemaless write.
//!
//! The engine computes a generated column on every write, so a value a write
//! supplies is never stored. Every write form refuses it with SQLSTATE
//! `428C9`: an INSERT, PUT or UPSERT body that names the column, and an
//! UPDATE or conflict branch that assigns it.
//!
//! A whole document computes every generated column. An assignment computes
//! each generated column that reads an assigned field, over the prior row
//! with the assignments applied, and adds it to the write.

use std::borrow::Cow;
use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_physical::physical_plan::document::merge_types::{MergeActionOp, MergeClauseOp};
use nodedb_types::Value;

use crate::error::LiteError;
use crate::query::generated_columns::Recompute;

use super::rules::SchemalessFieldRules;

/// The constraint name a refused generated-column write carries. It renders
/// SQLSTATE `428C9`.
const GENERATED_ALWAYS: &str = "generated_always";

impl SchemalessFieldRules {
    /// Refuse a write whose body supplies a generated column. `supplied`
    /// names every field the body carries.
    pub(crate) fn refuse_supplied_generated<'n>(
        &self,
        supplied: impl IntoIterator<Item = &'n str>,
    ) -> Result<(), LiteError> {
        match self.first_generated(supplied) {
            Some(column) => Err(self.generated_refusal(format!(
                "cannot insert a value into generated column '{column}'"
            ))),
            None => Ok(()),
        }
    }

    /// Refuse an assignment list that assigns a generated column.
    pub(crate) fn refuse_assigned_generated<'n>(
        &self,
        assigned: impl IntoIterator<Item = &'n str>,
    ) -> Result<(), LiteError> {
        match self.first_generated(assigned) {
            Some(column) => Err(self.generated_refusal(format!(
                "cannot UPDATE generated column '{column}': \
                 generated columns are computed automatically"
            ))),
            None => Ok(()),
        }
    }

    /// Refuse any MERGE clause that assigns or inserts a generated column.
    pub(crate) fn refuse_merge_generated(
        &self,
        clauses: &[MergeClauseOp],
    ) -> Result<(), LiteError> {
        if !self.has_generated() {
            return Ok(());
        }
        for clause in clauses {
            match &clause.action {
                MergeActionOp::Update { updates } => {
                    self.refuse_assigned_generated(updates.iter().map(|(name, _)| name.as_str()))?;
                }
                MergeActionOp::Insert { columns, .. } => {
                    self.refuse_supplied_generated(columns.iter().map(String::as_str))?;
                }
                MergeActionOp::Delete | MergeActionOp::DoNothing => {}
            }
        }
        Ok(())
    }

    fn first_generated<'n>(&self, names: impl IntoIterator<Item = &'n str>) -> Option<&'n str> {
        if self.generated.is_empty() {
            return None;
        }
        names.into_iter().find(|name| self.generated.contains(name))
    }

    fn generated_refusal(&self, detail: String) -> LiteError {
        LiteError::ConstraintViolation {
            collection: self.collection.clone(),
            constraint: GENERATED_ALWAYS.to_owned(),
            detail,
        }
    }
}

/// Compute the generated columns of one write into `fields`.
///
/// `assigned` is `None` for a whole document, which computes every
/// generated column. For an assignment list it names the assigned fields,
/// and only the generated columns that read them run. Each expression reads
/// `prior` with `fields` applied over it. Returns the names of the computed
/// columns.
pub(super) fn compute_generated(
    rules: &SchemalessFieldRules,
    prior: Option<&HashMap<String, Value>>,
    fields: &mut Cow<'_, HashMap<String, Value>>,
    assigned: Option<&[&str]>,
    crs: &CrsContext<'_>,
) -> Result<Vec<String>, LiteError> {
    let generated = &rules.generated;
    if generated.is_empty() {
        return Ok(Vec::new());
    }
    let recompute = match assigned {
        None => Recompute::All,
        Some(names) if generated.reads_any(names) => Recompute::Reading(names),
        Some(_) => return Ok(Vec::new()),
    };
    let Some(prior) = prior else {
        return generated.evaluate(fields.to_mut(), recompute, crs, |_, value| Ok(value));
    };
    let mut row = prior.clone();
    row.extend(
        fields
            .iter()
            .map(|(name, value)| (name.clone(), value.clone())),
    );
    let computed = generated.evaluate(&mut row, recompute, crs, |_, value| Ok(value))?;
    let stored = fields.to_mut();
    for name in &computed {
        if let Some(value) = row.remove(name) {
            stored.insert(name.clone(), value);
        }
    }
    Ok(computed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nodedb::CollectionMeta;
    use crate::query::document_ops::field_rules::{FieldScope, apply_field_rules};

    fn rules(fields: &[(&str, &str)]) -> SchemalessFieldRules {
        let meta = CollectionMeta {
            name: "c".into(),
            collection_type: "document".into(),
            created_at_ms: 0,
            fields: fields
                .iter()
                .map(|(name, type_text)| (name.to_string(), type_text.to_string()))
                .collect(),
            config_json: None,
            descriptor_json: None,
            bitemporal: false,
            crdt: false,
        };
        SchemalessFieldRules::compile(Some(&meta)).expect("compile")
    }

    fn row(fields: &[(&str, Value)]) -> HashMap<String, Value> {
        fields
            .iter()
            .map(|(name, value)| (name.to_string(), value.clone()))
            .collect()
    }

    fn crs() -> CrsContext<'static> {
        CrsContext::builtin_only()
    }

    fn is_generated_refusal(error: &LiteError, column: &str) -> bool {
        matches!(
            error,
            LiteError::ConstraintViolation { collection, constraint, detail }
                if collection == "c"
                    && constraint == GENERATED_ALWAYS
                    && detail.contains(&format!("'{column}'"))
        )
    }

    /// A whole document computes every generated column.
    #[test]
    fn a_document_computes_its_generated_columns() {
        let rules = rules(&[("n", "INT"), ("twice", "INT GENERATED ALWAYS AS (n * 2)")]);
        let prepared = apply_field_rules(
            &rules,
            None,
            row(&[("n", Value::Integer(3))]),
            FieldScope::Document,
            &crs(),
        )
        .expect("apply");
        assert_eq!(prepared.fields().get("twice"), Some(&Value::Integer(6)));
    }

    /// A supplied or assigned generated column refuses the write before any
    /// expression runs, so the refusal wins over a division by zero.
    #[test]
    fn a_supplied_generated_column_is_refused_first() {
        let rules = rules(&[("n", "INT"), ("q", "INT GENERATED ALWAYS AS (n / 0)")]);
        let error = apply_field_rules(
            &rules,
            None,
            row(&[("n", Value::Integer(1)), ("q", Value::Integer(9))]),
            FieldScope::Document,
            &crs(),
        )
        .expect_err("q is generated");
        assert!(is_generated_refusal(&error, "q"), "{error:?}");

        let assigned = ["n", "q"];
        let error = apply_field_rules(
            &rules,
            Some(&row(&[("n", Value::Integer(1))])),
            row(&[("n", Value::Integer(2)), ("q", Value::Integer(9))]),
            FieldScope::Assigned(&assigned),
            &crs(),
        )
        .expect_err("q is generated");
        assert!(is_generated_refusal(&error, "q"), "{error:?}");
        assert!(
            matches!(&error, LiteError::ConstraintViolation { detail, .. } if detail.contains("UPDATE")),
            "{error:?}"
        );
    }

    /// A generated value is coerced to its declared type after it is
    /// computed: a decimal rounds to its scale, and a value past the width
    /// refuses the write.
    #[test]
    fn a_computed_value_is_coerced_after_evaluation() {
        let rules = rules(&[
            ("d", "DECIMAL(5,2) GENERATED ALWAYS AS (x * 1)"),
            ("s", "SMALLINT GENERATED ALWAYS AS (n * 2)"),
        ]);
        let prepared = apply_field_rules(
            &rules,
            None,
            row(&[
                ("x", Value::Decimal("1.005".parse().expect("decimal"))),
                ("n", Value::Integer(1)),
            ]),
            FieldScope::Document,
            &crs(),
        )
        .expect("apply");
        match prepared.fields().get("d") {
            Some(Value::Decimal(d)) => assert_eq!(d.to_string(), "1.01"),
            other => panic!("d is {other:?}"),
        }

        let error = apply_field_rules(
            &rules,
            None,
            row(&[("x", Value::Integer(1)), ("n", Value::Integer(20000))]),
            FieldScope::Document,
            &crs(),
        )
        .expect_err("40000 is past SMALLINT");
        assert!(
            matches!(error, LiteError::NumericValueOutOfRange { .. }),
            "{error:?}"
        );
    }

    /// An assignment recomputes each generated column that reads an
    /// assigned field, over the prior row, and adds it to the write. A
    /// generated column that reads no assigned field stays out of it.
    #[test]
    fn an_assignment_recomputes_the_columns_reading_it() {
        let rules = rules(&[
            ("n", "INT"),
            ("twice", "INT GENERATED ALWAYS AS (n * 2)"),
            ("quad", "INT GENERATED ALWAYS AS (twice * 2)"),
            ("sum", "INT GENERATED ALWAYS AS (n + m)"),
            ("other", "INT GENERATED ALWAYS AS (m + 1)"),
        ]);
        let prior = row(&[
            ("n", Value::Integer(1)),
            ("m", Value::Integer(10)),
            ("twice", Value::Integer(2)),
            ("quad", Value::Integer(4)),
            ("sum", Value::Integer(11)),
            ("other", Value::Integer(11)),
        ]);
        let assigned = ["n"];
        let prepared = apply_field_rules(
            &rules,
            Some(&prior),
            row(&[("n", Value::Integer(5))]),
            FieldScope::Assigned(&assigned),
            &crs(),
        )
        .expect("apply");
        let fields = prepared.fields();
        assert_eq!(fields.get("n"), Some(&Value::Integer(5)));
        assert_eq!(fields.get("twice"), Some(&Value::Integer(10)));
        assert_eq!(fields.get("quad"), Some(&Value::Integer(20)));
        assert_eq!(fields.get("sum"), Some(&Value::Integer(15)));
        assert!(!fields.contains_key("other"), "{fields:?}");
        assert!(!fields.contains_key("m"), "{fields:?}");
    }

    /// An assignment that no generated column reads computes nothing.
    #[test]
    fn an_assignment_no_column_reads_computes_nothing() {
        let rules = rules(&[("n", "INT"), ("twice", "INT GENERATED ALWAYS AS (n * 2)")]);
        let assigned = ["t"];
        let prepared = apply_field_rules(
            &rules,
            Some(&row(&[("n", Value::Integer(1))])),
            row(&[("t", Value::String("x".into()))]),
            FieldScope::Assigned(&assigned),
            &crs(),
        )
        .expect("apply");
        assert_eq!(prepared.fields(), &row(&[("t", Value::String("x".into()))]));
    }

    /// A division by zero in a generated expression fails the write.
    #[test]
    fn a_division_by_zero_fails_the_write() {
        let rules = rules(&[("n", "INT"), ("q", "INT GENERATED ALWAYS AS (n / 0)")]);
        let error = apply_field_rules(
            &rules,
            None,
            row(&[("n", Value::Integer(1))]),
            FieldScope::Document,
            &crs(),
        )
        .expect_err("division by zero");
        assert!(matches!(error, LiteError::DivisionByZero), "{error:?}");
    }

    /// MERGE clauses assigning or inserting a generated column are refused,
    /// while non-generated writes, deletes, do-nothing, and collections
    /// without generated columns succeed.
    #[test]
    fn refuse_merge_generated_checks_update_and_insert_clauses() {
        use nodedb_physical::physical_plan::UpdateValue;
        use nodedb_physical::physical_plan::document::merge_types::MergeClauseKind;

        let clause = |kind, action| MergeClauseOp {
            kind,
            extra_predicate: Vec::new(),
            action,
        };
        let update_clause = |cols: &[&str]| {
            clause(
                MergeClauseKind::Matched,
                MergeActionOp::Update {
                    updates: cols
                        .iter()
                        .map(|name| ((*name).to_string(), UpdateValue::Literal(Vec::new())))
                        .collect(),
                },
            )
        };
        let insert_clause = |cols: &[&str]| {
            clause(
                MergeClauseKind::NotMatched,
                MergeActionOp::Insert {
                    columns: cols.iter().map(|name| (*name).to_string()).collect(),
                    values: vec![UpdateValue::Literal(Vec::new()); cols.len()],
                },
            )
        };

        let with_gen = rules(&[("n", "INT"), ("twice", "INT GENERATED ALWAYS AS (n * 2)")]);

        let err = with_gen
            .refuse_merge_generated(&[
                clause(MergeClauseKind::NotMatchedBySource, MergeActionOp::Delete),
                update_clause(&["n", "twice"]),
            ])
            .expect_err("update assigning generated column");
        assert!(is_generated_refusal(&err, "twice"), "{err:?}");
        assert!(
            matches!(&err, LiteError::ConstraintViolation { detail, .. } if detail.contains("UPDATE")),
            "{err:?}"
        );

        let err = with_gen
            .refuse_merge_generated(&[
                clause(MergeClauseKind::Matched, MergeActionOp::DoNothing),
                insert_clause(&["n", "twice"]),
            ])
            .expect_err("insert supplying generated column");
        assert!(is_generated_refusal(&err, "twice"), "{err:?}");
        assert!(
            matches!(&err, LiteError::ConstraintViolation { detail, .. } if detail.contains("insert")),
            "{err:?}"
        );

        with_gen
            .refuse_merge_generated(&[
                update_clause(&["n"]),
                insert_clause(&["n"]),
                clause(MergeClauseKind::NotMatchedBySource, MergeActionOp::Delete),
                clause(MergeClauseKind::Matched, MergeActionOp::DoNothing),
            ])
            .expect("non-generated merge clauses succeed");

        let plain = rules(&[("n", "INT"), ("twice", "INT")]);
        plain
            .refuse_merge_generated(&[update_clause(&["twice"]), insert_clause(&["twice"])])
            .expect("collection without generated columns ignores check");
    }
}
