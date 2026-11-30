// SPDX-License-Identifier: Apache-2.0

//! The one entry every schemaless document write passes through.
//!
//! A write hands its field set to [`apply_field_rules`] and stores the
//! [`PreparedFields`] it returns. The conversion into Loro fields takes
//! only a [`PreparedFields`], so a write path cannot store a field set the
//! rules never saw. A path that stores state another writer already
//! judged, such as a remote row or a vector sidecar, names that with
//! [`PreparedFields::derived`].

use std::borrow::Cow;
use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_types::Value;

use crate::error::LiteError;
use crate::query::declared_value::coerce_declared_value;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::generated::compute_generated;
use super::rules::SchemalessFieldRules;

/// Which fields of a write the rules judge.
#[derive(Debug, Clone, Copy)]
pub(crate) enum FieldScope<'a> {
    /// A whole document: an INSERT, a PUT or an UPSERT body. Every declared
    /// field the write carries is judged.
    Document,
    /// The assignments of an UPDATE or an UPSERT conflict branch. Only the
    /// assigned names are judged, with each generated column that reads one
    /// of them.
    Assigned(&'a [&'a str]),
}

/// A field set the rules judged, ready to store.
///
/// Only [`apply_field_rules`], [`apply_field_rules_ref`],
/// [`PreparedFields::derived`] and [`PreparedFields::derived_ref`] build
/// one.
#[derive(Debug, Clone)]
pub(crate) struct PreparedFields<'a> {
    fields: Cow<'a, HashMap<String, Value>>,
}

impl PreparedFields<'static> {
    /// `fields`, stored as given. The caller states that another writer
    /// already judged them.
    pub(crate) fn derived(fields: HashMap<String, Value>) -> Self {
        Self {
            fields: Cow::Owned(fields),
        }
    }
}

impl<'a> PreparedFields<'a> {
    /// [`PreparedFields::derived`] for a borrowed field set.
    pub(crate) fn derived_ref(fields: &'a HashMap<String, Value>) -> Self {
        Self {
            fields: Cow::Borrowed(fields),
        }
    }

    /// The fields to store.
    pub(crate) fn fields(&self) -> &HashMap<String, Value> {
        &self.fields
    }
}

/// Judge the field set `incoming` of one write by `rules`.
///
/// `prior` is the row the write merges onto, when the caller holds it. The
/// generated columns read it.
///
/// The rules run in this order:
///
/// 1. A generated column the write supplies or assigns refuses the write
///    with `428C9`.
/// 2. The generated columns compute over `prior` with `incoming` applied.
///    A whole document computes every one. An assignment computes each one
///    that reads an assigned field and adds it to the write. An expression
///    error fails the write.
/// 3. Each declared integer, float or decimal field in scope is re-typed
///    and checked against its declared width, the computed columns
///    included. A value past the width fails with `22003`, and a value of
///    the wrong kind with `42804`.
///
/// Every other field is stored as given.
pub(crate) fn apply_field_rules(
    rules: &SchemalessFieldRules,
    prior: Option<&HashMap<String, Value>>,
    incoming: HashMap<String, Value>,
    scope: FieldScope<'_>,
    crs: &CrsContext<'_>,
) -> Result<PreparedFields<'static>, LiteError> {
    judge(rules, prior, Cow::Owned(incoming), scope, crs)
}

/// [`apply_field_rules`] for a borrowed field set. The fields are copied
/// only when a rule re-types or computes one of them.
pub(crate) fn apply_field_rules_ref<'a>(
    rules: &SchemalessFieldRules,
    prior: Option<&HashMap<String, Value>>,
    incoming: &'a HashMap<String, Value>,
    scope: FieldScope<'_>,
    crs: &CrsContext<'_>,
) -> Result<PreparedFields<'a>, LiteError> {
    judge(rules, prior, Cow::Borrowed(incoming), scope, crs)
}

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Judge the whole document `fields` of a write to `collection` by the
    /// collection's rules and return newly inferred field names.
    pub(crate) async fn prepare_document(
        &self,
        collection: &str,
        fields: HashMap<String, Value>,
    ) -> Result<(PreparedFields<'static>, Vec<String>), LiteError> {
        let rules = self.field_rules(collection).await?;
        let prepared = apply_field_rules(
            &rules,
            None,
            fields,
            FieldScope::Document,
            &self.crs_context(),
        )?;
        let inferred = super::infer::new_inferred_names(&rules, &prepared);
        Ok((prepared, inferred))
    }

    /// [`Self::prepare_document`] for a borrowed field set.
    pub(crate) async fn prepare_document_ref<'a>(
        &self,
        collection: &str,
        fields: &'a HashMap<String, Value>,
    ) -> Result<(PreparedFields<'a>, Vec<String>), LiteError> {
        let rules = self.field_rules(collection).await?;
        let prepared = apply_field_rules_ref(
            &rules,
            None,
            fields,
            FieldScope::Document,
            &self.crs_context(),
        )?;
        let inferred = super::infer::new_inferred_names(&rules, &prepared);
        Ok((prepared, inferred))
    }
}

fn judge<'a>(
    rules: &SchemalessFieldRules,
    prior: Option<&HashMap<String, Value>>,
    mut fields: Cow<'a, HashMap<String, Value>>,
    scope: FieldScope<'_>,
    crs: &CrsContext<'_>,
) -> Result<PreparedFields<'a>, LiteError> {
    let assigned = match scope {
        FieldScope::Document => {
            rules.refuse_supplied_generated(fields.keys().map(String::as_str))?;
            None
        }
        FieldScope::Assigned(names) => {
            rules.refuse_assigned_generated(names.iter().copied())?;
            Some(names)
        }
    };
    let computed = compute_generated(rules, prior, &mut fields, assigned, crs)?;
    for field in &rules.declared {
        let name = &field.column.name;
        let in_scope =
            assigned.is_none_or(|names| names.contains(&name.as_str())) || computed.contains(name);
        if !in_scope {
            continue;
        }
        let Some(given) = fields.get(name) else {
            continue;
        };
        let stored = coerce_declared_value(&field.info, &field.column.column_type, given.clone())?;
        if let Some(slot) = fields.to_mut().get_mut(name) {
            *slot = stored;
        }
    }
    if rules.has_type_guards() {
        let (merged, injected) = if rules.crdt() {
            (
                super::typeguard::build_merged_view(prior, &fields),
                Vec::new(),
            )
        } else {
            super::typeguard::inject_type_guards(
                &rules.collection,
                &rules.type_guards,
                prior,
                &mut fields,
                crs,
            )?
        };
        super::typeguard::check_type_guards(
            &rules.collection,
            &rules.type_guards,
            &merged,
            scope,
            &injected,
            &computed,
            crs,
        )?;
    }
    Ok(PreparedFields { fields })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nodedb::CollectionMeta;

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
            descriptor_version: 1,
            type_guards: Vec::new(),
        };
        SchemalessFieldRules::compile(Some(&meta)).expect("compile")
    }

    fn crs() -> CrsContext<'static> {
        CrsContext::builtin_only()
    }

    fn decimal(text: &str) -> Value {
        Value::Decimal(text.parse().expect("decimal"))
    }

    fn row(fields: &[(&str, Value)]) -> HashMap<String, Value> {
        fields
            .iter()
            .map(|(name, value)| (name.to_string(), value.clone()))
            .collect()
    }

    fn text(value: Option<&Value>) -> String {
        match value {
            Some(Value::Decimal(d)) => d.to_string(),
            other => format!("{other:?}"),
        }
    }

    /// A document write re-types every declared field it carries and stores
    /// every other field as given.
    #[test]
    fn a_document_write_retypes_its_declared_fields() {
        let rules = rules(&[
            ("id", "TEXT PRIMARY KEY"),
            ("d", "DECIMAL(5,2)"),
            ("r", "REAL"),
        ]);
        let prepared = apply_field_rules(
            &rules,
            None,
            row(&[
                ("id", Value::String("a".into())),
                ("d", decimal("1.005")),
                ("r", Value::Integer(2)),
                ("extra", decimal("9.999")),
            ]),
            FieldScope::Document,
            &crs(),
        )
        .expect("apply");
        let fields = prepared.fields();
        assert_eq!(text(fields.get("d")), "1.01");
        assert_eq!(fields.get("r"), Some(&Value::Float(2.0)));
        assert_eq!(text(fields.get("extra")), "9.999");
        assert_eq!(fields.get("id"), Some(&Value::String("a".into())));
    }

    /// A value past the declared width refuses the write.
    #[test]
    fn a_value_past_its_width_refuses_the_write() {
        let rules = rules(&[("d", "DECIMAL(5,2)"), ("n", "INT2")]);
        for (field, value) in [("d", decimal("123456.789")), ("n", Value::Integer(40001))] {
            let error = apply_field_rules(
                &rules,
                None,
                row(&[(field, value)]),
                FieldScope::Document,
                &crs(),
            )
            .expect_err("past the width");
            assert!(
                matches!(error, LiteError::NumericValueOutOfRange { .. }),
                "{field}: {error:?}"
            );
        }
    }

    /// An assignment judges only the assigned names.
    #[test]
    fn an_assignment_judges_only_its_names() {
        let rules = rules(&[("d", "DECIMAL(5,2)"), ("n", "INT2")]);
        let assigned = ["d"];
        let prepared = apply_field_rules(
            &rules,
            None,
            row(&[("d", decimal("2.675")), ("n", Value::Integer(40001))]),
            FieldScope::Assigned(&assigned),
            &crs(),
        )
        .expect("apply");
        assert_eq!(text(prepared.fields().get("d")), "2.68");
        assert_eq!(prepared.fields().get("n"), Some(&Value::Integer(40001)));
    }

    /// A derived field set is stored as given.
    #[test]
    fn a_derived_write_is_stored_as_given() {
        let given = row(&[("n", Value::Integer(40001))]);
        assert_eq!(PreparedFields::derived(given.clone()).fields(), &given);
        assert_eq!(PreparedFields::derived_ref(&given).fields(), &given);
    }

    /// A borrowed field set is copied only when a rule re-types a field.
    #[test]
    fn a_borrowed_write_copies_only_when_retyped() {
        let rules = rules(&[("d", "DECIMAL(5,2)")]);
        let untouched = row(&[("t", Value::String("x".into()))]);
        let prepared =
            apply_field_rules_ref(&rules, None, &untouched, FieldScope::Document, &crs())
                .expect("apply");
        assert!(matches!(prepared.fields, Cow::Borrowed(_)));

        let retyped = row(&[("d", Value::Integer(1))]);
        let prepared = apply_field_rules_ref(&rules, None, &retyped, FieldScope::Document, &crs())
            .expect("apply");
        assert!(matches!(prepared.fields, Cow::Owned(_)));
        assert_eq!(text(prepared.fields().get("d")), "1.00");
        assert_eq!(retyped.get("d"), Some(&Value::Integer(1)));
    }

    /// A collection with no declared column stores every write as given.
    #[test]
    fn empty_rules_store_every_write_as_given() {
        let given = row(&[("n", Value::Bool(true)), ("d", Value::String("x".into()))]);
        let prepared = apply_field_rules(
            &SchemalessFieldRules::empty(),
            None,
            given.clone(),
            FieldScope::Document,
            &crs(),
        )
        .expect("apply");
        assert_eq!(prepared.fields(), &given);
    }
}
