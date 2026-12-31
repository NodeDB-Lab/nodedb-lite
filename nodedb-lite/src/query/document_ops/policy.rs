// SPDX-License-Identifier: Apache-2.0

//! Compiled write policies over materialized document rows.

use nodedb_crs::CrsContext;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::{RlsWriteCheck, Value, WriteGateDecision};

use crate::error::LiteError;

/// One statement's authenticated, already-bound write predicate.
pub(crate) struct DocumentWritePolicy {
    collection: String,
    filters: Option<Vec<ScanFilter>>,
}

impl DocumentWritePolicy {
    pub(crate) fn compile(collection: &str, check: &RlsWriteCheck) -> Result<Self, LiteError> {
        let filters = match check.decision() {
            WriteGateDecision::AdmitAll => None,
            WriteGateDecision::Evaluate(bytes) => Some(
                zerompk::from_msgpack(bytes).map_err(|error| LiteError::AuthorizationDenied {
                    resource: format!(
                        "RLS write policy on '{collection}' has an invalid compiled predicate: {error}"
                    ),
                })?,
            ),
            WriteGateDecision::DenyNotInjected => {
                return Err(LiteError::AuthorizationDenied {
                    resource: format!(
                        "write plan for '{collection}' reached execution before authenticated RLS injection"
                    ),
                });
            }
        };
        Ok(Self {
            collection: collection.to_owned(),
            filters,
        })
    }

    pub(crate) fn admit(&self, row: &Value, crs: &CrsContext<'_>) -> Result<(), LiteError> {
        let Some(filters) = &self.filters else {
            return Ok(());
        };
        let accepted = ScanFilter::all_match_value(filters, row, crs).map_err(|error| {
            LiteError::AuthorizationDenied {
                resource: format!(
                    "RLS write policy on '{}' cannot evaluate the stored row: {error}",
                    self.collection
                ),
            }
        })?;
        if accepted {
            Ok(())
        } else {
            Err(LiteError::AuthorizationDenied {
                resource: format!(
                    "RLS write policy on '{}' rejected the stored row",
                    self.collection
                ),
            })
        }
    }
}

/// Pair of compiled `INSERT` and `UPDATE` policies for write statements that
/// can either create a new row or overwrite an existing one.
#[cfg(feature = "sql")]
pub(crate) struct RowWritePolicies {
    insert: DocumentWritePolicy,
    update: DocumentWritePolicy,
}

#[cfg(feature = "sql")]
impl RowWritePolicies {
    pub(crate) fn compile<S: crate::storage::engine::StorageEngine>(
        engine: &crate::query::engine::LiteQueryEngine<S>,
        collection: &str,
    ) -> Result<Self, LiteError> {
        let insert_check = engine.rls_write_check(collection, crate::auth::RlsOp::Insert)?;
        let update_check = engine.rls_write_check(collection, crate::auth::RlsOp::Update)?;
        Ok(Self {
            insert: DocumentWritePolicy::compile(collection, &insert_check)?,
            update: DocumentWritePolicy::compile(collection, &update_check)?,
        })
    }

    pub(crate) fn admit_write(
        &self,
        prior: Option<&Value>,
        after: &Value,
        crs: &CrsContext<'_>,
    ) -> Result<(), LiteError> {
        match prior {
            Some(before) => {
                self.update.admit(before, crs)?;
                self.update.admit(after, crs)
            }
            None => self.insert.admit(after, crs),
        }
    }
}

/// The plain-document read projection retains stored keys and supplies the
/// document identity under `identity_column` when the body omits it.
pub(crate) fn native_public_row(
    id: &str,
    row: &loro::LoroValue,
    identity_column: &str,
) -> Result<Value, LiteError> {
    let Value::Object(mut fields) = crate::nodedb::convert::loro_value_to_value(row)? else {
        return Err(LiteError::Corrupted {
            detail: format!("native document '{id}' is not an object"),
        });
    };
    fields
        .entry(identity_column.to_owned())
        .or_insert_with(|| Value::String(id.to_owned()));
    Ok(Value::Object(fields))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use nodedb_query::scan_filter::FilterOp;

    use super::*;

    fn check() -> RlsWriteCheck {
        RlsWriteCheck::Predicate(
            zerompk::to_msgpack_vec(&vec![ScanFilter {
                field: "owner".into(),
                op: FilterOp::Eq,
                value: Value::String("bound-principal".into()),
                clauses: Vec::new(),
                expr: None,
            }])
            .expect("compiled predicate"),
        )
    }

    #[test]
    fn compiled_predicates_evaluate_typed_rows_without_inventing_auth_fields() {
        let policy = DocumentWritePolicy::compile("docs", &check()).expect("policy");
        let crs = CrsContext::builtin_only();
        for (owner, allowed) in [("bound-principal", true), ("other", false)] {
            let row = Value::Object(HashMap::from([(
                "owner".into(),
                Value::String(owner.into()),
            )]));
            assert_eq!(policy.admit(&row, &crs).is_ok(), allowed);
        }
        assert!(policy.admit(&Value::Object(HashMap::new()), &crs).is_err());
    }

    #[test]
    fn missing_or_malformed_compiled_policy_never_admits_a_row() {
        for check in [
            RlsWriteCheck::PendingInjection,
            RlsWriteCheck::Predicate(Vec::new()),
            RlsWriteCheck::Predicate(vec![0xc1]),
        ] {
            assert!(matches!(
                DocumentWritePolicy::compile("docs", &check),
                Err(LiteError::AuthorizationDenied { .. })
            ));
        }
    }

    #[test]
    fn public_identity_projection_preserves_stored_typed_ids() {
        for (fields, expected) in [
            (HashMap::new(), Value::String("key".into())),
            (
                HashMap::from([("id".into(), loro::LoroValue::I64(42))]),
                Value::Integer(42),
            ),
        ] {
            let Value::Object(projected) =
                native_public_row("key", &loro::LoroValue::Map(fields.into()), "id")
                    .expect("public row")
            else {
                panic!("public document is an object");
            };
            assert_eq!(projected.get("id"), Some(&expected));
        }

        let custom = native_public_row(
            "p1",
            &loro::LoroValue::Map(HashMap::from([("qty".into(), loro::LoroValue::I64(3))]).into()),
            "sku",
        )
        .expect("custom row");
        let Value::Object(custom) = custom else {
            panic!("custom document is an object");
        };
        assert_eq!(custom.get("sku"), Some(&Value::String("p1".into())));
        assert!(!custom.contains_key("id"));
    }
}

#[cfg(all(test, feature = "sql", feature = "columnar"))]
#[path = "policy_rls_tests.rs"]
mod policy_rls_tests;
