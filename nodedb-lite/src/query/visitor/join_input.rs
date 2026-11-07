//! Qualified public row maps and key resolution for SQL joins.

use std::collections::{HashMap, HashSet};

use crate::query::statement_rows::RowShape;
use nodedb_sql::types::SqlPlan;
use nodedb_types::Value;
use nodedb_types::result::QueryResult;

use crate::error::LiteError;

pub(super) struct JoinInput {
    rows: Vec<HashMap<String, Value>>,
    fields: HashSet<String>,
    qualifier: Option<String>,
}

impl JoinInput {
    pub(super) fn new(
        plan: &SqlPlan,
        result: QueryResult,
        shape: RowShape,
    ) -> Result<Self, LiteError> {
        fn qualifier(plan: &SqlPlan) -> Option<String> {
            match plan {
                SqlPlan::Scan {
                    collection, alias, ..
                }
                | SqlPlan::PointGet {
                    collection, alias, ..
                } => Some(alias.as_deref().unwrap_or(collection).to_string()),
                SqlPlan::Cte(plan) => qualifier(&plan.outer),
                SqlPlan::Subquery { input, .. } => qualifier(input),
                _ => None,
            }
        }
        let qualifier = qualifier(plan);
        let document_envelope = shape != RowShape::Relational;
        let mut rows = Vec::with_capacity(result.rows.len());
        let mut fields = HashSet::new();
        for row in result.rows {
            let values = if document_envelope {
                let Value::Object(values) = shape.row_value(&result.columns, &row)? else {
                    return Err(LiteError::Serialization {
                        detail: "JOIN input does not contain a row object".into(),
                    });
                };
                values
            } else {
                result.columns.iter().cloned().zip(row).collect()
            };
            let mapped = match &qualifier {
                Some(qualifier) => values
                    .into_iter()
                    .map(|(field, value)| (format!("{qualifier}.{field}"), value))
                    .collect(),
                None => values,
            };
            for field in mapped.keys() {
                if !fields.contains(field) {
                    fields.insert(field.clone());
                }
            }
            rows.push(mapped);
        }
        Ok(Self {
            rows,
            fields,
            qualifier,
        })
    }

    pub(super) fn resolve_key(&self, key: &str, side: &str) -> Result<String, LiteError> {
        if self.fields.contains(key) {
            return Ok(key.to_string());
        }
        if !key.contains('.') {
            let mut candidates = self.fields.iter().filter(|field| {
                field
                    .rsplit_once('.')
                    .is_some_and(|(_, column)| column == key)
            });
            if let Some(field) = candidates.next() {
                if candidates.next().is_some() {
                    return Err(LiteError::BadRequest {
                        detail: format!(
                            "JOIN {side} key '{key}' matches multiple input columns. Qualify the key"
                        ),
                    });
                }
                return Ok(field.clone());
            }
        }
        // An empty schemaless input has no observed field schema.
        if self.rows.is_empty() {
            return Ok(match &self.qualifier {
                Some(qualifier) if !key.contains('.') => format!("{qualifier}.{key}"),
                _ => key.to_string(),
            });
        }
        Err(LiteError::BadRequest {
            detail: format!(
                "JOIN {side} key '{key}' is absent from the input. Select an existing input column"
            ),
        })
    }

    pub(super) fn encode(&self) -> Result<Vec<u8>, LiteError> {
        zerompk::to_msgpack_vec(&self.rows).map_err(|error| LiteError::Serialization {
            detail: format!("encode JOIN input rows: {error}"),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_sql::types::EngineType;

    fn input(fields: &[&str]) -> JoinInput {
        JoinInput {
            rows: vec![
                fields
                    .iter()
                    .map(|field| ((*field).into(), Value::Integer(1)))
                    .collect(),
            ],
            fields: fields.iter().map(|field| (*field).into()).collect(),
            qualifier: None,
        }
    }

    #[test]
    fn bare_join_keys_require_one_matching_suffix() {
        assert_eq!(
            input(&["left.tenant"])
                .resolve_key("tenant", "left")
                .expect("key"),
            "left.tenant"
        );
        assert!(matches!(
            input(&["a.tenant", "b.tenant"]).resolve_key("tenant", "left"),
            Err(LiteError::BadRequest { .. })
        ));
        assert!(matches!(
            input(&["left.value"]).resolve_key("tenant", "left"),
            Err(LiteError::BadRequest { .. })
        ));
    }

    #[test]
    fn exact_join_key_precedes_suffix_candidates() {
        assert_eq!(
            input(&["tenant", "other.tenant"])
                .resolve_key("tenant", "left")
                .expect("key"),
            "tenant"
        );
    }

    #[test]
    fn typed_join_fields_named_document_and_data_remain_literal_values() {
        let document = Value::String("{\"tenant\":999,\"nested\":\"text\"}".into());
        let data = Value::Bytes(
            zerompk::to_msgpack_vec(&Value::Object(HashMap::from([
                ("tenant".into(), Value::Integer(999)),
                ("nested".into(), Value::String("binary".into())),
            ])))
            .expect("MessagePack field"),
        );
        for engine in [
            EngineType::Columnar,
            EngineType::Timeseries,
            EngineType::DocumentStrict,
        ] {
            let plan = SqlPlan::Scan {
                collection: "typed_rows".into(),
                alias: Some("typed".into()),
                engine,
                filters: Vec::new(),
                projection: Vec::new(),
                sort_keys: Vec::new(),
                limit: None,
                offset: 0,
                distinct: false,
                window_functions: Vec::new(),
                temporal: nodedb_sql::temporal::TemporalScope::default(),
            };
            let input = JoinInput::new(
                &plan,
                QueryResult {
                    columns: vec!["tenant".into(), "document".into(), "data".into()],
                    rows: vec![vec![Value::Integer(1), document.clone(), data.clone()]],
                    rows_affected: 0,
                    command: None,
                },
                RowShape::Relational,
            )
            .expect("typed input");
            assert_eq!(input.rows[0].len(), 3);
            assert_eq!(input.rows[0].get("typed.tenant"), Some(&Value::Integer(1)));
            assert_eq!(input.rows[0].get("typed.document"), Some(&document));
            assert_eq!(input.rows[0].get("typed.data"), Some(&data));
            assert!(!input.rows[0].contains_key("typed.nested"));
        }
    }

    #[tokio::test]
    async fn using_resolves_each_typed_input_qualifier() {
        let engine = crate::query::engine::test_engine().await;
        for sql in [
            "CREATE COLLECTION left_rows (tenant BIGINT, value TEXT) WITH storage = 'columnar'",
            "CREATE COLLECTION right_rows (tenant BIGINT, value TEXT) WITH storage = 'columnar'",
            "INSERT INTO left_rows (tenant, value) VALUES (1, 'left'), (2, 'unmatched')",
            "INSERT INTO right_rows (tenant, value) VALUES (1, 'right'), (3, 'unmatched')",
        ] {
            engine.execute_sql(sql).await.expect("seed");
        }
        let result = engine
            .execute_sql(
                "SELECT l.tenant, r.tenant FROM left_rows l JOIN right_rows r USING (tenant)",
            )
            .await
            .expect("USING join");
        assert_eq!(result.columns, ["l.tenant", "r.tenant"]);
        assert_eq!(
            result.rows,
            vec![vec![Value::Integer(1), Value::Integer(1)]]
        );
    }

    #[tokio::test]
    async fn schemaless_join_maps_preserve_dynamic_fields_and_nested_qualifiers() {
        let engine = crate::query::engine::test_engine().await;
        for sql in [
            "CREATE COLLECTION left_docs",
            "CREATE COLLECTION right_docs",
            "CREATE COLLECTION third_docs",
            "CREATE COLLECTION empty_docs",
            "INSERT INTO left_docs (id, tenant) VALUES ('left', 1)",
            "INSERT INTO right_docs (id, tenant) VALUES ('right', 1)",
            "INSERT INTO third_docs (id, tenant) VALUES ('third', 1)",
        ] {
            engine.execute_sql(sql).await.expect("seed");
        }
        let result = engine
            .execute_sql("SELECT l.id, r.id FROM left_docs l JOIN right_docs r USING (tenant)")
            .await
            .expect("dynamic USING join");
        assert_eq!(result.columns, ["l.id", "r.id"]);
        assert_eq!(
            result.rows,
            vec![vec![
                Value::String("left".into()),
                Value::String("right".into())
            ]]
        );
        let nested = engine.execute_sql("SELECT l.id, r.id, t.id FROM left_docs l JOIN right_docs r ON l.tenant = r.tenant JOIN third_docs t ON r.tenant = t.tenant")
            .await.expect("nested qualified join");
        assert_eq!(
            nested.rows,
            vec![vec![
                Value::String("left".into()),
                Value::String("right".into()),
                Value::String("third".into())
            ]]
        );
        let empty = engine
            .execute_sql(
                "SELECT l.id, e.id FROM left_docs l JOIN empty_docs e ON l.tenant = e.tenant",
            )
            .await
            .expect("empty dynamic input");
        assert!(empty.rows.is_empty());
    }
}
