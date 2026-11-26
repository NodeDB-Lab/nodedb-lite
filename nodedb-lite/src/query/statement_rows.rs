//! Immutable lexical row bindings and explicit result shape for one statement.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use nodedb_sql::types::{EngineType, Projection, SqlPlan};
use nodedb_types::Value;
use nodedb_types::result::QueryResult;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::txn::block::TxnBlock;

#[derive(Clone, Default)]
pub(crate) struct StatementRows(Option<Arc<Binding>>);

struct Binding {
    name: String,
    result: Arc<QueryResult>,
    parent: StatementRows,
}

impl StatementRows {
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    pub(crate) fn bind(&self, name: String, result: QueryResult) -> Self {
        Self(Some(Arc::new(Binding {
            name,
            result: Arc::new(result),
            parent: self.clone(),
        })))
    }

    pub(crate) fn get(&self, name: &str) -> Option<Arc<QueryResult>> {
        let mut current = self.0.as_ref();
        while let Some(binding) = current {
            if binding.name == name {
                return Some(Arc::clone(&binding.result));
            }
            current = binding.parent.0.as_ref();
        }
        None
    }
}

#[derive(Clone, Default)]
pub(crate) struct ExecutionContext<'a> {
    pub(crate) permit: Option<&'a TextMutationPermit>,
    pub(crate) rows: StatementRows,
    /// The transaction block the statement runs in. Its reads merge the
    /// block's own writes over published rows. `None` outside a block.
    pub(crate) txn: Option<&'a TxnBlock>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RowShape {
    Relational,
    NativeDocumentEnvelope,
}

impl RowShape {
    pub(crate) fn from_engine(engine: EngineType) -> Self {
        if engine == EngineType::DocumentSchemaless {
            Self::NativeDocumentEnvelope
        } else {
            Self::Relational
        }
    }

    pub(crate) fn projected(self, projection: &[Projection]) -> Self {
        if projection.is_empty()
            || projection
                .iter()
                .all(|item| matches!(item, Projection::Star | Projection::QualifiedStar(_)))
        {
            self
        } else {
            Self::Relational
        }
    }

    pub(crate) fn for_plan(plan: &SqlPlan) -> Self {
        match plan {
            // A window reads each row's fields, so the scan opens its rows.
            SqlPlan::Scan {
                window_functions, ..
            } if !window_functions.is_empty() => Self::Relational,
            SqlPlan::Scan {
                engine, projection, ..
            }
            | SqlPlan::PointGet {
                engine, projection, ..
            } => Self::from_engine(*engine).projected(projection),
            SqlPlan::DocumentIndexLookup(plan) if !plan.window_functions.is_empty() => {
                Self::Relational
            }
            SqlPlan::DocumentIndexLookup(plan) => {
                Self::from_engine(plan.engine).projected(&plan.projection)
            }
            _ => Self::Relational,
        }
    }

    pub(crate) fn row_value(self, columns: &[String], row: &[Value]) -> Result<Value, LiteError> {
        match self {
            Self::Relational => Ok(Value::Object(
                columns.iter().cloned().zip(row.iter().cloned()).collect(),
            )),
            Self::NativeDocumentEnvelope => {
                let Some(Value::Bytes(payload)) = row.get(1) else {
                    return Err(LiteError::Serialization {
                        detail:
                            "native document envelope requires MessagePack bytes in payload slot 1"
                                .into(),
                    });
                };
                let fields = crate::nodedb::convert::decode_document_fields(payload)?;
                let mut values: HashMap<_, _> = columns
                    .iter()
                    .zip(row)
                    .enumerate()
                    .filter(|(index, _)| *index != 1)
                    .map(|(_, (column, value))| (column.clone(), value.clone()))
                    .collect();
                for (field, value) in fields {
                    values.entry(field).or_insert(value);
                }
                Ok(Value::Object(values))
            }
        }
    }
}

pub(crate) struct StatementResult {
    pub(crate) result: QueryResult,
    pub(crate) shape: RowShape,
}

impl StatementResult {
    pub(crate) fn relational(self) -> Result<QueryResult, LiteError> {
        if self.shape == RowShape::Relational {
            return Ok(self.result);
        }
        let mut columns = BTreeSet::new();
        let mut maps: Vec<HashMap<String, Value>> = Vec::with_capacity(self.result.rows.len());
        for row in self.result.rows {
            if let Value::Object(map) = self.shape.row_value(&self.result.columns, &row)? {
                for column in map.keys() {
                    if !columns.contains(column) {
                        columns.insert(column.clone());
                    }
                }
                maps.push(map);
            }
        }
        if maps.is_empty() {
            columns.extend(
                self.result
                    .columns
                    .into_iter()
                    .enumerate()
                    .filter(|(index, _)| *index != 1)
                    .map(|(_, column)| column),
            );
        }
        let columns: Vec<_> = columns.into_iter().collect();
        let rows = maps
            .into_iter()
            .map(|mut map| {
                columns
                    .iter()
                    .map(|column| map.remove(column).unwrap_or(Value::Null))
                    .collect()
            })
            .collect();
        Ok(QueryResult {
            columns,
            rows,
            rows_affected: self.result.rows_affected,
            command: self.result.command,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_document_envelope_rejects_invalid_or_non_object_payloads() {
        for payload in [
            vec![0xc1],
            nodedb_types::json_msgpack::value_to_msgpack(&Value::Integer(9))
                .expect("native scalar"),
        ] {
            let result = StatementResult {
                result: QueryResult {
                    columns: vec!["id".into(), "data".into()],
                    rows: vec![vec![Value::String("a".into()), Value::Bytes(payload)]],
                    rows_affected: 0,
                    command: None,
                },
                shape: RowShape::NativeDocumentEnvelope,
            }
            .relational();
            assert!(matches!(result, Err(LiteError::Serialization { .. })));
        }
    }

    #[test]
    fn native_document_envelope_keeps_metadata_beside_public_fields() {
        let payload = nodedb_types::json_msgpack::value_to_msgpack(&Value::Object(HashMap::from(
            [("label".into(), Value::String("retained".into()))],
        )))
        .expect("native object");
        let result = StatementResult {
            result: QueryResult {
                columns: vec!["id".into(), "data".into(), "score".into()],
                rows: vec![vec![
                    Value::String("a".into()),
                    Value::Bytes(payload),
                    Value::Float(0.75),
                ]],
                rows_affected: 0,
                command: None,
            },
            shape: RowShape::NativeDocumentEnvelope,
        }
        .relational()
        .expect("public native rows");
        assert_eq!(result.columns, ["id", "label", "score"]);
        assert_eq!(
            result.rows,
            vec![vec![
                Value::String("a".into()),
                Value::String("retained".into()),
                Value::Float(0.75)
            ]]
        );
    }

    #[tokio::test]
    async fn cancelled_future_releases_its_statement_scope() {
        let scope = StatementRows::default().bind(
            "c".into(),
            QueryResult {
                columns: vec!["value".into()],
                rows: vec![vec![Value::Integer(1)]],
                rows_affected: 0,
                command: None,
            },
        );
        let bound = scope.get("c").expect("binding");
        let weak = Arc::downgrade(&bound);
        drop(bound);
        let context = ExecutionContext {
            rows: scope,
            ..ExecutionContext::default()
        };
        let (started, ready) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let context = context;
            let _ = started.send(());
            std::future::pending::<()>().await;
            drop(context);
        });
        ready.await.expect("context entered future");
        assert!(weak.upgrade().is_some());
        task.abort();
        assert!(task.await.expect_err("cancelled task").is_cancelled());
        assert!(weak.upgrade().is_none());
    }
}
