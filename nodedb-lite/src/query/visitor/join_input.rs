//! Qualified public row maps and key resolution for SQL joins.

use std::collections::{HashMap, HashSet};

use crate::query::statement_rows::RowShape;
use nodedb_query::working_field::is_working_field;
use nodedb_sql::types::SqlPlan;
use nodedb_types::Value;
use nodedb_types::result::QueryResult;

use crate::error::LiteError;
use crate::query::query_ops::lateral_columns::InnerColumns;

use super::join_star::{SideStar, is_star_column};
use super::projection::is_star;
use super::side_catalog::Declared;

pub(super) struct JoinInput {
    rows: Vec<HashMap<String, Value>>,
    pub(super) fields: HashSet<String>,
    dynamic_qualifiers: HashSet<String>,
    qualifier: Option<String>,
    /// The stored columns in declared order, as the merged row keys them,
    /// when the side reads a closed collection. `None` for an open side.
    declared: Option<Vec<String>>,
    /// Merged-row keys a star leaves out: declared names whose column reads
    /// another key.
    covered: Vec<String>,
    /// The identity column name when this side came from a native document envelope.
    envelope_identity: Option<String>,
}

impl JoinInput {
    pub(super) fn new(
        plan: &SqlPlan,
        result: QueryResult,
        shape: RowShape,
    ) -> Result<Self, LiteError> {
        let qualifier = super::side_catalog::row_qualifier(plan).map(str::to_string);
        let document_envelope = shape != RowShape::Relational;
        let mut rows = Vec::with_capacity(result.rows.len());
        let mut fields: HashSet<String> = if document_envelope {
            HashSet::new()
        } else {
            result
                .columns
                .iter()
                .map(|field| match &qualifier {
                    Some(qualifier) => format!("{qualifier}.{field}"),
                    None => field.clone(),
                })
                .collect()
        };
        let mut dynamic_qualifiers = HashSet::new();
        collect_dynamic_qualifiers(plan, &mut dynamic_qualifiers);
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
            dynamic_qualifiers,
            qualifier,
            declared: None,
            covered: Vec::new(),
            envelope_identity: None,
        })
    }

    pub(super) fn set_envelope_identity(&mut self, identity: Option<String>) {
        self.envelope_identity = identity;
    }

    pub(super) fn envelope_identity(&self) -> Option<&str> {
        self.envelope_identity.as_deref()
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
        if let Some((qualifier, _)) = key.split_once('.') {
            // A working qualifier names a plan's own side, such as a scalar
            // subquery's value. An empty side holds none of its keys.
            if self.dynamic_qualifiers.contains(qualifier) || is_working_field(qualifier) {
                return Ok(key.to_string());
            }
        } else if let Some(qualifier) = &self.qualifier
            && self.dynamic_qualifiers.contains(qualifier)
        {
            return Ok(format!("{qualifier}.{key}"));
        }
        Err(LiteError::BadRequest {
            detail: format!(
                "JOIN {side} key '{key}' is absent from the input. Select an existing input column"
            ),
        })
    }

    /// Show `columns`' renamed inner fields and evaluated entries on each
    /// row, under the side's qualifier. The stored fields stay, so a join
    /// key outside the list still resolves. An entry evaluates over the
    /// row's own fields.
    pub(super) fn expose(
        &mut self,
        columns: &InnerColumns,
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> Result<(), LiteError> {
        let Some(qualifier) = &self.qualifier else {
            return Ok(());
        };
        let prefix = format!("{qualifier}.");
        for (output, expr) in columns.expressions() {
            let to = format!("{qualifier}.{output}");
            for row in &mut self.rows {
                let fields = row
                    .iter()
                    .filter_map(|(key, value)| {
                        key.strip_prefix(&prefix)
                            .map(|name| (name.to_string(), value.clone()))
                    })
                    .collect();
                let value = expr.eval(&Value::Object(fields), crs)?;
                row.insert(to.clone(), value);
            }
            self.fields.insert(to);
        }
        for (output, field) in columns.renames() {
            let from = format!("{qualifier}.{field}");
            let to = format!("{qualifier}.{output}");
            for row in &mut self.rows {
                if let Some(value) = row.get(&from).cloned() {
                    row.insert(to.clone(), value);
                }
            }
            self.fields.insert(to);
        }
        Ok(())
    }

    /// Record the side's declared columns, which the catalog resolves. A
    /// nested join's keys carry their qualifier already.
    pub(super) fn declare(&mut self, declared: Option<Declared>) {
        let key = |column: String| match &self.qualifier {
            Some(qualifier) if !column.contains('.') => format!("{qualifier}.{column}"),
            Some(_) | None => column,
        };
        let Some(Declared { keys, covered }) = declared else {
            self.declared = None;
            self.covered = Vec::new();
            return;
        };
        let keys = keys.into_iter().map(key).collect();
        let covered = covered.into_iter().map(key).collect();
        self.declared = Some(keys);
        self.covered = covered;
    }

    /// The columns a star over this side lists.
    ///
    /// A side that `shown` narrows to named entries lists them in SELECT-list
    /// order. A closed side lists its declared columns, then every other key
    /// its rows hold. A star beside named entries reads an open side, as
    /// does a collection that accepts undeclared fields.
    pub(super) fn star_columns(&self, shown: Option<&InnerColumns>) -> SideStar {
        let named: Vec<String> = match (shown, &self.qualifier) {
            (Some(columns), Some(qualifier)) => columns
                .outputs()
                .map(|output| format!("{qualifier}.{output}"))
                .collect(),
            (Some(_) | None, _) => Vec::new(),
        };
        if shown.is_some_and(|columns| !columns.keeps_every_field()) && self.qualifier.is_some() {
            return SideStar {
                listed: Some(named),
                unlisted: Vec::new(),
            };
        }
        let listed = if named.is_empty() {
            self.declared.clone()
        } else {
            None
        };
        let mut unlisted: Vec<String> = self
            .fields
            .iter()
            .chain(&named)
            .filter(|field| is_star_column(field) && !self.covered.contains(*field))
            .filter(|field| {
                listed
                    .as_ref()
                    .is_none_or(|listed| !listed.contains(*field))
            })
            .cloned()
            .collect();
        unlisted.sort();
        unlisted.dedup();
        SideStar { listed, unlisted }
    }

    /// The qualified field the merged row holds `source` under, when
    /// `source` names an outer column of the side's SELECT list.
    pub(super) fn outer_source(&self, shown: &InnerColumns, source: &str) -> Option<String> {
        let qualifier = self.qualifier.as_deref()?;
        let output = source.strip_prefix(qualifier)?.strip_prefix('.')?;
        shown
            .outer_sources()
            .find(|(name, _)| *name == output)
            .map(|(_, qualified)| qualified.to_string())
    }

    /// The working keys the side's rows hold, in byte order.
    pub(super) fn working_fields(&self) -> Vec<String> {
        let mut working: Vec<String> = self
            .fields
            .iter()
            .filter(|field| is_working_field(field))
            .cloned()
            .collect();
        working.sort();
        working
    }

    pub(super) fn encode(&self) -> Result<Vec<u8>, LiteError> {
        zerompk::to_msgpack_vec(&self.rows).map_err(|error| LiteError::Serialization {
            detail: format!("encode JOIN input rows: {error}"),
        })
    }
}

fn collect_dynamic_qualifiers(plan: &SqlPlan, names: &mut HashSet<String>) {
    match plan {
        SqlPlan::Scan {
            collection,
            alias,
            engine,
            ..
        }
        | SqlPlan::PointGet {
            collection,
            alias,
            engine,
            ..
        } => {
            if matches!(engine, nodedb_sql::types::EngineType::DocumentSchemaless) {
                names.insert(alias.as_deref().unwrap_or(collection).to_string());
            }
        }
        SqlPlan::Join { left, right, .. } => {
            collect_dynamic_qualifiers(left, names);
            collect_dynamic_qualifiers(right, names);
        }
        // A LATERAL's rows key the outer fields by the outer plan's own
        // qualifiers, and the inner fields by the lateral alias.
        SqlPlan::LateralTopK(plan) => {
            collect_dynamic_qualifiers(&plan.outer, names);
            // The plan names no engine for the inner collection, so an inner
            // side that keeps every stored field holds any key.
            let keeps_every_field =
                plan.inner_projection.is_empty() || plan.inner_projection.iter().any(is_star);
            if keeps_every_field {
                names.insert(plan.lateral_alias.clone());
            }
        }
        SqlPlan::LateralLoop(plan) => {
            collect_dynamic_qualifiers(&plan.outer, names);
            let mut inner = HashSet::new();
            collect_dynamic_qualifiers(&plan.inner, &mut inner);
            if !inner.is_empty() {
                names.insert(plan.lateral_alias.clone());
            }
        }
        SqlPlan::Cte(plan) => collect_dynamic_qualifiers(&plan.outer, names),
        SqlPlan::Subquery { input, .. } => collect_dynamic_qualifiers(input, names),
        // A read of another kind declares its fields, and a non-read names none.
        SqlPlan::DocumentIndexLookup(_)
        | SqlPlan::RangeScan(_)
        | SqlPlan::TimeseriesScan(_)
        | SqlPlan::SpatialScan { .. }
        | SqlPlan::VectorSearch { .. }
        | SqlPlan::MultiVectorSearch { .. }
        | SqlPlan::SparseSearch { .. }
        | SqlPlan::TextSearch(_)
        | SqlPlan::HybridSearch(_)
        | SqlPlan::HybridSearchTriple(_)
        | SqlPlan::RecursiveScan(_)
        | SqlPlan::ConstantResult { .. }
        | SqlPlan::Insert { .. }
        | SqlPlan::KvInsert { .. }
        | SqlPlan::Upsert { .. }
        | SqlPlan::InsertSelect { .. }
        | SqlPlan::Update { .. }
        | SqlPlan::UpdateFrom { .. }
        | SqlPlan::Delete { .. }
        | SqlPlan::Truncate { .. }
        | SqlPlan::Aggregate { .. }
        | SqlPlan::TimeseriesIngest { .. }
        | SqlPlan::Union { .. }
        | SqlPlan::Intersect { .. }
        | SqlPlan::Except { .. }
        | SqlPlan::RecursiveValue { .. }
        | SqlPlan::CreateArray { .. }
        | SqlPlan::DropArray { .. }
        | SqlPlan::AlterArray { .. }
        | SqlPlan::InsertArray { .. }
        | SqlPlan::DeleteArray { .. }
        | SqlPlan::ArraySlice { .. }
        | SqlPlan::ArrayAgg { .. }
        | SqlPlan::ArrayElementwise { .. }
        | SqlPlan::ArrayFlush { .. }
        | SqlPlan::ArrayCompact { .. }
        | SqlPlan::Merge { .. }
        | SqlPlan::VectorPrimaryInsert { .. }
        | SqlPlan::VectorPrimaryDelete { .. }
        | SqlPlan::VectorPrimaryTruncate { .. }
        | SqlPlan::VectorPrimaryUpdate { .. }
        | SqlPlan::CreateIndex { .. }
        | SqlPlan::DropIndex { .. } => {}
    }
}

pub(super) fn resolve_column(
    left: &JoinInput,
    right: &JoinInput,
    key: &str,
) -> Result<String, LiteError> {
    if left.fields.contains(key) && right.fields.contains(key) {
        return Err(LiteError::BadRequest {
            detail: format!("JOIN column '{key}' matches both inputs. Qualify the column"),
        });
    }
    if left.fields.contains(key) || right.fields.contains(key) {
        return Ok(key.into());
    }
    if key.contains('.') {
        return left
            .resolve_key(key, "left")
            .or_else(|_| right.resolve_key(key, "right"));
    }
    let candidates: HashSet<_> = left
        .fields
        .iter()
        .chain(right.fields.iter())
        .filter(|field| {
            field
                .rsplit_once('.')
                .is_some_and(|(_, column)| column == key)
        })
        .collect();
    if candidates.len() == 1
        && let Some(column) = candidates.into_iter().next()
    {
        return Ok(column.clone());
    }
    Err(LiteError::BadRequest {
        detail: format!(
            "JOIN column '{key}' is absent or ambiguous. Qualify an existing input column"
        ),
    })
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
            dynamic_qualifiers: HashSet::new(),
            declared: None,
            covered: Vec::new(),
            envelope_identity: None,
        }
    }

    #[test]
    fn schemaless_point_inputs_allow_missing_fields_only_for_their_qualifier() {
        let plan = SqlPlan::PointGet {
            collection: "documents".into(),
            alias: Some("d".into()),
            engine: EngineType::DocumentSchemaless,
            key_column: "id".into(),
            key_value: nodedb_sql::types_expr::SqlValue::String("one".into()),
            projection: Vec::new(),
        };
        for rows in [Vec::new(), vec![vec![Value::String("one".into())]]] {
            let input = JoinInput::new(
                &plan,
                QueryResult {
                    columns: vec!["id".into()],
                    rows,
                    rows_affected: 0,
                    command: None,
                },
                RowShape::Relational,
            )
            .expect("point input");
            assert_eq!(
                input
                    .resolve_key("d.optional", "left")
                    .expect("optional key"),
                "d.optional"
            );
            assert_eq!(
                input
                    .resolve_key("optional", "left")
                    .expect("optional bare key"),
                "d.optional"
            );
            assert!(input.resolve_key("wrong.optional", "left").is_err());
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
    fn bare_predicate_columns_reject_duplicate_exact_names() {
        assert!(resolve_column(&input(&["value"]), &input(&["value"]), "value").is_err());
        assert_eq!(
            resolve_column(&input(&["value"]), &input(&["r.value"]), "value")
                .expect("exact column"),
            "value"
        );
        assert!(resolve_column(&input(&["l.value"]), &input(&["r.value"]), "value").is_err());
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
