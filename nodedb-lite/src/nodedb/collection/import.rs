//! COPY FROM: NDJSON and CSV file import into collections.

use std::collections::{BTreeSet, HashMap};

use nodedb_types::Value;
use nodedb_types::error::{NodeDbError, NodeDbResult};

use super::super::NodeDbLite;
use super::super::convert::loro_fields;
use super::reserved::check_user_collection;
use crate::engine::crdt::engine::{CrdtField, CrdtUnitWrite};
use crate::error::LiteError;
use crate::query::document_ops::field_rules::{
    FieldScope, PreparedFields, apply_field_rules, new_inferred_names,
};
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Import documents from NDJSON (newline-delimited JSON) text.
    ///
    /// Each line is a JSON object. The "id" field is used as document ID;
    /// if missing, a UUID v7 is generated.
    ///
    /// Returns the number of documents imported.
    pub async fn copy_from_ndjson(&self, collection: &str, ndjson: &str) -> NodeDbResult<u64> {
        check_user_collection(collection)?;
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            let rules = self.query_engine.field_rules(collection).await?;
            let declared_pk = crate::query::document_ops::unit::declared_primary_key_of(
                &*self.storage,
                collection,
            )
            .await?;
            let mut docs: Vec<(String, PreparedFields<'static>)> = Vec::new();
            let mut inferred_set = BTreeSet::new();
            for line in ndjson.lines() {
                let line = line.trim();
                if line.is_empty() || line.starts_with('#') {
                    continue;
                }
                let obj: serde_json::Value = sonic_rs::from_str(line)
                    .map_err(|e| NodeDbError::bad_request(format!("invalid JSON: {e}")))?;

                let (id, fields) = match declared_pk.as_deref() {
                    Some(pk) => {
                        let fields = json_fields(obj, false);
                        let value = fields.get(pk).ok_or_else(|| {
                            NodeDbError::bad_request(format!(
                                "row for '{collection}' omits declared primary-key column '{pk}'"
                            ))
                        })?;
                        let id = crate::query::document_ops::unit::declared_key_identity(
                            collection, pk, value,
                        )?;
                        (id, fields)
                    }
                    None => {
                        let id = obj
                            .get("id")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string())
                            .unwrap_or_else(nodedb_types::id_gen::uuid_v7);
                        (id, json_fields(obj, true))
                    }
                };
                let prepared = apply_field_rules(
                    &rules,
                    None,
                    fields,
                    FieldScope::Document,
                    &self.query_engine.crs_context(),
                )?;
                inferred_set.extend(new_inferred_names(&rules, &prepared));
                docs.push((id, prepared));
            }

            let count = docs.len() as u64;
            let borrowed_fields: Vec<Vec<CrdtField<'_>>> = docs
                .iter()
                .map(|(_, fields)| loro_fields(fields))
                .collect::<Result<_, LiteError>>()?;
            let rows: Vec<(&str, CrdtUnitWrite<'_>)> = docs
                .iter()
                .zip(borrowed_fields.iter())
                .map(|((id, _), fields)| (id.as_str(), CrdtUnitWrite::Upsert(fields)))
                .collect();

            // Every document stages in one candidate and commits with its
            // history versions and derived entries. A replaced row keeps its
            // valid interval. The live documents change only after the commit.
            let ids: Vec<&str> = rows.iter().map(|&(id, _)| id).collect();
            let inferred: Vec<String> = inferred_set.into_iter().collect();
            HistoryWrite::commit_keeping_intervals_with_inferred(
                &self.query_engine,
                guard.permit(),
                collection,
                &ids,
                inferred,
                |history, crdt| history.apply(crdt, collection, &rows),
            )
            .await?;
            Ok(count)
        }
        .await;
        guard.finish(result)
    }

    /// Import documents from CSV text.
    ///
    /// First line is the header (column names). Each subsequent line is a row.
    /// An "id" column is used as document ID; if missing, UUIDs are generated.
    ///
    /// Two-pass: first pass infers column types (int/float/bool/string) from
    /// ALL rows. Second pass coerces every value to the column's dominant type.
    /// This ensures type consistency within each column.
    pub async fn copy_from_csv(&self, collection: &str, csv_text: &str) -> NodeDbResult<u64> {
        check_user_collection(collection)?;
        let declared_pk =
            crate::query::document_ops::unit::declared_primary_key_of(&*self.storage, collection)
                .await?;
        let mut lines_iter = csv_text.lines();
        let header = lines_iter
            .next()
            .ok_or_else(|| NodeDbError::bad_request("CSV has no header"))?;
        let columns: Vec<&str> = header.split(',').map(|s| s.trim()).collect();
        let id_col = columns.iter().position(|c| *c == "id");

        // Collect all data rows.
        let rows: Vec<Vec<&str>> = lines_iter
            .filter(|l| !l.trim().is_empty())
            .map(|l| l.split(',').map(str::trim).collect())
            .collect();

        // Pass 1: infer column types. A column is "int" only if ALL values parse
        // as int. "float" if all parse as float. "bool" if all are true/false.
        // Otherwise "string".
        let col_types: Vec<&str> = (0..columns.len())
            .map(|ci| {
                let all_int = rows
                    .iter()
                    .all(|r| r.get(ci).map(|v| v.parse::<i64>().is_ok()).unwrap_or(true));
                if all_int {
                    return "int";
                }
                let all_float = rows
                    .iter()
                    .all(|r| r.get(ci).map(|v| v.parse::<f64>().is_ok()).unwrap_or(true));
                if all_float {
                    return "float";
                }
                let all_bool = rows.iter().all(|r| {
                    r.get(ci)
                        .map(|v| *v == "true" || *v == "false")
                        .unwrap_or(true)
                });
                if all_bool {
                    return "bool";
                }
                "string"
            })
            .collect();

        // Pass 2: build NDJSON with consistent types.
        let mut ndjson = String::new();
        for row in &rows {
            let mut obj = serde_json::Map::new();
            for (i, &col) in columns.iter().enumerate() {
                if let Some(val) = row.get(i) {
                    let json_val = match col_types[i] {
                        "int" => val
                            .parse::<i64>()
                            .map(|n| serde_json::Value::Number(n.into()))
                            .unwrap_or(serde_json::Value::Null),
                        "float" => val
                            .parse::<f64>()
                            .ok()
                            .and_then(serde_json::Number::from_f64)
                            .map(serde_json::Value::Number)
                            .unwrap_or(serde_json::Value::Null),
                        "bool" => serde_json::Value::Bool(*val == "true"),
                        _ => serde_json::Value::String((*val).to_owned()),
                    };
                    obj.insert(col.to_string(), json_val);
                }
            }
            if declared_pk.is_none() && id_col.is_none() {
                obj.insert(
                    "id".to_string(),
                    serde_json::Value::String(nodedb_types::id_gen::uuid_v7()),
                );
            }
            let row_json =
                serde_json::to_string(&obj).map_err(|e| NodeDbError::serialization("json", e))?;
            ndjson.push_str(&row_json);
            ndjson.push('\n');
        }
        self.copy_from_ndjson(collection, &ndjson).await
    }
}

/// The fields of a COPY FROM JSON object. When `strip_id` is true (collections
/// without a declared key), `id` is omitted because it lives as the document key.
/// Each value reads as a `nodedb_types::Value`, so an integer past `i64` stays an
/// exact number. A JSON value that is not an object has no field.
fn json_fields(object: serde_json::Value, strip_id: bool) -> HashMap<String, Value> {
    let serde_json::Value::Object(map) = object else {
        return HashMap::new();
    };
    map.into_iter()
        .filter(|(name, _)| !strip_id || name != "id")
        .map(|(name, value)| (name, Value::from(value)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_fields_keep_every_field_but_the_id() {
        let json = serde_json::json!({
            "id": "a",
            "name": "Alice",
            "age": 30,
            "active": true,
            "score": 99.5,
            "tags": ["a", "b"]
        });
        let fields = json_fields(json.clone(), true);
        assert_eq!(fields.len(), 5);
        assert!(!fields.contains_key("id"));
        assert_eq!(fields.get("age"), Some(&Value::Integer(30)));
        let kept = json_fields(json, false);
        assert_eq!(kept.len(), 6);
        assert_eq!(kept.get("id"), Some(&Value::String("a".into())));
        let prepared = PreparedFields::derived(fields);
        let loro = loro_fields(&prepared).expect("encode");
        assert_eq!(loro.len(), 5);
    }
}
