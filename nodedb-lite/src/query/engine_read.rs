// SPDX-License-Identifier: Apache-2.0
//! SQL reads the planner sends straight to an engine: the full scan behind
//! `SqlPlan::Scan` and the key lookup behind `SqlPlan::PointGet`.
//!
//! Both match every `EngineType`. An engine Lite cannot read this way
//! returns `Unsupported`, never an empty result.

use nodedb_sql::types::*;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use nodedb_sql::temporal::{TemporalScope, ValidTime};

use super::coerce::{sql_value_to_string, sql_value_to_value};
use super::document_ops::history_reads;
use super::document_rows;
use super::engine::LiteQueryEngine;
use super::kv_ops::sql_read::{kv_select_all, kv_select_key, kv_select_keys};
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// The rows of a scan of `collection` at `temporal`.
    ///
    /// Document and columnar collections read retained versions through their
    /// canonical history readers. KV refuses temporal scopes before flushing.
    /// Valid-time ranges and unsupported system scopes return typed refusals.
    pub(in crate::query) async fn execute_scan_at(
        &self,
        collection: &str,
        engine: &EngineType,
        temporal: &TemporalScope,
    ) -> Result<QueryResult, LiteError> {
        let document = matches!(
            engine,
            EngineType::DocumentSchemaless | EngineType::DocumentStrict
        );
        if !document {
            return match engine {
                EngineType::Columnar | EngineType::Timeseries | EngineType::Spatial => {
                    let valid_at_ms = match temporal.valid_time {
                        ValidTime::Any => None,
                        ValidTime::At(ms) => Some(ms),
                        ValidTime::Range(lo, hi) => {
                            return Err(LiteError::Unsupported {
                                detail: format!(
                                    "FOR VALID_TIME FROM {lo} TO {hi} on columnar collection '{collection}' is unsupported"
                                ),
                            });
                        }
                    };
                    #[cfg(feature = "columnar")]
                    {
                        let cut = super::columnar_ops::reads::scan_cut(
                            self,
                            collection,
                            temporal.system_time,
                        )?;
                        return super::columnar_ops::reads::scan(
                            self,
                            collection,
                            super::columnar_ops::reads::ScanParams {
                                projection: Vec::new(),
                                limit: 0,
                                filters_bytes: Vec::new(),
                                sort_keys: Vec::new(),
                                cut,
                                valid_at_ms,
                                prefilter: None,
                                computed_columns: Vec::new(),
                            },
                        )
                        .await;
                    }
                    #[cfg(not(feature = "columnar"))]
                    {
                        let _ = valid_at_ms;
                        Err(LiteError::EngineNotCompiled {
                            engine: "columnar",
                            feature: "columnar",
                        })
                    }
                }
                EngineType::KeyValue => {
                    #[cfg(feature = "columnar")]
                    super::system_cut::kv_read_cut(collection, temporal.system_time)?;
                    if temporal.valid_time != ValidTime::Any {
                        return Err(LiteError::Unsupported {
                            detail: format!(
                                "valid-time reads on KV collection '{collection}' are unsupported"
                            ),
                        });
                    }
                    self.execute_scan(collection, engine).await
                }
                _ if temporal.is_temporal() => Err(LiteError::Unsupported {
                    detail: format!(
                        "temporal scan on {engine:?} collection '{collection}' is unsupported"
                    ),
                }),
                _ => self.execute_scan(collection, engine).await,
            };
        }
        if !temporal.is_temporal() {
            return self.execute_scan(collection, engine).await;
        }
        let valid_at_ms = match temporal.valid_time {
            ValidTime::Any => None,
            ValidTime::At(ms) => Some(ms),
            ValidTime::Range(lo, hi) => {
                return Err(LiteError::Unsupported {
                    detail: format!(
                        "FOR VALID_TIME FROM {lo} TO {hi} on document collection \
                         '{collection}' is not supported; use FOR VALID_TIME CONTAINS <t>"
                    ),
                });
            }
        };
        let Some(cut) =
            history_reads::history_cut(self, collection, temporal.system_time, valid_at_ms).await?
        else {
            return self.execute_scan(collection, engine).await;
        };
        if *engine == EngineType::DocumentStrict {
            #[cfg(feature = "columnar")]
            {
                let schema = self
                    .strict
                    .schema(collection)
                    .ok_or_else(|| LiteError::collection_not_found("strict", collection))?;
                return Ok(QueryResult {
                    columns: schema.columns.iter().map(|c| c.name.clone()).collect(),
                    rows: self
                        .strict
                        .rows_at(collection, cut.cut, cut.valid_at_ms)
                        .await?,
                    rows_affected: 0,
                    command: None,
                });
            }
            #[cfg(not(feature = "columnar"))]
            return Err(LiteError::EngineNotCompiled {
                engine: "columnar",
                feature: "columnar",
            });
        }
        let identity_col = document_rows::identity_column(&*self.storage, collection).await?;
        let rows = history_reads::history_rows(&*self.storage, collection, cut)
            .await?
            .into_iter()
            .map(|(id, fields)| document_rows::value_row(&id, Value::Object(fields)))
            .collect::<Result<Vec<_>, LiteError>>()?;
        Ok(QueryResult {
            columns: document_rows::columns_for(&identity_col),
            rows,
            rows_affected: 0,
            command: None,
        })
    }

    pub(in crate::query) async fn execute_scan(
        &self,
        collection: &str,
        engine: &EngineType,
    ) -> Result<QueryResult, LiteError> {
        #[cfg(feature = "vector")]
        if let Some(result) =
            super::document_ops::reads_vector_primary::read(self, collection, None).await?
        {
            return Ok(result);
        }
        match engine {
            EngineType::DocumentSchemaless => {
                let identity_col =
                    document_rows::identity_column(&*self.storage, collection).await?;
                // For bitemporal collections the Loro snapshot may lag storage
                // (it is only saved on explicit flush).  Scan DocumentHistory
                // as the authoritative source for the current set of live IDs.
                let is_bt = crate::engine::document::history::ops::is_bitemporal(
                    &*self.storage,
                    collection,
                )
                .await?;

                if is_bt {
                    let live_docs = crate::engine::document::history::ops::scan_live_documents(
                        &*self.storage,
                        collection,
                    )
                    .await?;
                    let rows = live_docs
                        .iter()
                        .map(|(id, body)| document_rows::body_row(id, body))
                        .collect::<Result<Vec<_>, LiteError>>()?;
                    return Ok(QueryResult {
                        columns: document_rows::columns_for(&identity_col),
                        rows,
                        rows_affected: 0,
                        command: None,
                    });
                }

                let crdt = crate::engine::crdt::crdt_view_for_collection(&self.crdt, collection)?;
                let ids = crdt.list_ids(collection);
                let rows = ids
                    .iter()
                    .filter_map(|id| {
                        crdt.read_document(collection, id)
                            .map(|val| document_rows::crdt_row(id, &val))
                    })
                    .collect::<Result<Vec<_>, LiteError>>()?;
                Ok(QueryResult {
                    columns: document_rows::columns_for(&identity_col),
                    rows,
                    rows_affected: 0,
                    command: None,
                })
            }
            EngineType::DocumentStrict => {
                let schema = self
                    .strict
                    .schema(collection)
                    .ok_or_else(|| LiteError::collection_not_found("strict", collection))?;
                let columns: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
                let rows = self.strict.list_rows(collection).await?;
                Ok(QueryResult {
                    columns,
                    rows,
                    rows_affected: 0,
                    command: None,
                })
            }
            // Every columnar-family profile keeps its rows in the columnar
            // engine, which applies the timeseries or spatial profile itself.
            EngineType::Columnar | EngineType::Timeseries | EngineType::Spatial => {
                #[cfg(feature = "columnar")]
                {
                    let schema = self
                        .columnar
                        .schema(collection)?
                        .ok_or_else(|| LiteError::collection_not_found("columnar", collection))?;
                    let columns: Vec<String> =
                        schema.columns.iter().map(|c| c.name.clone()).collect();
                    let rows = self.columnar.list_rows(collection).await?;
                    super::columnar_projection::public_storage_rows(
                        self.storage.as_ref(),
                        collection,
                        &schema,
                        QueryResult {
                            columns,
                            rows,
                            rows_affected: 0,
                            command: None,
                        },
                    )
                    .await
                }
                #[cfg(not(feature = "columnar"))]
                Err(LiteError::EngineNotCompiled {
                    engine: "columnar",
                    feature: "columnar",
                })
            }
            EngineType::KeyValue => kv_select_all(self, collection).await,
            EngineType::Array => Err(array_refusal("scan")),
            EngineType::ContinuousAggregate | EngineType::StreamingMaterializedView => {
                Err(continuous_aggregate_refusal("scan"))
            }
        }
    }

    /// Fetch the row whose `key_column` equals `key`.
    pub(in crate::query) async fn execute_point_get(
        &self,
        collection: &str,
        engine: &EngineType,
        key_column: &str,
        key: &SqlValue,
    ) -> Result<QueryResult, LiteError> {
        #[cfg(feature = "vector")]
        if let Some(mut result) =
            super::document_ops::reads_vector_primary::read(self, collection, None).await?
        {
            let column = result
                .columns
                .iter()
                .position(|column| column == key_column)
                .ok_or_else(|| LiteError::BadRequest {
                    detail: format!(
                        "vector-primary collection '{collection}' has no key column '{key_column}'"
                    ),
                })?;
            let wanted = sql_value_to_value(key)?;
            result.rows.retain(|row| {
                row.get(column)
                    .is_some_and(|value| super::value_utils::key_equals(value, &wanted))
            });
            return Ok(result);
        }
        // `key = NULL` is unknown for every row, so a NULL key reads no row.
        let null_key = matches!(key, SqlValue::Null);
        let key_str = sql_value_to_string(key);
        match engine {
            EngineType::DocumentSchemaless if null_key => Ok(QueryResult::empty()),
            EngineType::DocumentSchemaless => {
                let identity_col =
                    document_rows::identity_column(&*self.storage, collection).await?;
                // A bitemporal collection answers from its history, as its
                // scan does: a deleted document keeps its CRDT copy.
                let history = crate::engine::document::history::ops::is_bitemporal(
                    &*self.storage,
                    collection,
                )
                .await?;
                if history {
                    let version = crate::engine::document::history::ops::versioned_get_current(
                        &*self.storage,
                        collection,
                        &key_str,
                    )
                    .await?;
                    return Ok(QueryResult {
                        columns: document_rows::columns_for(&identity_col),
                        rows: version
                            .map(|v| document_rows::body_row(&key_str, &v.body))
                            .transpose()?
                            .into_iter()
                            .collect(),
                        rows_affected: 0,
                        command: None,
                    });
                }
                let crdt = crate::engine::crdt::crdt_view_for_collection(&self.crdt, collection)?;
                match crdt.read_document(collection, &key_str) {
                    Some(val) => {
                        let row = document_rows::crdt_row(&key_str, &val)?;
                        Ok(QueryResult {
                            columns: document_rows::columns_for(&identity_col),
                            rows: vec![row],
                            rows_affected: 0,
                            command: None,
                        })
                    }
                    None => Ok(QueryResult::empty()),
                }
            }
            EngineType::DocumentStrict => {
                let schema = self
                    .strict
                    .schema(collection)
                    .ok_or_else(|| LiteError::collection_not_found("strict", collection))?;
                let columns: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
                let column_index = schema
                    .columns
                    .iter()
                    .position(|column| column.name == key_column)
                    .ok_or_else(|| LiteError::BadRequest {
                        detail: format!(
                            "collection '{collection}' has no key column '{key_column}'"
                        ),
                    })?;
                if null_key {
                    return Ok(QueryResult {
                        columns,
                        rows: Vec::new(),
                        rows_affected: 0,
                        command: None,
                    });
                }
                let column = &schema.columns[column_index];
                let pk_value = super::coerce::coerce_sql_value(key, &column.column_type)?;
                if schema
                    .columns
                    .iter()
                    .filter(|column| column.primary_key)
                    .count()
                    != 1
                    || !column.primary_key
                {
                    let mut rows = self.strict.list_rows(collection).await?;
                    rows.retain(|row| {
                        row.get(column_index)
                            .is_some_and(|value| super::value_utils::key_equals(value, &pk_value))
                    });
                    return Ok(QueryResult {
                        columns,
                        rows,
                        rows_affected: 0,
                        command: None,
                    });
                }
                match self.strict.get(collection, &pk_value).await? {
                    Some(values) => Ok(QueryResult {
                        columns,
                        rows: vec![values],
                        rows_affected: 0,
                        command: None,
                    }),
                    None => Ok(QueryResult {
                        columns,
                        rows: Vec::new(),
                        rows_affected: 0,
                        command: None,
                    }),
                }
            }
            EngineType::KeyValue if null_key => kv_select_keys(self, collection, &[]).await,
            EngineType::KeyValue => {
                kv_select_key(self, collection, &super::visitor::sql_value_raw_bytes(key)?).await
            }
            // A columnar row is found by scanning for the key column's value.
            EngineType::Columnar | EngineType::Timeseries | EngineType::Spatial => {
                let mut result = self.execute_scan(collection, engine).await?;
                let column = result
                    .columns
                    .iter()
                    .position(|c| c == key_column)
                    .ok_or_else(|| LiteError::BadRequest {
                        detail: format!(
                            "collection '{collection}' has no key column '{key_column}'"
                        ),
                    })?;
                let wanted = sql_value_to_value(key)?;
                result.rows.retain(|row| {
                    row.get(column)
                        .is_some_and(|v| super::value_utils::key_equals(v, &wanted))
                });
                Ok(result)
            }
            EngineType::Array => Err(array_refusal("point lookup")),
            EngineType::ContinuousAggregate | EngineType::StreamingMaterializedView => {
                Err(continuous_aggregate_refusal("point lookup"))
            }
        }
    }
}

/// The refusal for a table-shaped `what` on an array. Arrays are read with
/// the `ARRAY_*` table functions.
fn array_refusal(what: &str) -> LiteError {
    LiteError::Unsupported {
        detail: format!(
            "{what} is not supported on an array; read it with ARRAY_SLICE, \
             ARRAY_PROJECT, ARRAY_AGG or ARRAY_ELEMENTWISE"
        ),
    }
}

/// The refusal for `what` on a continuous aggregate named as a relation.
/// Lite's catalog never resolves a continuous aggregate as a relation, so a
/// plan that names one is refused rather than read or written.
pub(in crate::query) fn continuous_aggregate_refusal(what: &str) -> LiteError {
    LiteError::Unsupported {
        detail: format!("{what} on a continuous aggregate relation is not supported in Lite"),
    }
}

/// Convert a primary-key string from a SQL literal into the appropriate `Value`
/// variant based on the column's declared type.
pub(super) fn parse_pk_value(
    key_str: &str,
    col_type: &nodedb_types::columnar::ColumnType,
) -> Value {
    use nodedb_types::columnar::ColumnType;
    match col_type {
        ColumnType::Int64 => key_str
            .parse::<i64>()
            .map(Value::Integer)
            .unwrap_or_else(|_| Value::String(key_str.to_string())),
        ColumnType::Uuid => Value::Uuid(key_str.to_string()),
        _ => Value::String(key_str.to_string()),
    }
}

#[cfg(test)]
#[path = "engine_read_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "temporal_scan_tests.rs"]
mod temporal_scan_tests;
