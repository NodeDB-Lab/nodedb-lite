// SPDX-License-Identifier: Apache-2.0
//! CONVERT COLLECTION <name> TO columnar (<col_defs>).
//!
//! Each converted row commits with the R-tree entries of its GEOMETRY
//! columns and the vector nodes of its VECTOR columns. Its sparse entries
//! move to the row's id in one batch after every row lands.

use nodedb_types::columnar::{ColumnarProfile, ColumnarSchema, StrictSchema};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::columnar_ops::writes::{delete_rows, insert_row, row_key};
use crate::query::engine::LiteQueryEngine;
use crate::query::sparse_writes::replace_collection_entries;
use crate::storage::engine::StorageEngine;

use super::schema::{conversion_refused, parse_convert_sql};

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Handle: CONVERT COLLECTION <name> TO columnar (<col_defs>)
    pub(in crate::query) async fn handle_convert_to_columnar(
        &self,
        sql: &str,
    ) -> Result<QueryResult, LiteError> {
        let (source_name, target_schema) = parse_convert_sql(sql, "columnar")?;
        crate::nodedb::collection::check_user_collection(&source_name)?;
        self.convert_to_columnar(&source_name, target_schema).await
    }

    /// Convert `source_name` (CRDT or strict) to a plain columnar collection
    /// under `target_schema`. The source store is detected by probing the
    /// CRDT store first, then the strict store.
    ///
    /// All or nothing: a row the columnar engine refuses rolls the new
    /// columnar collection back.
    pub(in crate::query) async fn convert_to_columnar(
        &self,
        source_name: &str,
        target_schema: StrictSchema,
    ) -> Result<QueryResult, LiteError> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = self
            .convert_to_columnar_admitted(guard.permit(), source_name, target_schema)
            .await;
        guard.finish(result)
    }

    pub(in crate::query) async fn convert_to_columnar_admitted(
        &self,
        permit: &TextMutationPermit,
        source_name: &str,
        target_schema: StrictSchema,
    ) -> Result<QueryResult, LiteError> {
        crate::engine::fts::checkpoint::persist_checkpoint_incomplete(&*self.storage).await?;
        if self
            .fts_state
            .manager
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .declaration_for(source_name)
            .is_some()
        {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "CONVERT COLLECTION '{source_name}' TO columnar retains an active SEARCH INDEX: DROP SEARCH INDEX first"
                ),
            });
        }

        let columnar_schema = ColumnarSchema::new(target_schema.columns)
            .map_err(|e| LiteError::Query(e.to_string()))?;

        // Read from CRDT or strict.
        let rows = self
            .read_source_rows(source_name, &columnar_schema.columns)
            .await?;

        // Create columnar collection.
        self.columnar
            .create_collection_admitted(
                source_name,
                columnar_schema,
                ColumnarProfile::Plain,
                false,
                Some(permit),
            )
            .await?;

        // Insert rows, one commit each, with the entries each row derives.
        // Each row draws its ordinal right before its own commit, so no
        // commit publishes a later row's ordinal.
        for (n, row) in rows.iter().enumerate() {
            let stamp = crate::runtime::next_system_ordinal(permit.ordinal_admission());
            if let Err(e) = insert_row(self, permit, source_name, row.clone(), stamp).await {
                let landed = rows.get(..n).unwrap_or_default();
                self.drop_converted_columnar(permit, source_name, landed)
                    .await?;
                return Err(conversion_refused(
                    source_name,
                    "columnar",
                    &format!("#{n}"),
                    e,
                ));
            }
        }

        // The sparse entries follow the rows to their row ids. A plain
        // columnar collection keeps every column public.
        let schema = self
            .columnar
            .schema(source_name)?
            .ok_or_else(|| LiteError::collection_not_found("columnar", source_name))?;
        let ids = rows
            .iter()
            .map(|row| self.columnar.storage_id_for_row(source_name, row))
            .collect::<Result<Vec<_>, LiteError>>()?;
        let sparse_rows: Vec<(&str, Option<Value>)> = ids
            .iter()
            .zip(&rows)
            .map(|(id, row)| {
                let fields = schema
                    .columns
                    .iter()
                    .zip(row)
                    .map(|(column, value)| (column.name.clone(), value.clone()))
                    .collect();
                (id.as_str(), Some(Value::Object(fields)))
            })
            .collect();
        replace_collection_entries(self, permit, source_name, &sparse_rows).await?;

        self.register_columnar_collection(source_name);

        let converted = rows.len() as u64;
        Ok(QueryResult {
            columns: vec!["result".into()],
            rows: vec![vec![Value::String(format!(
                "converted {converted} rows to columnar '{source_name}'"
            ))]],
            rows_affected: converted,
            command: None,
        })
    }

    /// Roll back a refused conversion of `name`: end `landed`, the rows that
    /// committed, with their R-tree entries and vector nodes, then drop the
    /// columnar collection.
    ///
    /// The ended rows take only the entries they derived, so an entry of
    /// the source collection stays.
    async fn drop_converted_columnar(
        &self,
        permit: &TextMutationPermit,
        name: &str,
        landed: &[Vec<Value>],
    ) -> Result<(), LiteError> {
        if !landed.is_empty() {
            let schema = self
                .columnar
                .schema(name)?
                .ok_or_else(|| LiteError::collection_not_found("columnar", name))?;
            let keys: Vec<Value> = landed
                .iter()
                .map(|row| row_key(&schema.columns, row))
                .collect();
            let stamp = crate::runtime::next_system_ordinal(permit.ordinal_admission());
            delete_rows(self, permit, name, &keys, stamp).await?;
        }
        self.columnar
            .drop_collection_admitted(name, Some(permit))
            .await
    }
}
