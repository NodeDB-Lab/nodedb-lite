//! DDL handler for ALTER TABLE operations.

use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::parser::parse_column_def;

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Handle: ALTER TABLE <name> ADD [COLUMN] <name> <type> [NOT NULL] [DEFAULT ...]
    pub(in crate::query) async fn handle_alter_add_column(
        &self,
        sql: &str,
    ) -> Result<QueryResult, LiteError> {
        let upper = sql.to_uppercase();

        // Extract table name: word after ALTER TABLE.
        let table_name = sql
            .split_whitespace()
            .nth(2)
            .ok_or_else(|| LiteError::Query("ALTER TABLE requires a table name".into()))?
            .to_lowercase();
        crate::nodedb::collection::check_user_collection(&table_name)?;

        // Find the column definition after ADD [COLUMN].
        let add_pos = upper
            .find("ADD COLUMN ")
            .map(|p| p + 11)
            .or_else(|| upper.find("ADD ").map(|p| p + 4))
            .ok_or_else(|| LiteError::Query("expected ADD [COLUMN]".into()))?;

        let col_def_str = sql[add_pos..].trim();
        let column = parse_column_def(col_def_str)?;

        // Try strict first, then columnar.
        if self.strict.schema(&table_name).is_some() {
            self.strict.alter_add_column(&table_name, column).await?;
            return Ok(QueryResult {
                columns: vec!["result".into()],
                rows: vec![vec![Value::String(format!(
                    "column added to strict collection '{table_name}'"
                ))]],
                rows_affected: 0,
                command: None,
            });
        }

        if self.columnar.schema(&table_name)?.is_some() {
            if column.generated_expr.is_some() {
                return Err(LiteError::Unsupported {
                    detail: format!(
                        "ALTER TABLE ADD COLUMN with GENERATED ALWAYS AS is not supported on columnar collection '{table_name}'"
                    ),
                });
            }
            self.columnar.alter_add_column(&table_name, column).await?;
            return Ok(QueryResult {
                columns: vec!["result".into()],
                rows: vec![vec![Value::String(format!(
                    "column added to columnar collection '{table_name}'"
                ))]],
                rows_affected: 0,
                command: None,
            });
        }

        Err(LiteError::Query(format!(
            "collection '{table_name}' not found (ALTER TABLE only works on strict/columnar collections)"
        )))
    }
}
