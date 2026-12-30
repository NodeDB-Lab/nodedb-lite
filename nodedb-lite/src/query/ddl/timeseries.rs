//! DDL handlers for CREATE TIMESERIES COLLECTION.
//!
//! Maps the `CREATE TIMESERIES COLLECTION` sugar to
//! `CollectionType::Columnar(ColumnarProfile::Timeseries { .. })`.

use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::composite_key::{declared_key_columns, refuse_unsupported_composite_key};

impl<S: StorageEngine> LiteQueryEngine<S> {
    pub(in crate::query) async fn handle_create_timeseries_shortcut(
        &self,
        sql: &str,
    ) -> Result<QueryResult, LiteError> {
        use nodedb_sql::ddl_ast::statement::{CollectionStmt, NodedbStatement};

        let normalized = normalized_timeseries_sql(sql);
        let statement = nodedb_sql::ddl_ast::parse(&normalized)
            .ok_or_else(|| LiteError::Query("expected CREATE TIMESERIES statement".into()))?
            .map_err(|error| LiteError::Query(error.to_string()))?;
        let NodedbStatement::Collection(CollectionStmt::CreateCollection {
            name,
            if_not_exists,
            options,
            flags,
            ..
        }) = statement
        else {
            return Err(LiteError::Query(
                "expected CREATE TIMESERIES statement".into(),
            ));
        };
        let name = name.to_lowercase();
        self.handle_create_timeseries(
            &normalized,
            &name,
            if_not_exists,
            super::dispatch::wants_bitemporal(&options, &flags),
        )
        .await
    }

    /// Handle: CREATE TIMESERIES COLLECTION <name> (<col_defs>) [PARTITION BY TIME(<interval>)]
    ///
    /// Creates a columnar collection with the Timeseries profile.
    /// If no columns specified, defaults to (time TIMESTAMP NOT NULL, value FLOAT64).
    pub(in crate::query) async fn handle_create_timeseries(
        &self,
        sql: &str,
        name: &str,
        if_not_exists: bool,
        bitemporal: bool,
    ) -> Result<QueryResult, LiteError> {
        let (_, schema, interval, declared_primary_key) = parse_timeseries_create(sql)?;
        crate::nodedb::collection::check_user_collection(name)?;

        #[cfg(feature = "columnar")]
        if if_not_exists && self.columnar.schema(name)?.is_some() {
            return Ok(QueryResult {
                columns: vec!["result".into()],
                rows: vec![vec![Value::String(format!(
                    "timeseries collection '{name}' already exists"
                ))]],
                rows_affected: 0,
                command: None,
            });
        }
        #[cfg(not(feature = "columnar"))]
        let _ = if_not_exists;

        // Find the time key column (first TIMESTAMP or TIMESTAMPTZ column).
        let time_key = schema
            .columns
            .iter()
            .find(|c| {
                matches!(
                    c.column_type,
                    ColumnType::Timestamp | ColumnType::Timestamptz
                )
            })
            .map(|c| c.name.clone())
            .ok_or_else(|| {
                LiteError::Query(
                    "timeseries collection requires at least one TIMESTAMP or TIMESTAMPTZ column"
                        .into(),
                )
            })?;

        // Capture the exact engine type + column list for the sync descriptor
        // before `schema` is moved into the engine. `CollectionType::timeseries`
        // carries the real time key and interval so the announce is lossless
        // (string-tag synthesis would default both).
        let collection_type = nodedb_types::collection::CollectionType::timeseries(
            time_key.as_str(),
            interval.as_str(),
        );
        let fields: Vec<(String, String)> = schema
            .columns
            .iter()
            .map(|c| (c.name.clone(), c.column_type.to_string()))
            .collect();

        let schema =
            ColumnarSchema::new(super::identity::with_timeseries_identity(schema.columns))?;

        let profile = ColumnarProfile::Timeseries {
            time_key,
            interval: interval.clone(),
        };

        #[cfg(feature = "columnar")]
        self.columnar
            .create_collection(name, schema, profile, bitemporal)
            .await?;
        #[cfg(not(feature = "columnar"))]
        {
            let _ = (schema, profile);
            return Err(LiteError::EngineNotCompiled {
                engine: "columnar",
                feature: "columnar",
            });
        }

        self.register_columnar_collection(name);

        // Persist a CollectionMeta so the sync layer can announce this
        // lite-only timeseries collection to Origin.
        self.persist_engine_collection_meta(
            name,
            collection_type,
            fields,
            bitemporal,
            declared_primary_key,
        )
        .await?;
        self.fts_state.commits.snapshots.bump_structural(name);

        Ok(QueryResult {
            columns: vec!["result".into()],
            rows: vec![vec![Value::String(format!(
                "timeseries collection '{name}' created (interval: {interval})"
            ))]],
            rows_affected: 0,
            command: None,
        })
    }
}

/// Parse `CREATE TIMESERIES COLLECTION <name> [(<col_defs>)] [PARTITION BY TIME(<interval>)]`.
///
/// If no column definitions are provided, defaults to:
///   `time TIMESTAMP NOT NULL, value FLOAT64`
pub(super) fn parse_timeseries_create(
    sql: &str,
) -> Result<(String, ColumnarSchema, String, Vec<String>), LiteError> {
    let normalized = normalized_timeseries_sql(sql);
    let sql = normalized.as_str();
    let upper = sql.to_uppercase();
    let keyword = if upper.starts_with("CREATE TABLE ") {
        "CREATE TABLE"
    } else {
        "CREATE COLLECTION"
    };
    let mut after_keyword = sql
        .get(keyword.len()..)
        .ok_or_else(|| LiteError::Query("expected CREATE TIMESERIES statement".into()))?
        .trim();
    let mut words = after_keyword.split_whitespace();
    if words.next().is_some_and(|w| w.eq_ignore_ascii_case("IF"))
        && words.next().is_some_and(|w| w.eq_ignore_ascii_case("NOT"))
        && words
            .next()
            .is_some_and(|w| w.eq_ignore_ascii_case("EXISTS"))
    {
        let Some(rest_word) = words.next() else {
            return Err(LiteError::Query("missing collection name".into()));
        };
        let offset = rest_word.as_ptr() as usize - after_keyword.as_ptr() as usize;
        after_keyword = &after_keyword[offset..];
    }

    let name_end = after_keyword
        .find(|c: char| c == '(' || c.is_whitespace())
        .unwrap_or(after_keyword.len());
    let name = after_keyword[..name_end].trim().to_lowercase();

    if name.is_empty() {
        return Err(LiteError::Query("missing collection name".into()));
    }

    // Parse column definitions if present.
    let columns = if after_keyword[name_end..].trim_start().starts_with('(') {
        parse_ts_columns(sql)?
    } else {
        default_timeseries_columns()
    };

    // Parse interval from PARTITION BY TIME(<interval>).
    let interval = parse_partition_interval(&upper, sql);

    // A timeseries collection keys a row by one column.
    let declared_primary_key = declared_key_columns(&columns);
    refuse_unsupported_composite_key(false, &declared_primary_key)?;
    let schema = ColumnarSchema::new(columns)?;

    Ok((name, schema, interval, declared_primary_key))
}

/// Normalize the leading timeseries shorthand for the shared collection parser.
fn normalized_timeseries_sql(sql: &str) -> String {
    let sql = sql.trim();
    if sql.to_uppercase().starts_with("CREATE TIMESERIES ") {
        let rest = sql["CREATE TIMESERIES".len()..].trim_start();
        if rest.to_uppercase().starts_with("COLLECTION ") {
            format!("CREATE {rest}")
        } else {
            format!("CREATE COLLECTION {rest}")
        }
    } else {
        sql.to_string()
    }
}

/// Default timeseries columns: (time TIMESTAMP NOT NULL, value FLOAT64).
fn default_timeseries_columns() -> Vec<ColumnDef> {
    vec![
        ColumnDef::required("time", ColumnType::Timestamp),
        ColumnDef::nullable("value", ColumnType::Float64),
    ]
}

/// Parse column definitions from the CREATE TIMESERIES statement.
fn parse_ts_columns(sql: &str) -> Result<Vec<ColumnDef>, LiteError> {
    use super::column_lex::extract_paren_body;
    use super::parser::{parse_column_def, split_top_level_commas};

    let col_defs_str = extract_paren_body(sql, "expected column definitions")?;
    let parts = split_top_level_commas(col_defs_str);

    let mut columns = Vec::new();
    for part in &parts {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            continue;
        }
        columns.push(parse_column_def(trimmed)?);
    }

    if columns.is_empty() {
        return Ok(default_timeseries_columns());
    }

    // Validate: must have at least one TIMESTAMP or TIMESTAMPTZ column.
    if !columns.iter().any(|c| {
        matches!(
            c.column_type,
            ColumnType::Timestamp | ColumnType::Timestamptz
        )
    }) {
        return Err(LiteError::Query(
            "timeseries collection requires at least one TIMESTAMP or TIMESTAMPTZ column".into(),
        ));
    }

    Ok(columns)
}

/// Parse the PARTITION BY TIME(<interval>) clause. Defaults to "1h".
fn parse_partition_interval(upper: &str, _sql: &str) -> String {
    if let Some(pos) = upper.find("PARTITION BY TIME(") {
        let start = pos + 18;
        if let Some(end) = upper[start..].find(')') {
            let interval = upper[start..start + end].trim();
            if !interval.is_empty() {
                return interval.to_lowercase();
            }
        }
    }
    "1h".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_basic_timeseries() {
        let sql = "CREATE TIMESERIES COLLECTION metrics (
            time TIMESTAMP NOT NULL,
            host TEXT,
            cpu FLOAT64,
            mem FLOAT64
        ) PARTITION BY TIME(1h)";

        let (name, schema, interval, _) = parse_timeseries_create(sql).expect("parse");
        assert_eq!(name, "metrics");
        assert_eq!(schema.columns.len(), 4);
        assert_eq!(schema.columns[0].name, "time");
        assert!(matches!(
            schema.columns[0].column_type,
            ColumnType::Timestamp
        ));
        assert_eq!(interval, "1h");
    }

    #[test]
    fn parse_timeseries_no_columns() {
        let sql = "CREATE TIMESERIES COLLECTION metrics";

        let (name, schema, interval, _) = parse_timeseries_create(sql).expect("parse");
        assert_eq!(name, "metrics");
        assert_eq!(schema.columns.len(), 2); // Default: time + value.
        assert!(matches!(
            schema.columns[0].column_type,
            ColumnType::Timestamp
        ));
        assert_eq!(interval, "1h"); // Default interval.
    }

    #[test]
    fn parse_timeseries_custom_interval() {
        let sql = "CREATE TIMESERIES COLLECTION logs PARTITION BY TIME(1d)";

        let (_, _, interval, _) = parse_timeseries_create(sql).expect("parse");
        assert_eq!(interval, "1d");
    }

    #[test]
    fn parse_timeseries_without_collection_keyword() {
        let sql = "CREATE TIMESERIES sensors (
            ts TIMESTAMP NOT NULL,
            temperature FLOAT64
        )";

        let (name, schema, _, _) = parse_timeseries_create(sql).expect("parse");
        assert_eq!(name, "sensors");
        assert_eq!(schema.columns.len(), 2);
    }

    #[test]
    fn parse_timeseries_no_timestamp_rejected() {
        let sql = "CREATE TIMESERIES COLLECTION bad (
            name TEXT,
            value FLOAT64
        )";

        assert!(parse_timeseries_create(sql).is_err());
    }

    #[test]
    fn parse_timeseries_if_not_exists_and_timestamptz() {
        let sql = "CREATE COLLECTION IF NOT EXISTS aa (
            p TEXT NOT NULL,
            at TIMESTAMPTZ NOT NULL TIME_KEY
        ) WITH (engine='timeseries')";
        let (name, schema, _, _) = parse_timeseries_create(sql).expect("parse");
        assert_eq!(name, "aa");
        assert_eq!(schema.columns.len(), 2);
        assert!(matches!(
            schema.columns[1].column_type,
            ColumnType::Timestamptz
        ));
    }

    #[cfg(feature = "columnar")]
    #[tokio::test]
    async fn create_collection_if_not_exists_timeseries_timestamptz_and_noop() {
        let engine = crate::query::engine::test_engine().await;
        let sql = "CREATE COLLECTION IF NOT EXISTS aa (p TEXT NOT NULL, at TIMESTAMPTZ NOT NULL TIME_KEY) WITH (engine='timeseries')";
        engine.execute_sql(sql).await.expect("first create");
        assert!(engine.columnar.schema("aa").expect("schema").is_some());
        assert!(engine.columnar.schema("if").expect("schema").is_none());

        // Repeat IF NOT EXISTS is a no-op and does not error.
        engine.execute_sql(sql).await.expect("repeat create");
        assert!(engine.columnar.schema("aa").expect("schema").is_some());
        assert!(engine.columnar.schema("if").expect("schema").is_none());

        // Different name with IF NOT EXISTS succeeds cleanly.
        let sql_b = "CREATE COLLECTION IF NOT EXISTS bb (p TEXT NOT NULL, at TIMESTAMPTZ NOT NULL TIME_KEY) WITH (engine='timeseries')";
        engine.execute_sql(sql_b).await.expect("second create");
        assert!(engine.columnar.schema("bb").expect("schema").is_some());
        assert!(engine.columnar.schema("if").expect("schema").is_none());
    }
}

#[cfg(test)]
#[path = "timeseries_temporal_tests.rs"]
mod timeseries_temporal_tests;
