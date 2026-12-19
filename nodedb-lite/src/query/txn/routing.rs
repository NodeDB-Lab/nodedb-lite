// SPDX-License-Identifier: Apache-2.0

//! Which statements a transaction block stages, and which it refuses.
//!
//! A block stages INSERT, UPSERT, UPDATE, DELETE and `TRUNCATE` on
//! schemaless document, strict, columnar, timeseries, spatial, KV and
//! vector-primary collections. `INSERT ... SELECT`, `UPDATE ... FROM` and
//! `MERGE` stage into the same targets. It refuses every other write with
//! SQLSTATE `25001`: DDL, index DDL, writes to array collections, timeseries
//! ingest of metric samples, and array flush and compaction. Reads of every
//! engine run.

use nodedb_sql::types::{EngineType, SqlPlan};

use crate::error::{LiteError, TxnError};

/// The engine of `collection`, as the statement's catalog resolves it.
pub(crate) type EngineOf<'a> = dyn Fn(&str) -> Result<Option<EngineType>, LiteError> + 'a;

/// Refuse a DDL statement inside a block.
///
/// The caller passes a statement the engine's DDL dispatcher claims. A
/// `DESCRIBE`, `SHOW` or sorted-index `SELECT` only reads, so it runs.
pub(crate) fn refuse_ddl(sql: &str) -> Result<(), LiteError> {
    if ddl_reads_only(sql) {
        return Ok(());
    }
    Err(TxnError::NotInTransactionBlock {
        statement: statement_label(sql),
    }
    .into())
}

/// Whether a statement the DDL dispatcher claims only reads: a `DESCRIBE`,
/// a `SHOW`, a `VALIDATE`, or a sorted-index `SELECT`.
pub(crate) fn ddl_reads_only(sql: &str) -> bool {
    let label = statement_label(sql);
    let verb = label.split(' ').next().unwrap_or_default();
    matches!(verb, "DESCRIBE" | "SHOW" | "SELECT" | "VALIDATE")
}

/// Refuse `plan` inside a block unless the block can stage every write in it.
pub(crate) fn admit_plan(plan: &SqlPlan, engine_of: &EngineOf<'_>) -> Result<(), LiteError> {
    match plan {
        SqlPlan::Insert(insert) => row_write("INSERT", &insert.collection, insert.engine),
        SqlPlan::Upsert(upsert) => row_write("UPSERT", &upsert.collection, upsert.engine),
        SqlPlan::Update {
            collection, engine, ..
        } => row_write("UPDATE", collection, *engine),
        SqlPlan::Delete {
            collection, engine, ..
        } => row_write("DELETE", collection, *engine),
        SqlPlan::InsertSelect { target, source, .. } => {
            admit_plan(source, engine_of)?;
            match engine_of(target)? {
                Some(engine) => row_write("INSERT ... SELECT", target, engine),
                None => refuse(format!(
                    "INSERT ... SELECT into unknown collection '{target}'"
                )),
            }
        }
        SqlPlan::UpdateFrom {
            collection,
            engine,
            source,
            ..
        } => {
            admit_plan(source, engine_of)?;
            row_write("UPDATE ... FROM", collection, *engine)
        }
        SqlPlan::Merge(merge) => {
            admit_plan(&merge.source, engine_of)?;
            row_write("MERGE", &merge.target, merge.engine)
        }
        SqlPlan::Truncate {
            collection, engine, ..
        } => row_write("TRUNCATE", collection, *engine),
        // A KV write stages into the block's KV buffer. A vector-primary
        // write stages its rows and its vector changes.
        SqlPlan::KvInsert(_)
        | SqlPlan::VectorPrimaryInsert(_)
        | SqlPlan::VectorPrimaryDelete(_)
        | SqlPlan::VectorPrimaryUpdate(_)
        | SqlPlan::VectorPrimaryTruncate(_) => Ok(()),
        SqlPlan::TimeseriesIngest(ingest) => refuse(format!(
            "INSERT into timeseries collection '{}'",
            ingest.collection
        )),
        SqlPlan::CreateArray(_) => refuse("CREATE ARRAY".into()),
        SqlPlan::DropArray { .. } => refuse("DROP ARRAY".into()),
        SqlPlan::AlterArray(_) => refuse("ALTER ARRAY".into()),
        SqlPlan::InsertArray(_) => refuse("INSERT into an array".into()),
        SqlPlan::DeleteArray(_) => refuse("DELETE from an array".into()),
        SqlPlan::ArrayFlush { .. } => refuse("ARRAY_FLUSH".into()),
        SqlPlan::ArrayCompact { .. } => refuse("ARRAY_COMPACT".into()),
        SqlPlan::CreateIndex { .. } => refuse("CREATE INDEX".into()),
        SqlPlan::DropIndex { .. } => refuse("DROP INDEX".into()),
        SqlPlan::Join { left, right, .. }
        | SqlPlan::Intersect { left, right, .. }
        | SqlPlan::Except { left, right, .. } => {
            admit_plan(left, engine_of)?;
            admit_plan(right, engine_of)
        }
        SqlPlan::Aggregate { input, .. } | SqlPlan::Subquery { input, .. } => {
            admit_plan(input, engine_of)
        }
        SqlPlan::Union { inputs, .. } => inputs
            .iter()
            .try_for_each(|input| admit_plan(input, engine_of)),
        SqlPlan::LateralTopK(lateral) => {
            admit_plan(&lateral.outer, engine_of)?;
            lateral
                .on_subqueries
                .iter()
                .try_for_each(|on| admit_plan(&on.plan, engine_of))
        }
        SqlPlan::LateralLoop(lateral) => {
            admit_plan(&lateral.outer, engine_of)?;
            admit_plan(&lateral.inner, engine_of)?;
            lateral
                .on_subqueries
                .iter()
                .try_for_each(|on| admit_plan(&on.plan, engine_of))
        }
        SqlPlan::Cte(cte) => {
            for (_, definition) in &cte.definitions {
                admit_plan(definition, engine_of)?;
            }
            admit_plan(&cte.outer, engine_of)
        }
        _ => Ok(()),
    }
}

/// A row write the block stages when `engine` keeps a block candidate.
fn row_write(verb: &str, collection: &str, engine: EngineType) -> Result<(), LiteError> {
    match engine {
        EngineType::Columnar
        | EngineType::Timeseries
        | EngineType::Spatial
        | EngineType::KeyValue => Ok(()),
        _ => document_write(verb, collection, engine),
    }
}

/// A write through the document unit, which the block stages for the
/// schemaless and strict document engines.
fn document_write(verb: &str, collection: &str, engine: EngineType) -> Result<(), LiteError> {
    if matches!(
        engine,
        EngineType::DocumentSchemaless | EngineType::DocumentStrict
    ) {
        return Ok(());
    }
    refuse(format!(
        "{verb} on {} collection '{collection}'",
        engine_name(engine)
    ))
}

fn engine_name(engine: EngineType) -> &'static str {
    match engine {
        EngineType::DocumentSchemaless => "schemaless document",
        EngineType::DocumentStrict => "strict document",
        EngineType::KeyValue => "KV",
        EngineType::Columnar => "columnar",
        EngineType::Timeseries => "timeseries",
        EngineType::Spatial => "spatial",
        EngineType::Array => "array",
        EngineType::ContinuousAggregate => "continuous aggregate",
        EngineType::StreamingMaterializedView => "streaming materialized view",
    }
}

fn refuse(statement: String) -> Result<(), LiteError> {
    Err(TxnError::NotInTransactionBlock { statement }.into())
}

/// The leading keywords of `sql` that name its statement, such as
/// `CREATE COLLECTION` or `DROP MATERIALIZED VIEW`.
pub(crate) fn statement_label(sql: &str) -> String {
    const OBJECT_WORDS: &[&str] = &[
        "AGGREGATE",
        "AGGREGATES",
        "COLLECTION",
        "CONTINUOUS",
        "INDEX",
        "MATERIALIZED",
        "SEARCH",
        "SORTED",
        "SPATIAL_REF_SYS",
        "TABLE",
        "TIMESERIES",
        "TYPEGUARD",
        "TYPEGUARDS",
        "UNIQUE",
        "VIEW",
    ];
    let mut words = sql
        .split(|ch: char| ch.is_whitespace() || ch == '(' || ch == ';')
        .filter(|word| !word.is_empty())
        .map(str::to_ascii_uppercase);
    let Some(verb) = words.next() else {
        return "an empty statement".into();
    };
    let mut label = verb;
    for word in words {
        if !OBJECT_WORDS.contains(&word.as_str()) {
            break;
        }
        label.push(' ');
        label.push_str(&word);
    }
    label
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ddl_labels_name_the_statement() {
        assert_eq!(
            statement_label("create collection docs"),
            "CREATE COLLECTION"
        );
        assert_eq!(
            statement_label("CREATE UNIQUE INDEX i ON docs (a)"),
            "CREATE UNIQUE INDEX"
        );
        assert_eq!(
            statement_label("drop materialized view v"),
            "DROP MATERIALIZED VIEW"
        );
    }

    #[test]
    fn ddl_refuses_with_origin_text_and_reads_run() {
        let error = refuse_ddl("CREATE COLLECTION docs").expect_err("refused");
        assert_eq!(
            error.to_string(),
            "CREATE COLLECTION cannot run inside a transaction block"
        );
        assert!(matches!(
            error,
            LiteError::Transaction(TxnError::NotInTransactionBlock { .. })
        ));
        assert!(refuse_ddl("DESCRIBE COLLECTION docs").is_ok());
        assert!(refuse_ddl("SHOW CONTINUOUS AGGREGATES").is_ok());
        assert!(refuse_ddl("SHOW TYPEGUARDS").is_ok());
        assert!(refuse_ddl("VALIDATE TYPEGUARD ON docs").is_ok());
        assert_eq!(
            statement_label("ALTER TYPEGUARD ON docs DROP a"),
            "ALTER TYPEGUARD"
        );
        assert_eq!(statement_label("DROP TYPEGUARD ON docs"), "DROP TYPEGUARD");
        assert!(refuse_ddl("ALTER TYPEGUARD ON docs DROP a").is_err());
    }

    #[test]
    fn staged_engines_run_and_an_array_write_is_refused() {
        for engine in [
            EngineType::DocumentSchemaless,
            EngineType::DocumentStrict,
            EngineType::Columnar,
            EngineType::Timeseries,
            EngineType::Spatial,
            EngineType::KeyValue,
        ] {
            assert!(row_write("UPDATE", "c", engine).is_ok(), "{engine:?}");
        }
        let refused = row_write("UPDATE", "grid", EngineType::Array).expect_err("array refused");
        assert_eq!(
            refused.to_string(),
            "UPDATE on array collection 'grid' cannot run inside a transaction block"
        );
        for verb in ["MERGE", "UPDATE ... FROM", "INSERT ... SELECT", "TRUNCATE"] {
            assert!(
                row_write(verb, "cache", EngineType::KeyValue).is_ok(),
                "{verb}"
            );
            assert!(
                row_write(verb, "cols", EngineType::Columnar).is_ok(),
                "{verb}"
            );
        }
        let truncate = row_write("TRUNCATE", "grid", EngineType::Array).expect_err("refused");
        assert_eq!(
            truncate.to_string(),
            "TRUNCATE on array collection 'grid' cannot run inside a transaction block"
        );
    }
}
