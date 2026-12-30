//! DDL statement interception and dispatch for the Lite query engine.
//!
//! Which statement this is gets decided by parsing it, never by looking for
//! words inside it. `nodedb_sql::ddl_ast::parse` already returns a typed
//! statement for the whole DDL family, so the collection forms route off the
//! parsed engine, options and flags. Substring tests cannot tell
//! `CREATE COLLECTION notes_bitemporal_true` from a request for a bitemporal
//! collection, and a statement matching no pattern fell through to a planner
//! with no `COLLECTION` keyword at all — which is why the plainest form of the
//! statement, `CREATE COLLECTION <name>`, did not work.

use nodedb_sql::ddl_ast::statement::{CollectionStmt, MiscStmt, NodedbStatement};
use nodedb_types::result::QueryResult;

use crate::error::LiteError;
use crate::query::document_ops::indexes;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

/// Which engine a statement means when it names none.
#[derive(Clone, Copy)]
enum DefaultEngine {
    /// `CREATE COLLECTION` — schemaless document.
    Document,
    /// `CREATE TABLE` — strict relational, the Postgres-shaped spelling.
    Strict,
}

/// The clauses of a parsed `CREATE COLLECTION` / `CREATE TABLE`.
struct CreateClauses<'a> {
    columns: &'a [(String, String)],
    options: &'a [(String, String)],
    flags: &'a [String],
    if_not_exists: bool,
}

/// The storage engine a `CREATE COLLECTION` asked for, however it was spelled.
///
/// `WITH (engine='kv')`, a trailing `ENGINE = kv` suffix and the older
/// `WITH storage = 'kv'` all name the same thing; the parser folds the first
/// two into `engine` and leaves the third among the options.
fn requested_engine(engine: Option<&str>, options: &[(String, String)]) -> Option<String> {
    engine
        .or_else(|| {
            options
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case("storage"))
                .map(|(_, value)| value.as_str())
        })
        .map(|value| value.trim_matches(['\'', '"']).to_ascii_lowercase())
}

/// Whether the statement carries `bitemporal=true`, as a flag or an option.
pub(super) fn wants_bitemporal(options: &[(String, String)], flags: &[String]) -> bool {
    if flags.iter().any(|f| f.eq_ignore_ascii_case("BITEMPORAL")) {
        return true;
    }
    options.iter().any(|(key, value)| {
        key.eq_ignore_ascii_case("bitemporal")
            && value.trim_matches(['\'', '"']).eq_ignore_ascii_case("true")
    })
}

/// Whether the statement carries `crdt=true`, validating every `crdt` option.
fn wants_crdt(options: &[(String, String)]) -> Result<bool, LiteError> {
    let mut enabled = false;
    for (key, value) in options {
        if !key.eq_ignore_ascii_case("crdt") {
            continue;
        }
        let trimmed = value.trim().trim_matches(['\'', '"']).trim();
        if trimmed.eq_ignore_ascii_case("true") {
            enabled = true;
        } else if trimmed.eq_ignore_ascii_case("false") {
            enabled = false;
        } else {
            return Err(LiteError::BadRequest {
                detail: format!("invalid crdt option '{value}': expected 'true' or 'false'"),
            });
        }
    }
    Ok(enabled)
}

/// Refuse `WITH (crdt=true)` on non-schemaless engines.
fn refuse_crdt_on_engine(crdt: bool, engine: &str, name: &str) -> Result<(), LiteError> {
    if !crdt {
        return Ok(());
    }
    Err(LiteError::BadRequest {
        detail: format!(
            "collection '{name}': WITH (crdt=true) is only supported on schemaless document collections, not '{engine}'"
        ),
    })
}

/// The statement prefixes [`LiteQueryEngine::try_handle_ddl`] claims before it parses.
const CLAIMED_PREFIXES: &[&str] = &[
    "CREATE MATERIALIZED VIEW ",
    "DROP MATERIALIZED VIEW ",
    "CREATE CONTINUOUS AGGREGATE ",
    "DROP CONTINUOUS AGGREGATE ",
    "SHOW CONTINUOUS AGGREGATES",
    "CREATE TIMESERIES ",
    "CONVERT ",
    "CREATE TYPEGUARD ",
    "CREATE OR REPLACE TYPEGUARD ",
    "ALTER TYPEGUARD ",
    "DROP TYPEGUARD ",
    "SHOW TYPEGUARD",
    "VALIDATE TYPEGUARD",
];

/// Whether `sql` belongs to the DDL dispatcher rather than the planner.
///
/// It matches every family [`LiteQueryEngine::try_handle_ddl`] recognizes,
/// and runs nothing. A transaction block refuses each such statement unless
/// it only reads.
pub(in crate::query) fn claims_ddl(sql: &str) -> bool {
    if super::search_index::parse_search_index_ddl(sql).is_some()
        || super::sorted_index::parse_sorted_index_sql(sql).is_some()
        || super::typeguard::claims_typeguard_ddl(sql)
    {
        return true;
    }
    let upper = sql.trim().to_uppercase();
    if CLAIMED_PREFIXES
        .iter()
        .any(|prefix| upper.starts_with(prefix))
        || super::alter::is_alter_add_column(sql)
    {
        return true;
    }
    matches!(
        nodedb_sql::ddl_ast::parse(sql),
        Some(Err(_))
            | Some(Ok(NodedbStatement::Collection(_)))
            | Some(Ok(NodedbStatement::Misc(
                MiscStmt::CreateSpatialRefSys { .. } | MiscStmt::DropSpatialRefSys { .. }
            )))
    )
}

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Intercept DDL statements before passing them to the general planner.
    ///
    /// Returns `Some(result)` if the statement was handled here, `None` if it
    /// belongs to the planner (every non-DDL query, and the DDL families Lite
    /// executes through the shared plan path).
    pub(in crate::query) async fn try_handle_ddl(
        &self,
        sql: &str,
    ) -> Option<Result<QueryResult, LiteError>> {
        // A read-only database refuses every DDL write before it runs.
        if self.fts_state.commits.is_read_only()
            && claims_ddl(sql)
            && !crate::query::txn::routing::ddl_reads_only(sql)
        {
            return Some(Err(LiteError::ReadOnly {
                operation: crate::query::txn::routing::statement_label(sql),
            }));
        }
        // A DDL write inside a snapshot read refuses before it runs.
        if crate::storage::snapshot_scope::in_snapshot_scope()
            && claims_ddl(sql)
            && !crate::query::txn::routing::ddl_reads_only(sql)
        {
            let operation = crate::query::txn::routing::statement_label(sql);
            if let Err(error) = crate::storage::snapshot_scope::refuse_write_in_scope(&operation) {
                return Some(Err(error));
            }
        }
        if let Some(statement) = super::search_index::parse_search_index_ddl(sql) {
            return Some(match statement {
                Ok(statement) => match super::reserved::check_search_index(&statement) {
                    Ok(()) => self.handle_search_index(statement).await,
                    Err(error) => Err(error),
                },
                Err(error) => Err(error),
            });
        }
        if let Some(statement) = super::sorted_index::parse_sorted_index_sql(sql) {
            return Some(match statement {
                Ok(statement) => match super::reserved::check_sorted_index(&statement) {
                    Ok(()) => self.handle_sorted_index(statement).await,
                    Err(error) => Err(error),
                },
                Err(error) => Err(error),
            });
        }
        if let Some(statement) = super::typeguard::parse_typeguard_ddl(sql) {
            return Some(match statement {
                Ok(stmt) => self.handle_typeguard_ddl(stmt).await,
                Err(error) => Err(error),
            });
        }
        let upper = sql.trim().to_uppercase();
        let norm_upper = sql
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_uppercase();

        // ── Forms with no typed representation in the shared DDL parser ──
        //
        // These are Lite-only statements the parser does not model, so they are
        // still recognised by prefix. A prefix test on a leading keyword is a
        // different thing from sniffing for words anywhere in the statement:
        // it cannot match on a collection's name or a quoted value.

        if upper.starts_with("CREATE MATERIALIZED VIEW ") {
            return Some(self.handle_create_materialized_view(sql).await);
        }
        if upper.starts_with("DROP MATERIALIZED VIEW ") {
            return Some(self.handle_drop_materialized_view(sql).await);
        }
        if upper.starts_with("CREATE CONTINUOUS AGGREGATE ") {
            return Some(self.handle_create_continuous_aggregate(sql).await);
        }
        if upper.starts_with("DROP CONTINUOUS AGGREGATE ") {
            return Some(self.handle_drop_continuous_aggregate(sql).await);
        }
        if upper.starts_with("SHOW CONTINUOUS AGGREGATES") {
            return Some(self.handle_show_continuous_aggregates(sql).await);
        }
        if upper.starts_with("CREATE TIMESERIES ") {
            return Some(self.handle_create_timeseries_shortcut(sql).await);
        }

        if norm_upper.starts_with("CONVERT COLLECTION ") || norm_upper.starts_with("CONVERT ") {
            if norm_upper.contains(" TO STRICT") || norm_upper.contains(" TO DOCUMENT_STRICT") {
                return Some(self.handle_convert_to_strict(sql).await);
            }
            if norm_upper.contains(" TO COLUMNAR") {
                #[cfg(feature = "columnar")]
                return Some(self.handle_convert_to_columnar(sql).await);
                #[cfg(not(feature = "columnar"))]
                return Some(Err(LiteError::EngineNotCompiled {
                    engine: "columnar",
                    feature: "columnar",
                }));
            }
            if norm_upper.contains(" TO DOCUMENT") || norm_upper.contains(" TO DOC") {
                return Some(self.handle_convert_to_document(sql).await);
            }
        }

        if super::alter::is_alter_add_column(sql) {
            return Some(self.handle_alter_add_column(sql).await);
        }

        // ── Collection DDL, routed off the parsed statement ──

        let parsed = nodedb_sql::ddl_ast::parse(sql)?;
        let statement = match parsed {
            Ok(statement) => statement,
            // The statement is structurally DDL but malformed. Reporting that
            // is the whole point of having parsed it; handing it on would only
            // produce a worse error from a planner that does not know the
            // syntax.
            Err(e) => return Some(Err(LiteError::Query(e.to_string()))),
        };

        let collection = match statement {
            NodedbStatement::Collection(collection) => collection,
            NodedbStatement::Misc(MiscStmt::CreateSpatialRefSys {
                srid,
                name,
                format,
                definition,
            }) => {
                return Some(
                    self.handle_create_spatial_ref_sys(srid, &name, format, &definition)
                        .await,
                );
            }
            NodedbStatement::Misc(MiscStmt::DropSpatialRefSys { srid }) => {
                return Some(self.handle_drop_spatial_ref_sys(srid).await);
            }
            _ => return None,
        };
        if let Err(error) = super::reserved::check_collection_stmt(&collection) {
            return Some(Err(error));
        }

        match collection {
            // `CREATE COLLECTION` defaults to schemaless document;
            // `CREATE TABLE` defaults to strict relational.
            stmt @ (CollectionStmt::CreateCollection { .. }
            | CollectionStmt::CreateTable { .. }) => {
                let default_engine = if matches!(stmt, CollectionStmt::CreateTable { .. }) {
                    DefaultEngine::Strict
                } else {
                    DefaultEngine::Document
                };
                let (CollectionStmt::CreateCollection {
                    name,
                    if_not_exists,
                    engine,
                    columns,
                    options,
                    flags,
                    ..
                }
                | CollectionStmt::CreateTable {
                    name,
                    if_not_exists,
                    engine,
                    columns,
                    options,
                    flags,
                    ..
                }) = stmt
                else {
                    return None;
                };
                let clauses = CreateClauses {
                    columns: &columns,
                    options: &options,
                    flags: &flags,
                    if_not_exists,
                };
                Some(
                    self.dispatch_create_collection(
                        sql,
                        &name,
                        engine.as_deref(),
                        clauses,
                        default_engine,
                    )
                    .await,
                )
            }

            // The engine a collection was created on decides how it is dropped.
            // Anything not held by the strict or columnar engines is a document
            // collection — dropping it here rather than passing it on, because
            // the general planner has no `COLLECTION` keyword and would only
            // report a syntax error for a statement that is not malformed.
            CollectionStmt::DropCollection { name, .. } => {
                let name = name.to_lowercase();
                if self.strict.schema(&name).is_some() {
                    return Some(self.handle_drop_strict(&name).await);
                }
                #[cfg(feature = "columnar")]
                match self.columnar.schema(&name) {
                    Ok(Some(_)) => return Some(self.handle_drop_columnar(&name).await),
                    Ok(None) => {}
                    Err(error) => return Some(Err(error)),
                }
                Some(self.handle_drop_document(&name).await)
            }

            // Index DDL routes here rather than through the planner so a
            // partial index keeps its `WHERE` predicate, which the planner's
            // `CREATE INDEX` does not accept.
            CollectionStmt::CreateIndex {
                unique,
                index_name,
                collection,
                field,
                case_insensitive,
                where_condition,
                if_not_exists,
            } => Some(
                indexes::create_index(
                    self,
                    indexes::CreateIndexRequest {
                        name: index_name.as_deref(),
                        collection: &collection,
                        field: &field,
                        unique,
                        case_insensitive,
                        predicate: where_condition.as_deref(),
                        if_not_exists,
                    },
                )
                .await,
            ),

            CollectionStmt::DropIndex {
                name, if_exists, ..
            } => Some(indexes::drop_index(self, &name, if_exists).await),

            CollectionStmt::Reindex {
                collection,
                index_name,
                ..
            } => Some(indexes::reindex(self, &collection, index_name.as_deref()).await),

            CollectionStmt::DescribeCollection { name } => {
                Some(self.handle_describe_collection(&name).await)
            }

            _ => None,
        }
    }

    /// Pick the engine handler for a parsed `CREATE COLLECTION` / `CREATE TABLE`.
    ///
    /// The strict, columnar, key-value and timeseries handlers parse their
    /// column lists out of `sql`. The schemaless handlers take the parsed
    /// column list.
    ///
    /// A composite PRIMARY KEY is refused here on every engine but columnar,
    /// before any handler runs.
    async fn dispatch_create_collection(
        &self,
        sql: &str,
        name: &str,
        engine: Option<&str>,
        clauses: CreateClauses<'_>,
        default_engine: DefaultEngine,
    ) -> Result<QueryResult, LiteError> {
        let CreateClauses {
            columns,
            options,
            flags,
            if_not_exists,
        } = clauses;
        let name = name.to_lowercase();
        let bitemporal = wants_bitemporal(options, flags);
        let crdt = wants_crdt(options)?;
        let requested = requested_engine(engine, options);

        // A columnar collection, plain or spatial, keys a row by every key
        // column. Every other engine keys a row by one column.
        super::composite_key::refuse_unsupported_composite_key(
            requested.as_deref() == Some("columnar"),
            &super::composite_key::declared_key_of_parsed(columns),
        )?;

        if let Some(engine) = requested {
            return match engine.as_str() {
                "strict" | "document_strict" => {
                    refuse_crdt_on_engine(crdt, &engine, &name)?;
                    self.handle_create_strict(sql, &name, bitemporal).await
                }
                "columnar" => {
                    refuse_crdt_on_engine(crdt, &engine, &name)?;
                    self.handle_create_columnar(sql, &name, bitemporal).await
                }
                "kv" => {
                    refuse_crdt_on_engine(crdt, &engine, &name)?;
                    self.handle_create_kv(sql, &name, bitemporal).await
                }
                "timeseries" => {
                    refuse_crdt_on_engine(crdt, &engine, &name)?;
                    self.handle_create_timeseries(sql, &name, if_not_exists, bitemporal)
                        .await
                }
                "document" | "document_schemaless" => {
                    self.create_schemaless(&name, columns, bitemporal, crdt)
                        .await
                }
                other => Err(LiteError::Query(format!(
                    "unsupported engine '{other}' for collection '{name}'"
                ))),
            };
        }

        match default_engine {
            DefaultEngine::Strict => {
                refuse_crdt_on_engine(crdt, "strict", &name)?;
                self.handle_create_strict(sql, &name, bitemporal).await
            }
            DefaultEngine::Document => {
                self.create_schemaless(&name, columns, bitemporal, crdt)
                    .await
            }
        }
    }

    /// Create schemaless document collection `name` with its declared
    /// `columns`, bitemporal when `bitemporal` is set. `crdt` is set for
    /// `WITH (crdt=true)`.
    async fn create_schemaless(
        &self,
        name: &str,
        columns: &[(String, String)],
        bitemporal: bool,
        crdt: bool,
    ) -> Result<QueryResult, LiteError> {
        if bitemporal {
            self.handle_create_bitemporal_document(name, columns, crdt)
                .await
        } else {
            self.handle_create_document(name, columns, crdt).await
        }
    }
}

#[cfg(test)]
#[path = "creation_temporal_tests.rs"]
mod creation_temporal_tests;
