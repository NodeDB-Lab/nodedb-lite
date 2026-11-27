// SPDX-License-Identifier: Apache-2.0

//! The reserved-collection check for DDL statements.
//!
//! A DDL statement never names a reserved collection. Each check here runs
//! before its statement does anything.

use nodedb_sql::ddl_ast::statement::CollectionStmt;

use crate::error::LiteError;
use crate::nodedb::collection::check_user_collection;

use super::search_index::SearchIndexStatement;
use super::sorted_index::SortedIndexStatement;

/// The collection a collection DDL statement names. `None` for a statement
/// that names no collection, such as a sequence statement.
fn collection_stmt_target(statement: &CollectionStmt) -> Option<&str> {
    match statement {
        CollectionStmt::CreateCollection { name, .. }
        | CollectionStmt::CreateTable { name, .. }
        | CollectionStmt::DropCollection { name, .. }
        | CollectionStmt::UndropCollection { name }
        | CollectionStmt::AlterCollection { name, .. }
        | CollectionStmt::DescribeCollection { name } => Some(name),
        CollectionStmt::CreateIndex { collection, .. }
        | CollectionStmt::Reindex { collection, .. } => Some(collection),
        CollectionStmt::DropIndex { collection, .. }
        | CollectionStmt::ShowIndexes { collection } => collection.as_deref(),
        CollectionStmt::ShowCollections
        | CollectionStmt::CreateSequence { .. }
        | CollectionStmt::DropSequence { .. }
        | CollectionStmt::AlterSequence { .. }
        | CollectionStmt::DescribeSequence { .. }
        | CollectionStmt::ShowSequences => None,
    }
}

/// Refuse a collection DDL statement that names a reserved collection.
pub(super) fn check_collection_stmt(statement: &CollectionStmt) -> Result<(), LiteError> {
    match collection_stmt_target(statement) {
        Some(name) => check_user_collection(name),
        None => Ok(()),
    }
}

/// Refuse a `CREATE SEARCH INDEX` on a reserved collection.
pub(super) fn check_search_index(statement: &SearchIndexStatement) -> Result<(), LiteError> {
    match statement {
        SearchIndexStatement::Create { collection, .. } => check_user_collection(collection),
        SearchIndexStatement::Drop { .. } => Ok(()),
    }
}

/// Refuse a `CREATE SORTED INDEX` on a reserved collection.
pub(super) fn check_sorted_index(statement: &SortedIndexStatement) -> Result<(), LiteError> {
    match statement {
        SortedIndexStatement::Create(create) => check_user_collection(&create.collection),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collection_ddl_on_a_reserved_name_is_refused() {
        for sql in [
            "CREATE COLLECTION __edges__g",
            "DROP COLLECTION __edges__g",
            "CREATE INDEX idx ON __edges__g (src)",
        ] {
            let Some(Ok(nodedb_sql::ddl_ast::statement::NodedbStatement::Collection(statement))) =
                nodedb_sql::ddl_ast::parse(sql)
            else {
                panic!("{sql} parses as collection DDL");
            };
            assert!(
                matches!(
                    check_collection_stmt(&statement),
                    Err(LiteError::ReservedCollection { .. })
                ),
                "{sql}"
            );
        }
    }

    #[test]
    fn collection_ddl_on_a_user_name_passes() {
        let Some(Ok(nodedb_sql::ddl_ast::statement::NodedbStatement::Collection(statement))) =
            nodedb_sql::ddl_ast::parse("CREATE COLLECTION notes")
        else {
            panic!("CREATE COLLECTION parses as collection DDL");
        };
        assert!(check_collection_stmt(&statement).is_ok());
    }
}
