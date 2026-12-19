// SPDX-License-Identifier: Apache-2.0
//! SQL KV statements prepare one candidate and reply under ordered admission.
use super::adapter::LiteFut;
use crate::error::LiteError;
use crate::query::document_ops::unit::DocumentWriteOptions;
use crate::query::engine::LiteQueryEngine;
use crate::query::kv_ops::writes::statement::{self, Targets};
use crate::storage::engine::StorageEngine;
use nodedb_physical::physical_plan::UpdateValue;
use nodedb_sql::types::filter::Filter;
use nodedb_sql::types::{ResolvedReturning, SqlValue};
use nodedb_sql::types_expr::SqlExpr;

fn targets(filters: &[Filter], keys: &[SqlValue]) -> Result<Targets, LiteError> {
    if keys.is_empty() || !filters.is_empty() {
        Ok(Targets::Matching(filters.to_vec()))
    } else {
        // `key = NULL` is unknown for every row, so a NULL key names none.
        Ok(Targets::Keys(
            keys.iter()
                .filter(|key| !matches!(key, SqlValue::Null))
                .map(super::kv::sql_value_raw_bytes)
                .collect::<Result<_, _>>()?,
        ))
    }
}

pub(super) fn lower_kv_delete<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: &str,
    filters: &[Filter],
    target_keys: &[SqlValue],
    returning: Option<&ResolvedReturning>,
) -> Result<LiteFut<'a>, LiteError> {
    let targets = targets(filters, target_keys)?;
    let collection = collection.to_owned();
    let returning = returning.cloned();
    Ok(Box::pin(async move {
        let write_check = engine.rls_write_check(&collection, crate::auth::RlsOp::Delete)?;
        statement::modify(
            engine,
            &collection,
            targets,
            None,
            true,
            DocumentWriteOptions::sql_with_rls("DELETE", returning.as_ref(), &write_check),
        )
        .await
    }))
}

pub(super) fn lower_kv_update<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: &str,
    assignments: &[(String, SqlExpr)],
    filters: &[Filter],
    target_keys: &[SqlValue],
    returning: Option<&ResolvedReturning>,
) -> Result<LiteFut<'a>, LiteError> {
    let targets = targets(filters, target_keys)?;
    let updates = assignments
        .iter()
        .map(|(field, expression)| {
            let value = match expression {
                SqlExpr::Literal(literal) => {
                    let value = crate::query::filter_convert::sql_value_to_value(literal)?;
                    UpdateValue::Literal(nodedb_types::value_to_msgpack(&value).map_err(
                        |error| LiteError::Serialization {
                            detail: format!("encode UPDATE field '{field}': {error}"),
                        },
                    )?)
                }
                other => UpdateValue::Expr(crate::query::expr_convert::convert_sql_expr(other)?),
            };
            Ok((field.clone(), value))
        })
        .collect::<Result<Vec<_>, LiteError>>()?;
    let collection = collection.to_owned();
    let returning = returning.cloned();
    Ok(Box::pin(async move {
        let write_check = engine.rls_write_check(&collection, crate::auth::RlsOp::Update)?;
        statement::modify(
            engine,
            &collection,
            targets,
            Some(&updates),
            true,
            DocumentWriteOptions::sql_with_rls("UPDATE", returning.as_ref(), &write_check),
        )
        .await
    }))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_client::NodeDb;
    use nodedb_types::value::Value;

    use crate::sync::{PendingKvOp, PendingKvWrite};
    use crate::{NodeDbLite, PagedbStorageMem};

    async fn open_db() -> Arc<NodeDbLite<PagedbStorageMem>> {
        let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
        let db = NodeDbLite::open(storage).await.expect("open");
        for sql in [
            "CREATE COLLECTION items (key TEXT PRIMARY KEY, n INT, label TEXT) \
             WITH (engine='kv')",
            "INSERT INTO items (key, n, label) VALUES ('i1', 1, 'one')",
            "INSERT INTO items (key, n, label) VALUES ('i2', 2, 'two')",
            "INSERT INTO items (key, n, label) VALUES ('i3', 3, 'three')",
        ] {
            db.execute_sql(sql, &[])
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        db
    }

    async fn queued(db: &NodeDbLite<PagedbStorageMem>) -> Vec<PendingKvWrite> {
        db.kv_outbound
            .as_ref()
            .expect("sync on opens the KV queue")
            .drain(usize::MAX)
            .await
            .expect("drain")
            .into_iter()
            .map(|(_, write)| write)
            .collect()
    }

    async fn rows(db: &NodeDbLite<PagedbStorageMem>, sql: &str) -> Vec<Vec<Value>> {
        db.execute_sql(sql, &[])
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .rows
    }

    #[tokio::test]
    async fn a_predicate_update_changes_and_syncs_only_the_matching_rows() {
        let db = open_db().await;
        let before = queued(&db).await.len();

        let r = db
            .execute_sql("UPDATE items SET label = 'big' WHERE n >= 2", &[])
            .await
            .expect("update");
        assert_eq!(r.rows_affected, 2);

        assert_eq!(
            rows(&db, "SELECT key, label FROM items ORDER BY key").await,
            vec![
                vec![Value::String("i1".into()), Value::String("one".into())],
                vec![Value::String("i2".into()), Value::String("big".into())],
                vec![Value::String("i3".into()), Value::String("big".into())],
            ]
        );
        let pushed: Vec<Vec<u8>> = queued(&db).await[before..]
            .iter()
            .map(|w| {
                assert!(matches!(w.op, PendingKvOp::Put { .. }));
                w.key.clone()
            })
            .collect();
        assert_eq!(pushed, vec![b"i2".to_vec(), b"i3".to_vec()]);
    }

    #[tokio::test]
    async fn a_predicate_delete_removes_and_syncs_only_the_matching_rows() {
        let db = open_db().await;
        let before = queued(&db).await.len();

        let r = db
            .execute_sql("DELETE FROM items WHERE label = 'two'", &[])
            .await
            .expect("delete");
        assert_eq!(r.rows_affected, 1);

        assert_eq!(
            rows(&db, "SELECT key FROM items ORDER BY key").await,
            vec![
                vec![Value::String("i1".into())],
                vec![Value::String("i3".into())],
            ]
        );
        let pushed = queued(&db).await;
        assert_eq!(pushed.len(), before + 1);
        assert_eq!(pushed[before].key, b"i2".to_vec());
        assert_eq!(pushed[before].op, PendingKvOp::Delete);
    }

    #[tokio::test]
    async fn a_predicate_matching_nothing_writes_nothing() {
        let db = open_db().await;
        let before = queued(&db).await.len();
        let r = db
            .execute_sql("DELETE FROM items WHERE n > 100", &[])
            .await
            .expect("delete");
        assert_eq!(r.rows_affected, 0);
        assert_eq!(queued(&db).await.len(), before);
    }

    #[tokio::test]
    async fn an_update_expression_evaluates_against_the_pre_image() {
        let db = open_db().await;
        let r = db
            .execute_sql("UPDATE items SET n = n + 10 WHERE key = 'i1'", &[])
            .await
            .expect("update expression");
        assert_eq!(r.rows_affected, 1);
        assert_eq!(
            rows(&db, "SELECT n FROM items WHERE key = 'i1'").await,
            vec![vec![Value::Integer(11)]]
        );
    }
}
