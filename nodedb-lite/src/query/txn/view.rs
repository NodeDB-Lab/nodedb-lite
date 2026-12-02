// SPDX-License-Identifier: Apache-2.0

//! A transaction block's own writes merged over the published rows it reads.
//!
//! Only reads of the block's session pass through here. Every other reader
//! reads published state.

use std::collections::BTreeMap;

use loro::LoroValue;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::document_rows;

use super::block::TxnBlock;

/// The staged rows of `collection` a current read inside `txn` merges.
///
/// `None` outside a block, and for a collection the block never wrote.
pub(crate) fn staged(
    txn: Option<&TxnBlock>,
    collection: &str,
) -> Result<Option<CandidateRows>, LiteError> {
    match txn {
        Some(block) => block.candidate_rows(collection),
        None => Ok(None),
    }
}

/// The rows of one schemaless collection that a block's staged writes touched.
pub(crate) struct CandidateRows {
    rows: BTreeMap<String, Option<LoroValue>>,
}

impl CandidateRows {
    pub(crate) fn new(rows: BTreeMap<String, Option<LoroValue>>) -> Self {
        Self { rows }
    }

    /// `published` documents with the block's writes merged over them, in id
    /// order. Own inserts appear, own updates replace, own deletes vanish.
    pub(crate) fn overlay_documents(
        &self,
        published: Vec<(String, LoroValue)>,
    ) -> Vec<(String, LoroValue)> {
        let mut merged: BTreeMap<String, LoroValue> = published
            .into_iter()
            .filter(|(id, _)| !self.rows.contains_key(id))
            .collect();
        for (id, row) in &self.rows {
            if let Some(row) = row {
                merged.insert(id.clone(), row.clone());
            }
        }
        merged.into_iter().collect()
    }

    /// A schemaless scan result with the block's writes merged over it.
    ///
    /// `published` holds native document envelopes with the id in column 0.
    /// The merged rows stay in id order, as a published scan lists them.
    pub(crate) fn overlay_result(
        &self,
        published: QueryResult,
        identity_column: &str,
    ) -> Result<QueryResult, LiteError> {
        let mut rows: BTreeMap<String, Vec<Value>> = BTreeMap::new();
        for row in published.rows {
            let Some(Value::String(id)) = row.first() else {
                return Err(LiteError::Serialization {
                    detail: "a schemaless scan row holds no text id in column 0".into(),
                });
            };
            if !self.rows.contains_key(id) {
                rows.insert(id.clone(), row);
            }
        }
        for (id, row) in &self.rows {
            if let Some(row) = row {
                rows.insert(id.clone(), document_rows::crdt_row(id, row)?);
            }
        }
        let columns = if published.columns.is_empty() {
            document_rows::columns_for(identity_column)
        } else {
            published.columns
        };
        Ok(QueryResult {
            columns,
            rows: rows.into_values().collect(),
            rows_affected: published.rows_affected,
            command: published.command,
        })
    }
}

/// The point read of row `id` of `collection` with the block's write over
/// it. `None` outside a block, or when the block never touched the row, so
/// the published read answers.
pub(crate) fn staged_point(
    txn: Option<&TxnBlock>,
    collection: &str,
    id: &str,
    identity_column: &str,
) -> Result<Option<QueryResult>, LiteError> {
    let Some(block) = txn else {
        return Ok(None);
    };
    let Some(row) = block.touched(collection, id)? else {
        return Ok(None);
    };
    point_result(id, row.as_ref(), identity_column).map(Some)
}

/// A schemaless point read result holding `row`, or no row for a deleted one.
fn point_result(
    id: &str,
    row: Option<&LoroValue>,
    identity_column: &str,
) -> Result<QueryResult, LiteError> {
    Ok(QueryResult {
        columns: document_rows::columns_for(identity_column),
        rows: row
            .map(|row| document_rows::crdt_row(id, row))
            .transpose()?
            .into_iter()
            .collect(),
        rows_affected: 0,
        command: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn doc(n: i64) -> LoroValue {
        LoroValue::Map(
            std::collections::HashMap::from([("n".to_owned(), LoroValue::I64(n))]).into(),
        )
    }

    fn candidates() -> CandidateRows {
        CandidateRows::new(BTreeMap::from([
            ("b".to_owned(), Some(doc(20))),
            ("c".to_owned(), None),
            ("d".to_owned(), Some(doc(4))),
        ]))
    }

    #[test]
    fn own_insert_update_and_delete_merge_over_published_rows() {
        let published = vec![
            ("a".to_owned(), doc(1)),
            ("b".to_owned(), doc(2)),
            ("c".to_owned(), doc(3)),
        ];
        let merged = candidates().overlay_documents(published);
        let ids: Vec<_> = merged.iter().map(|(id, _)| id.as_str()).collect();
        assert_eq!(ids, ["a", "b", "d"]);
        assert_eq!(merged[1].1, doc(20));
    }

    #[test]
    fn a_scan_result_keeps_id_order_and_drops_own_deletes() {
        let published = QueryResult {
            columns: document_rows::columns(),
            rows: vec![
                document_rows::crdt_row("a", &doc(1)).expect("row"),
                document_rows::crdt_row("c", &doc(3)).expect("row"),
            ],
            rows_affected: 0,
            command: None,
        };
        let merged = candidates()
            .overlay_result(published, "id")
            .expect("overlay");
        let ids: Vec<_> = merged.rows.iter().map(|row| row[0].clone()).collect();
        assert_eq!(
            ids,
            [
                Value::String("a".into()),
                Value::String("b".into()),
                Value::String("d".into())
            ]
        );
    }

    #[test]
    fn a_point_read_holds_the_candidate_row_or_none() {
        assert!(point_result("c", None, "id").expect("read").rows.is_empty());
        let row = point_result("b", Some(&doc(20)), "id").expect("read");
        assert_eq!(row.columns, document_rows::columns());
        assert_eq!(row.rows.len(), 1);
        let custom = point_result("b", Some(&doc(20)), "sku").expect("custom read");
        assert_eq!(custom.columns, document_rows::columns_for("sku"));
        assert!(
            staged_point(None, "docs", "b", "id")
                .expect("read")
                .is_none()
        );
    }
}
