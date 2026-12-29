//! Atomic multi-document writes and conflict resolution policies.
//!
//! [`NodeDbLite::transaction`] stages every operation in one transaction
//! block and commits the block once: one storage batch under one receipt.

use std::collections::HashMap;

#[cfg(feature = "sql")]
use nodedb_types::error::NodeDbError;
use nodedb_types::error::NodeDbResult;
use nodedb_types::value::Value;

use super::super::{LockExt, NodeDbLite};
#[cfg(feature = "sql")]
use super::reserved::check_user_collection;
use crate::error::LiteError;
#[cfg(feature = "sql")]
use crate::error::TxnError;
#[cfg(feature = "sql")]
use crate::query::document_ops::unit::{
    DocumentMutation, DocumentTarget, DocumentWriteOptions, execute_admitted,
};
#[cfg(feature = "sql")]
use crate::query::txn::stage::TxnStage;
use crate::storage::engine::StorageEngine;

/// A single operation in a transaction batch.
#[derive(Debug, Clone)]
pub enum TransactionOp {
    Put {
        collection: String,
        doc_id: String,
        fields: HashMap<String, Value>,
    },
    Delete {
        collection: String,
        doc_id: String,
    },
}

impl TransactionOp {
    fn collection(&self) -> &str {
        match self {
            Self::Put { collection, .. } | Self::Delete { collection, .. } => collection,
        }
    }
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// Execute a batch of document operations atomically.
    ///
    /// Every operation stages in one transaction block. The block commits
    /// once: every row, history version, index entry and outbound delta
    /// lands in one storage batch under one receipt. A failed operation
    /// rolls the whole block back, and nothing persists.
    ///
    /// A put replaces the whole document. A delete of an absent document
    /// changes nothing. Each operation names a schemaless or strict document
    /// collection. A strict operation's `doc_id` is the row's primary key.
    /// Returns the number of operations.
    #[cfg(feature = "sql")]
    pub async fn transaction(&self, ops: &[TransactionOp]) -> NodeDbResult<u64> {
        validate(ops)?;
        if ops.is_empty() {
            return Ok(0);
        }
        let engine = &self.query_engine;
        // A put or delete names a document by id, which only the document
        // unit resolves. A columnar collection takes its writes through SQL.
        #[cfg(feature = "columnar")]
        for op in ops {
            let collection = op.collection();
            if self.columnar.schema(collection)?.is_some() {
                return Err(LiteError::from(TxnError::NotInTransactionBlock {
                    statement: format!("transaction() write to columnar collection '{collection}'"),
                })
                .into());
            }
        }
        let mut stage = TxnStage::begin(engine);
        let permit = stage.admit(engine).await?;
        for op in ops {
            let (collection, mutation, command) = match op {
                TransactionOp::Put {
                    collection,
                    doc_id,
                    fields,
                } => (
                    collection,
                    DocumentMutation::Put {
                        id: DocumentTarget::DocumentId(doc_id.clone()),
                        body: zerompk::to_msgpack_vec(&Value::Object(fields.clone())).map_err(
                            |error| LiteError::Serialization {
                                detail: format!("encode transaction put '{doc_id}': {error}"),
                            },
                        )?,
                        valid_time: Default::default(),
                    },
                    "PUT",
                ),
                TransactionOp::Delete { collection, doc_id } => (
                    collection,
                    DocumentMutation::Delete {
                        id: DocumentTarget::DocumentId(doc_id.clone()),
                    },
                    "DELETE",
                ),
            };
            execute_admitted(
                engine,
                permit,
                collection,
                vec![mutation],
                DocumentWriteOptions::local(command),
            )
            .await?;
        }
        stage.commit(engine).await?;
        u64::try_from(ops.len())
            .map_err(|_| NodeDbError::bad_request("transaction operation count exceeds u64"))
    }

    /// Set conflict resolution policy for a collection.
    ///
    /// Policies are evaluated on sync when Origin rejects a delta.
    /// Available policies from `nodedb-crdt::PolicyRegistry`:
    /// - LastWriterWins (default)
    /// - RenameSuffix
    /// - CascadeDefer
    /// - EscalateToDlq
    pub fn set_conflict_policy(&self, collection: &str, policy: nodedb_crdt::CollectionPolicy) {
        let mut crdt = self.crdt.lock_or_recover();
        crdt.set_policy(collection, policy);
    }
}

/// Refuse a batch with an operation that names no document.
#[cfg(feature = "sql")]
fn validate(ops: &[TransactionOp]) -> NodeDbResult<()> {
    for (i, op) in ops.iter().enumerate() {
        check_user_collection(op.collection())?;
        match op {
            TransactionOp::Put {
                collection,
                doc_id,
                fields,
            } => {
                if doc_id.is_empty() {
                    return Err(NodeDbError::bad_request(format!(
                        "transaction op {i}: Put requires non-empty doc_id"
                    )));
                }
                if collection.is_empty() {
                    return Err(NodeDbError::bad_request(format!(
                        "transaction op {i}: Put requires non-empty collection"
                    )));
                }
                if fields.is_empty() {
                    return Err(NodeDbError::bad_request(format!(
                        "transaction op {i}: Put requires at least one field"
                    )));
                }
            }
            TransactionOp::Delete { collection, doc_id } => {
                if doc_id.is_empty() || collection.is_empty() {
                    return Err(NodeDbError::bad_request(format!(
                        "transaction op {i}: Delete requires non-empty collection and doc_id"
                    )));
                }
            }
        }
    }
    Ok(())
}
