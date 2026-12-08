// SPDX-License-Identifier: Apache-2.0

//! SQL sessions with transaction blocks.
//!
//! A [`LiteSession`] runs SQL as a PostgreSQL session does. Outside a block
//! each statement commits on its own. `BEGIN` opens a block. Its schemaless
//! document, strict, columnar-family, KV and vector writes stay private to
//! the session until `COMMIT` publishes them in one storage batch. `ROLLBACK`, or
//! dropping the session, discards them.
//!
//! Every entry point returns [`NodeDbResult`]. A transaction-block error
//! carries the [`ErrorCode`](nodedb_types::error::ErrorCode) of its SQLSTATE.
//!
//! The block takes the database's single writer admission at its first write
//! and holds it until it ends. Writers in other tasks wait for it. A write
//! through any other entry point on the task that drives the block fails
//! with SQLSTATE `25000`, so run every write of an open block through its
//! session, or through the document, vector, text and graph calls of its
//! [`Transaction`].

use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::{LiteError, TxnError};
use crate::nodedb::NodeDbLite;
use crate::query::txn::control::{TxnControl, classify};
use crate::query::txn::execute::command_result;
use crate::query::txn::stage::TxnStage;
use crate::storage::engine::StorageEngine;

/// Where a session stands, as PostgreSQL's ready-for-query status names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnStatus {
    /// No block is open. Each statement commits on its own.
    Idle,
    /// A block is open, and its statements stage their writes.
    InBlock,
    /// An error aborted the open block. Only `ROLLBACK` or
    /// `ROLLBACK TO SAVEPOINT` runs.
    Failed,
}

pub(super) enum SessionState {
    Idle,
    InBlock(TxnStage),
    Failed(TxnStage),
}

/// A SQL session of one [`NodeDbLite`].
pub struct LiteSession<'db, S: StorageEngine> {
    pub(super) db: &'db NodeDbLite<S>,
    pub(super) state: SessionState,
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// A SQL session with no open block.
    pub fn session(&self) -> LiteSession<'_, S> {
        LiteSession {
            db: self,
            state: SessionState::Idle,
        }
    }

    /// A session with an open transaction block.
    ///
    /// [`Transaction::commit`] publishes its writes in one storage batch.
    /// [`Transaction::rollback`], or dropping it, discards them.
    pub fn begin(&self) -> Transaction<'_, S> {
        let mut session = self.session();
        session.state = SessionState::InBlock(TxnStage::begin(&self.query_engine));
        Transaction { session }
    }
}

impl<S: StorageEngine> LiteSession<'_, S> {
    /// Where the session stands.
    pub fn status(&self) -> TxnStatus {
        match self.state {
            SessionState::Idle => TxnStatus::Idle,
            SessionState::InBlock(_) => TxnStatus::InBlock,
            SessionState::Failed(_) => TxnStatus::Failed,
        }
    }

    /// Run one SQL statement in this session.
    ///
    /// `params` binds `$1`, `$2`, … in `sql`, as [`NodeDbLite`]'s
    /// `execute_sql` binds them. An error inside a block aborts the block.
    /// Each later statement then fails with SQLSTATE `25P02` until
    /// `ROLLBACK` or `ROLLBACK TO SAVEPOINT`.
    ///
    /// A transaction-block error carries the code of its SQLSTATE.
    pub async fn execute_sql(&mut self, sql: &str, params: &[Value]) -> NodeDbResult<QueryResult> {
        self.run(sql, params).await.map_err(NodeDbError::from)
    }

    async fn run(&mut self, sql: &str, params: &[Value]) -> Result<QueryResult, LiteError> {
        if let Some(control) = classify(sql) {
            return self.control(control).await;
        }
        let db = self.db;
        match &mut self.state {
            SessionState::Idle => {
                Box::pin(db.query_engine.execute_sql_with_params(sql, params)).await
            }
            SessionState::Failed(_) => Err(TxnError::InFailedBlock.into()),
            SessionState::InBlock(stage) => {
                let result = Box::pin(db.query_engine.execute_in_block(stage, sql, params)).await;
                if result.is_err() {
                    self.abort();
                }
                result
            }
        }
    }

    async fn control(&mut self, control: TxnControl) -> Result<QueryResult, LiteError> {
        let db = self.db;
        match control {
            TxnControl::Begin(modes) => {
                if let Some(detail) = modes.refusal("BEGIN") {
                    return self.fail_in_block(TxnError::UnsupportedMode { detail });
                }
                match self.state {
                    SessionState::Idle => {
                        self.state = SessionState::InBlock(TxnStage::begin(&db.query_engine));
                    }
                    // A BEGIN inside a block leaves the block as it is.
                    SessionState::InBlock(_) => {}
                    SessionState::Failed(_) => return Err(TxnError::InFailedBlock.into()),
                }
                Ok(command_result("BEGIN"))
            }
            TxnControl::Commit => match std::mem::replace(&mut self.state, SessionState::Idle) {
                SessionState::Idle => Ok(command_result("COMMIT")),
                SessionState::InBlock(stage) => {
                    stage.commit(&db.query_engine).await?;
                    Ok(command_result("COMMIT"))
                }
                // COMMIT of an aborted block rolls it back, as PostgreSQL does.
                SessionState::Failed(stage) => {
                    stage.rollback()?;
                    Ok(command_result("ROLLBACK"))
                }
            },
            TxnControl::CommitChain => {
                match std::mem::replace(&mut self.state, SessionState::Idle) {
                    SessionState::Idle => Ok(command_result("COMMIT")),
                    SessionState::InBlock(stage) => {
                        stage.commit(&db.query_engine).await?;
                        self.state = SessionState::InBlock(TxnStage::begin(&db.query_engine));
                        Ok(command_result("COMMIT"))
                    }
                    SessionState::Failed(stage) => {
                        stage.rollback()?;
                        self.state = SessionState::InBlock(TxnStage::begin(&db.query_engine));
                        Ok(command_result("ROLLBACK"))
                    }
                }
            }
            TxnControl::Rollback => match std::mem::replace(&mut self.state, SessionState::Idle) {
                SessionState::Idle => Ok(command_result("ROLLBACK")),
                SessionState::InBlock(stage) | SessionState::Failed(stage) => {
                    stage.rollback()?;
                    Ok(command_result("ROLLBACK"))
                }
            },
            TxnControl::RollbackChain => {
                match std::mem::replace(&mut self.state, SessionState::Idle) {
                    SessionState::Idle => Ok(command_result("ROLLBACK")),
                    SessionState::InBlock(stage) | SessionState::Failed(stage) => {
                        stage.rollback()?;
                        self.state = SessionState::InBlock(TxnStage::begin(&db.query_engine));
                        Ok(command_result("ROLLBACK"))
                    }
                }
            }
            TxnControl::Savepoint(name) => {
                let result = match &mut self.state {
                    SessionState::Idle => {
                        return Err(TxnError::NoActiveBlock {
                            command: "SAVEPOINT",
                        }
                        .into());
                    }
                    SessionState::Failed(_) => return Err(TxnError::InFailedBlock.into()),
                    SessionState::InBlock(stage) => stage.savepoint(name),
                };
                self.finish_in_block(result, "SAVEPOINT")
            }
            TxnControl::Release(name) => {
                let result = match &mut self.state {
                    SessionState::Idle => {
                        return Err(TxnError::NoActiveBlock {
                            command: "RELEASE SAVEPOINT",
                        }
                        .into());
                    }
                    SessionState::Failed(_) => return Err(TxnError::InFailedBlock.into()),
                    SessionState::InBlock(stage) => stage.release(&name),
                };
                self.finish_in_block(result, "RELEASE")
            }
            TxnControl::RollbackTo(name) => self.rollback_to(&name),
        }
    }

    /// `ROLLBACK TO SAVEPOINT name`. It recovers an aborted block.
    fn rollback_to(&mut self, name: &str) -> Result<QueryResult, LiteError> {
        match std::mem::replace(&mut self.state, SessionState::Idle) {
            SessionState::Idle => Err(TxnError::NoActiveBlock {
                command: "ROLLBACK TO SAVEPOINT",
            }
            .into()),
            SessionState::InBlock(mut stage) | SessionState::Failed(mut stage) => {
                match stage.rollback_to(name) {
                    Ok(()) => {
                        self.state = SessionState::InBlock(stage);
                        Ok(command_result("ROLLBACK"))
                    }
                    Err(error) => {
                        self.state = SessionState::Failed(stage);
                        Err(error)
                    }
                }
            }
        }
    }

    /// `result` of a statement inside a block. An error aborts the block.
    fn finish_in_block(
        &mut self,
        result: Result<(), LiteError>,
        tag: &str,
    ) -> Result<QueryResult, LiteError> {
        match result {
            Ok(()) => Ok(command_result(tag)),
            Err(error) => {
                self.abort();
                Err(error)
            }
        }
    }

    /// Refuse a statement with `error`. Inside a block the error aborts it.
    fn fail_in_block(&mut self, error: TxnError) -> Result<QueryResult, LiteError> {
        self.abort();
        Err(error.into())
    }

    /// The open block's stage, for one call of the block's Rust API. An
    /// aborted block fails with SQLSTATE `25P02`.
    pub(super) fn stage_mut(&mut self) -> Result<&mut TxnStage, LiteError> {
        match &mut self.state {
            SessionState::InBlock(stage) => Ok(stage),
            SessionState::Failed(_) => Err(TxnError::InFailedBlock.into()),
            SessionState::Idle => Err(TxnError::NoActiveBlock {
                command: "a Transaction call",
            }
            .into()),
        }
    }

    /// `result` of one call of the block's Rust API. An error aborts the
    /// block, as an error of a SQL statement does.
    pub(super) fn settle<T, E: Into<NodeDbError>>(
        &mut self,
        result: Result<T, E>,
    ) -> NodeDbResult<T> {
        if result.is_err() {
            self.abort();
        }
        result.map_err(Into::into)
    }

    /// Move an open block to the aborted state. Its staged writes stay
    /// until `ROLLBACK`, so `ROLLBACK TO SAVEPOINT` can recover them.
    fn abort(&mut self) {
        self.state = match std::mem::replace(&mut self.state, SessionState::Idle) {
            SessionState::InBlock(stage) => SessionState::Failed(stage),
            other => other,
        };
    }
}

/// An open transaction block of one [`NodeDbLite`].
///
/// Dropping it without [`Self::commit`] rolls it back.
pub struct Transaction<'db, S: StorageEngine> {
    pub(super) session: LiteSession<'db, S>,
}

impl<S: StorageEngine> Transaction<'_, S> {
    /// Where the block stands: [`TxnStatus::InBlock`], or
    /// [`TxnStatus::Failed`] after an error.
    pub fn status(&self) -> TxnStatus {
        self.session.status()
    }

    /// Run one SQL statement inside the block.
    ///
    /// `SAVEPOINT`, `RELEASE SAVEPOINT` and `ROLLBACK TO SAVEPOINT` run. A
    /// statement that opens or ends the block is refused: call
    /// [`Self::commit`] or [`Self::rollback`].
    pub async fn execute_sql(&mut self, sql: &str, params: &[Value]) -> NodeDbResult<QueryResult> {
        if let Some(
            control @ (TxnControl::Begin(_)
            | TxnControl::Commit
            | TxnControl::CommitChain
            | TxnControl::Rollback
            | TxnControl::RollbackChain),
        ) = classify(sql)
        {
            return Err(LiteError::from(TxnError::OwnedBlock {
                statement: crate::query::txn::execute::command(&control).to_owned(),
            })
            .into());
        }
        self.session.execute_sql(sql, params).await
    }

    /// Publish the block's writes in one storage batch under one receipt.
    ///
    /// A block an error aborted rolls back and fails with SQLSTATE `25P02`.
    pub async fn commit(mut self) -> NodeDbResult<()> {
        let db = self.session.db;
        let result = match std::mem::replace(&mut self.session.state, SessionState::Idle) {
            SessionState::InBlock(stage) => stage.commit(&db.query_engine).await,
            SessionState::Failed(stage) => stage
                .rollback()
                .and(Err(LiteError::from(TxnError::InFailedBlock))),
            SessionState::Idle => Ok(()),
        };
        result.map_err(NodeDbError::from)
    }

    /// Discard the block's writes.
    pub async fn rollback(mut self) -> NodeDbResult<()> {
        let result = match std::mem::replace(&mut self.session.state, SessionState::Idle) {
            SessionState::InBlock(stage) | SessionState::Failed(stage) => stage.rollback(),
            SessionState::Idle => Ok(()),
        };
        result.map_err(NodeDbError::from)
    }
}
