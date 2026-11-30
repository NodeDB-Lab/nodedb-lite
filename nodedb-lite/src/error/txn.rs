// SPDX-License-Identifier: Apache-2.0

//! Transaction-block errors, each with the SQLSTATE PostgreSQL gives it.

use nodedb_types::error::{ErrorCode, NodeDbError};

/// A statement refused by the state of its transaction block.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TxnError {
    /// A statement ran in a block that an earlier error aborted. SQLSTATE
    /// `25P02`. Only `ROLLBACK` or `ROLLBACK TO SAVEPOINT` leaves the state.
    #[error("current transaction is aborted, commands ignored until end of transaction block")]
    InFailedBlock,

    /// A savepoint command ran outside a transaction block. SQLSTATE `25P01`.
    /// `command` names it, such as `SAVEPOINT` or `RELEASE SAVEPOINT`.
    #[error("{command} can only be used in transaction blocks")]
    NoActiveBlock { command: &'static str },

    /// `RELEASE` or `ROLLBACK TO` named a savepoint the block does not hold.
    /// SQLSTATE `3B001`.
    #[error("savepoint \"{name}\" does not exist")]
    UnknownSavepoint { name: String },

    /// A statement that the block cannot stage ran inside it. SQLSTATE
    /// `25001`. The text matches Origin's refusal.
    #[error("{statement} cannot run inside a transaction block")]
    NotInTransactionBlock { statement: String },

    /// `BEGIN` named a mode Lite does not run, such as `DEFERRABLE`.
    /// SQLSTATE `0A000`.
    #[error("{detail}")]
    UnsupportedMode { detail: String },

    /// A transaction-control statement reached an entry point that holds no
    /// session state. SQLSTATE `0A000`.
    #[error(
        "'{statement}' needs session state. Open a block with NodeDbLite::begin(), \
         or run the statement through NodeDbLite::session()"
    )]
    RequiresSession { statement: String },

    /// A statement that opens or ends a block ran through a
    /// [`Transaction`](crate::nodedb::Transaction), which owns its block.
    /// SQLSTATE `25000`.
    #[error(
        "'{statement}' cannot run through a Transaction, which owns its block. \
         Call Transaction::commit() or Transaction::rollback()"
    )]
    OwnedBlock { statement: String },

    /// A statement of a block reached the block's staged state while another
    /// statement of the same block held it. SQLSTATE `XX000`.
    #[error(
        "the transaction block's staged writes are in use by another statement of the block. \
         Run the block's statements one after another"
    )]
    StageBusy,

    /// A write through an entry point outside the open block ran on the
    /// task that drives the block. The block holds the write lock, so the
    /// write would wait for itself. SQLSTATE `25000`.
    #[error(
        "a write outside the open transaction cannot run while it holds the write lock. \
         Run it through the Transaction, or commit or roll back first"
    )]
    WriteOutsideBlock,

    /// Concurrent commits invalidated the snapshot a transaction block read
    /// before its first write. SQLSTATE `40001`.
    #[error("{detail}")]
    SerializationFailure { detail: String },
}

impl TxnError {
    /// The SQLSTATE PostgreSQL reports for this error.
    pub fn sqlstate(&self) -> &'static str {
        match self {
            Self::InFailedBlock => "25P02",
            Self::NoActiveBlock { .. } => "25P01",
            Self::UnknownSavepoint { .. } => "3B001",
            Self::NotInTransactionBlock { .. } => "25001",
            Self::OwnedBlock { .. } | Self::WriteOutsideBlock => "25000",
            Self::UnsupportedMode { .. } | Self::RequiresSession { .. } => "0A000",
            Self::StageBusy => "XX000",
            Self::SerializationFailure { .. } => "40001",
        }
    }
}

/// The public error for `error`, with the code of its SQLSTATE.
pub(super) fn txn_error(error: TxnError) -> NodeDbError {
    let message = error.to_string();
    match error {
        TxnError::InFailedBlock => NodeDbError::transaction_aborted(),
        TxnError::NoActiveBlock { command } => NodeDbError::no_active_transaction(command),
        TxnError::UnknownSavepoint { name } => NodeDbError::unknown_savepoint(name),
        TxnError::NotInTransactionBlock { .. } => NodeDbError::active_sql_transaction(message),
        TxnError::OwnedBlock { .. } | TxnError::WriteOutsideBlock => {
            NodeDbError::invalid_transaction_state(message)
        }
        TxnError::UnsupportedMode { .. } | TxnError::RequiresSession { .. } => {
            NodeDbError::from_wire(ErrorCode::SQL_NOT_ENABLED, message)
        }
        TxnError::StageBusy => NodeDbError::from_wire(ErrorCode::INTERNAL, message),
        TxnError::SerializationFailure { .. } => {
            NodeDbError::from_wire(ErrorCode::WRITE_CONFLICT, message)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_error_keeps_its_sqlstate_and_postgres_text() {
        assert_eq!(TxnError::InFailedBlock.sqlstate(), "25P02");
        assert_eq!(
            TxnError::NoActiveBlock {
                command: "SAVEPOINT"
            }
            .to_string(),
            "SAVEPOINT can only be used in transaction blocks"
        );
        assert_eq!(
            TxnError::UnknownSavepoint { name: "s1".into() }.to_string(),
            "savepoint \"s1\" does not exist"
        );
        let refused = TxnError::NotInTransactionBlock {
            statement: "TRUNCATE".into(),
        };
        assert_eq!(
            refused.to_string(),
            "TRUNCATE cannot run inside a transaction block"
        );
        assert_eq!(txn_error(refused).code(), ErrorCode::ACTIVE_SQL_TRANSACTION);
    }

    #[test]
    fn each_block_error_maps_to_its_own_code() {
        for (error, code) in [
            (
                TxnError::InFailedBlock,
                ErrorCode::IN_FAILED_SQL_TRANSACTION,
            ),
            (
                TxnError::NoActiveBlock {
                    command: "SAVEPOINT",
                },
                ErrorCode::NO_ACTIVE_SQL_TRANSACTION,
            ),
            (
                TxnError::UnknownSavepoint { name: "s1".into() },
                ErrorCode::INVALID_SAVEPOINT_SPECIFICATION,
            ),
            (
                TxnError::WriteOutsideBlock,
                ErrorCode::INVALID_TRANSACTION_STATE,
            ),
            (
                TxnError::SerializationFailure {
                    detail: "concurrent commit".into(),
                },
                ErrorCode::WRITE_CONFLICT,
            ),
        ] {
            let text = error.to_string();
            let mapped = txn_error(error);
            assert_eq!(mapped.code(), code, "{text}");
            assert!(mapped.to_string().contains(&text), "{mapped} lacks {text}");
        }
        assert_eq!(
            TxnError::SerializationFailure {
                detail: "concurrent commit".into(),
            }
            .sqlstate(),
            "40001"
        );
    }

    #[test]
    fn a_session_refusal_names_the_session_entry_points() {
        let text = TxnError::RequiresSession {
            statement: "BEGIN".into(),
        }
        .to_string();
        assert!(text.contains("NodeDbLite::begin()"), "{text}");
        assert!(text.contains("NodeDbLite::session()"), "{text}");
    }
}
