// SPDX-License-Identifier: Apache-2.0

//! The class of each graph-engine and strict-codec error.
//!
//! Both enums are `#[non_exhaustive]`, so a variant added upstream takes the
//! class of its kind's fallback arm until it gets its own.

#[cfg(feature = "graph")]
use nodedb_graph::GraphError;
use nodedb_strict::StrictError;

use super::LiteError;

#[cfg(feature = "graph")]
impl From<GraphError> for LiteError {
    fn from(e: GraphError) -> Self {
        let detail = e.to_string();
        match e {
            // An id space past its fixed bound. `54000`.
            GraphError::LabelOverflow { .. } | GraphError::NodeOverflow { .. } => {
                Self::ProgramLimitExceeded { detail }
            }
            // The memory governor refused the reservation. The caller retries.
            GraphError::MemoryBudget(_) => Self::Backpressure { detail },
            // A rebuild that lost to a concurrent change. Running it again can succeed.
            GraphError::RebuildInProgress
            | GraphError::RebuildSuperseded
            | GraphError::RebuildJournalOverflow { .. }
            | GraphError::RebuildReplayDiverged { .. } => Self::RetryableRefusal { detail },
            GraphError::WithdrawRefused { .. } => Self::BadRequest { detail },
            GraphError::RebuildSnapshotInvalid { .. } => Self::Corrupted { detail },
            GraphError::CheckpointSerialize { .. } => Self::Serialization { detail },
            // A variant added upstream after this match was written.
            _ => Self::Storage { detail },
        }
    }
}

impl From<StrictError> for LiteError {
    fn from(e: StrictError) -> Self {
        let detail = e.to_string();
        match e {
            // A row the caller supplied that the schema does not accept.
            StrictError::TypeMismatch { .. } | StrictError::InvalidValue { .. } => {
                Self::TypeMismatch {
                    collection: String::new(),
                    detail,
                }
            }
            StrictError::ValueCountMismatch { .. } | StrictError::NullViolation(_) => {
                Self::BadRequest { detail }
            }
            // Stored tuple bytes that do not decode.
            StrictError::CorruptCell { .. }
            | StrictError::TruncatedTuple { .. }
            | StrictError::ColumnOutOfRange { .. }
            | StrictError::CorruptOffset { .. }
            | StrictError::NewerSchemaVersion { .. }
            | StrictError::InvalidMagic { .. }
            | StrictError::InvalidFormatVersion { .. } => Self::Corrupted { detail },
            // A variant added upstream after this match was written.
            _ => Self::Corrupted { detail },
        }
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::error::{ErrorCode, NodeDbError};

    use super::*;

    #[cfg(feature = "graph")]
    #[test]
    fn graph_errors_keep_their_class() {
        let limit = NodeDbError::from(LiteError::from(GraphError::NodeOverflow { used: 1 }));
        assert_ne!(limit.code(), ErrorCode::STORAGE);
        let retry = LiteError::from(GraphError::RebuildInProgress);
        assert!(
            matches!(retry, LiteError::RetryableRefusal { .. }),
            "{retry:?}"
        );
    }

    #[test]
    fn strict_errors_keep_their_class() {
        let null = LiteError::from(StrictError::NullViolation("c".into()));
        assert!(matches!(null, LiteError::BadRequest { .. }), "{null:?}");
        let corrupt = LiteError::from(StrictError::TruncatedTuple {
            expected: 8,
            got: 2,
        });
        assert!(
            matches!(corrupt, LiteError::Corrupted { .. }),
            "{corrupt:?}"
        );
    }
}
