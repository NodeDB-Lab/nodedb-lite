// SPDX-License-Identifier: Apache-2.0

//! The public wire error each `LiteError` maps to.

use super::from_crs::custom_crs_error;
use super::txn::txn_error;
use super::{LiteError, is_corruption};

impl From<LiteError> for nodedb_types::error::NodeDbError {
    fn from(e: LiteError) -> Self {
        use nodedb_types::error::{ErrorCode, NodeDbError};
        match e {
            // The same public errors Origin builds for the same faults.
            #[cfg(feature = "sql")]
            LiteError::CounterFault { collection, fault } => {
                NodeDbError::kv_counter_fault(collection, fault, fault.is_out_of_range())
            }
            LiteError::TypeMismatch { collection, detail } if collection.is_empty() => {
                NodeDbError::from_wire(ErrorCode::TYPE_MISMATCH, detail)
            }
            LiteError::TypeMismatch { collection, detail } => {
                NodeDbError::type_mismatch(collection, detail)
            }
            LiteError::DatatypeMismatch { detail } => NodeDbError::datatype_mismatch(detail),
            LiteError::DataException { detail } => NodeDbError::data_exception(detail),
            e @ LiteError::MixedSrid { .. } => NodeDbError::data_exception(e.to_string()),
            LiteError::NumericValueOutOfRange { detail } => {
                NodeDbError::numeric_value_out_of_range(detail)
            }
            LiteError::DivisionByZero => NodeDbError::division_by_zero(),
            LiteError::InvalidArgumentForLogarithm { detail } => {
                NodeDbError::invalid_argument_for_logarithm(detail)
            }
            LiteError::InvalidArgumentForPowerFunction { detail } => {
                NodeDbError::invalid_argument_for_power_function(detail)
            }
            LiteError::InvalidTextRepresentation { detail } => {
                NodeDbError::invalid_text_representation(detail)
            }
            LiteError::InvalidDatetimeFormat { detail } => {
                NodeDbError::invalid_datetime_format(detail)
            }
            LiteError::ProgramLimitExceeded { detail } => {
                NodeDbError::program_limit_exceeded(detail)
            }
            LiteError::CardinalityViolation { detail } => {
                NodeDbError::cardinality_violation(detail)
            }
            LiteError::UndefinedObject { object } => NodeDbError::undefined_object(object),
            LiteError::CustomCrs(e) => custom_crs_error(e),
            LiteError::DependentObjectsExist { object, detail } => {
                NodeDbError::dependent_objects_exist(object, detail)
            }
            LiteError::ObjectNotReady { object, detail } => {
                NodeDbError::object_not_ready(object, detail)
            }
            LiteError::CollectionNotFound { collection, .. } => {
                NodeDbError::collection_not_found(collection)
            }
            LiteError::UniqueViolation { collection, detail } => {
                NodeDbError::constraint_violation(collection, "unique", detail)
            }
            LiteError::NotNullViolation { collection, column } => {
                NodeDbError::constraint_violation(
                    collection,
                    "not_null",
                    format!("null value in column '{column}'"),
                )
            }
            LiteError::TypeGuardViolation { collection, detail } => {
                NodeDbError::type_guard_violation(collection, detail)
            }
            LiteError::ConstraintViolation {
                collection,
                constraint,
                detail,
            } => NodeDbError::constraint_violation(collection, constraint, detail),
            // Nothing the caller asked for took effect, and the same request
            // succeeds later: the retriable class, as Origin renders it.
            e @ (LiteError::RetryableRefusal { .. }
            | LiteError::SnapshotInvalidated { .. }
            | LiteError::SnapshotExpired { .. }) => {
                NodeDbError::from_wire(ErrorCode::WRITE_CONFLICT, e.to_string())
            }
            LiteError::AuthorizationDenied { resource } => {
                NodeDbError::authorization_denied(resource)
            }
            // The message names the collection and the rule. The details
            // name the collection as the refused resource.
            LiteError::ReservedCollection { collection } => {
                let message = LiteError::ReservedCollection {
                    collection: collection.clone(),
                }
                .to_string();
                NodeDbError::from_wire_with_details(
                    ErrorCode::AUTHORIZATION_DENIED,
                    message,
                    Some(nodedb_types::error::ErrorDetails::AuthorizationDenied {
                        resource: collection,
                    }),
                )
            }
            LiteError::PrevalidationRejected { reason } => {
                NodeDbError::prevalidation_rejected("crdt", reason)
            }
            LiteError::Transaction(e) => txn_error(e),
            e @ LiteError::StoreNotFound { .. } => {
                NodeDbError::from_wire(ErrorCode::DATABASE_NOT_FOUND, e.to_string())
            }
            e @ LiteError::ReadOnly { .. } => {
                NodeDbError::from_wire(ErrorCode::MIRROR_READ_ONLY, e.to_string())
            }
            e @ LiteError::WritableOpenRequired { .. } => {
                NodeDbError::object_not_ready("store", e.to_string())
            }
            LiteError::Query(detail) => NodeDbError::plan_error(detail),
            // The message is the planner's text alone, as Origin sends it.
            LiteError::InvalidReference { detail } => {
                NodeDbError::from_wire(ErrorCode::BAD_REQUEST, detail)
            }
            LiteError::BadRequest { detail } => NodeDbError::bad_request(detail),
            // The undefined-table class, with the planner's message.
            e @ LiteError::InvalidFromReference { .. } => {
                NodeDbError::from_wire(ErrorCode::COLLECTION_NOT_FOUND, e.to_string())
            }
            LiteError::UndefinedColumn { column } => NodeDbError::undefined_column(column),
            // `42883`, with the planner's message, as Origin sends it.
            LiteError::UndefinedOperator { detail } => {
                NodeDbError::from_wire(ErrorCode::UNDEFINED_FUNCTION, detail)
            }
            // SQLSTATE `0A000`: `SQL_NOT_ENABLED` is the class every
            // feature-not-supported refusal carries.
            LiteError::Unsupported { detail } => {
                NodeDbError::from_wire(ErrorCode::SQL_NOT_ENABLED, detail)
            }
            e @ LiteError::EngineNotCompiled { .. } => {
                NodeDbError::from_wire(ErrorCode::SQL_NOT_ENABLED, e.to_string())
            }
            LiteError::AlreadyExists { detail } => {
                NodeDbError::from_wire(ErrorCode::ALREADY_EXISTS, detail)
            }
            LiteError::Internal { detail } => NodeDbError::internal(detail),
            e @ (LiteError::TextIndexMissing { .. } | LiteError::FtsQueryInvalid { .. }) => {
                NodeDbError::bad_request(e)
            }
            e if is_corruption(&e) => NodeDbError::segment_corrupted(e.to_string()),
            e => NodeDbError::storage(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::error::{ErrorCode, NodeDbError};

    use crate::error::LiteError;

    #[test]
    fn already_exists_and_internal_keep_their_wire_codes() {
        let dup: NodeDbError = LiteError::AlreadyExists {
            detail: "column 'x' already exists in 't'".into(),
        }
        .into();
        assert_eq!(dup.code(), ErrorCode::ALREADY_EXISTS, "{dup}");
        assert!(dup.message().contains("already exists"), "{dup}");

        let internal: NodeDbError = LiteError::Internal {
            detail: "strict schema 's' missing".into(),
        }
        .into();
        assert_eq!(internal.code(), ErrorCode::INTERNAL, "{internal}");
        assert!(
            internal.message().contains("strict schema 's' missing"),
            "{internal}"
        );

        let guard: NodeDbError = LiteError::TypeGuardViolation {
            collection: "docs".into(),
            detail: "bad status".into(),
        }
        .into();
        assert_eq!(guard.code(), ErrorCode::TYPE_GUARD_VIOLATION, "{guard}");
        assert!(guard.is_type_guard_violation(), "{guard}");
        assert!(guard.message().contains("docs"), "{guard}");
    }

    #[test]
    fn snapshot_errors_map_to_write_conflict() {
        let invalidated: NodeDbError = LiteError::SnapshotInvalidated {
            collection: "orders".into(),
        }
        .into();
        assert_eq!(
            invalidated.code(),
            ErrorCode::WRITE_CONFLICT,
            "{invalidated}"
        );
        assert!(invalidated.message().contains("orders"), "{invalidated}");

        let expired: NodeDbError = LiteError::SnapshotExpired {
            reason: "exceeded max age".into(),
        }
        .into();
        assert_eq!(expired.code(), ErrorCode::WRITE_CONFLICT, "{expired}");
        assert!(expired.message().contains("exceeded max age"), "{expired}");
    }
}
