// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn lite_error_display() {
    let e = LiteError::Storage {
        detail: "disk full".into(),
    };
    assert!(e.to_string().contains("disk full"));
}

#[test]
fn lite_error_converts_to_nodedb_error() {
    let e = LiteError::Storage {
        detail: "test".into(),
    };
    let ndb: nodedb_types::error::NodeDbError = e.into();
    assert!(ndb.to_string().contains("test"));
}

#[test]
fn a_unique_violation_is_a_constraint_violation() {
    let e = LiteError::UniqueViolation {
        collection: "users".into(),
        detail: "key ($.email)=(a@x) already exists".into(),
    };
    let ndb: nodedb_types::error::NodeDbError = e.into();
    assert!(ndb.is_constraint_violation(), "{ndb}");
    assert!(ndb.to_string().contains("unique"), "{ndb}");
}

#[test]
fn lite_error_encryption_display_and_convert() {
    let e = LiteError::Encryption {
        detail: "argon2 key derivation failed".into(),
    };
    let rendered = e.to_string();
    assert!(rendered.contains("encryption error"));
    assert!(rendered.contains("argon2 key derivation failed"));

    let ndb: nodedb_types::error::NodeDbError = e.into();
    assert!(ndb.to_string().contains("argon2 key derivation failed"));
}

#[test]
fn a_missing_collection_is_collection_not_found() {
    let e = LiteError::collection_not_found("strict", "users");
    assert_eq!(e.to_string(), "strict collection 'users' does not exist");

    let ndb: nodedb_types::error::NodeDbError = e.into();
    assert_eq!(
        ndb.code(),
        nodedb_types::error::ErrorCode::COLLECTION_NOT_FOUND,
        "{ndb}"
    );
}

#[test]
fn a_not_null_violation_is_a_constraint_violation() {
    let e = LiteError::NotNullViolation {
        collection: "users".into(),
        column: "email".into(),
    };
    let ndb: nodedb_types::error::NodeDbError = e.into();
    assert!(ndb.is_constraint_violation(), "{ndb}");
}

#[test]
fn a_type_guard_violation_keeps_its_wire_code() {
    let e = LiteError::TypeGuardViolation {
        collection: "users".into(),
        detail: "field 'email' is required".into(),
    };
    let ndb: nodedb_types::error::NodeDbError = e.into();
    assert!(ndb.is_type_guard_violation(), "{ndb}");
    assert_eq!(
        ndb.code(),
        nodedb_types::error::ErrorCode::TYPE_GUARD_VIOLATION,
        "{ndb}"
    );
    assert!(
        matches!(
            ndb.details(),
            nodedb_types::error::ErrorDetails::TypeGuardViolation { collection } if collection == "users"
        ),
        "{ndb:?}"
    );
    assert!(ndb.message().contains("users"), "{ndb}");
    assert!(ndb.message().contains("field 'email' is required"), "{ndb}");
}

#[test]
fn a_bad_request_keeps_its_class() {
    let e = LiteError::BadRequest {
        detail: "invalid version vector JSON".into(),
    };
    let ndb: nodedb_types::error::NodeDbError = e.into();
    assert_eq!(ndb.code(), nodedb_types::error::ErrorCode::BAD_REQUEST);
}

#[test]
fn a_type_mismatch_without_a_collection_renders_its_detail() {
    let e = LiteError::TypeMismatch {
        collection: String::new(),
        detail: "column 'v': expected a number".into(),
    };
    assert_eq!(e.to_string(), "column 'v': expected a number");
    let ndb: nodedb_types::error::NodeDbError = e.into();
    assert_eq!(ndb.code(), nodedb_types::error::ErrorCode::TYPE_MISMATCH);
}

#[test]
fn an_srid_or_geometry_fault_is_a_data_exception() {
    use nodedb_query::EvalError;
    for e in [
        EvalError::MixedSrid {
            function: "st_intersects",
            left: 4326,
            right: 32648,
        },
        EvalError::ArgumentValue {
            function: "st_buffer",
            position: 2,
            reason: "must be finite".into(),
        },
    ] {
        let text = e.to_string();
        match LiteError::from(e) {
            LiteError::DataException { detail } => assert_eq!(detail, text),
            other => panic!("expected DataException, got {other:?}"),
        }
    }
}

#[test]
fn a_mixed_srid_or_unknown_srid_is_a_data_exception() {
    let mixed = LiteError::MixedSrid {
        collection: "places".into(),
        field: "loc".into(),
        index_srid: 4326,
        row_srid: 32648,
    };
    assert_eq!(
        mixed.to_string(),
        "spatial index on places.loc is SRID 4326; geometry is SRID 32648"
    );
    let ndb: nodedb_types::error::NodeDbError = mixed.into();
    assert_eq!(ndb.code(), nodedb_types::error::ErrorCode::DATA_EXCEPTION);

    let unknown = LiteError::from(nodedb_crs::UnknownSrid::Undefined { code: 999 });
    assert!(
        matches!(unknown, LiteError::DataException { .. }),
        "{unknown:?}"
    );
}

#[test]
fn a_non_scalar_value_is_a_bad_request() {
    let e = LiteError::from(nodedb_types::NotScalar { kind: "array" });
    assert!(matches!(e, LiteError::BadRequest { .. }), "{e:?}");
}

#[test]
fn lite_error_backpressure_display() {
    let e = LiteError::Backpressure {
        detail: "outbound queue full".into(),
    };
    assert!(e.to_string().contains("backpressure"));
    assert!(e.to_string().contains("outbound queue full"));
}

#[test]
fn open_mode_errors_keep_their_public_codes() {
    use nodedb_types::error::ErrorCode;
    let missing: nodedb_types::error::NodeDbError = LiteError::StoreNotFound {
        path: "/data/app.ndb".into(),
    }
    .into();
    assert_eq!(missing.code(), ErrorCode::DATABASE_NOT_FOUND, "{missing}");
    assert!(missing.to_string().contains("/data/app.ndb"), "{missing}");

    let read_only: nodedb_types::error::NodeDbError = LiteError::ReadOnly {
        operation: "document_put".into(),
    }
    .into();
    assert_eq!(read_only.code(), ErrorCode::MIRROR_READ_ONLY, "{read_only}");
    assert!(
        read_only.to_string().contains("document_put"),
        "{read_only}"
    );

    let writable: nodedb_types::error::NodeDbError = LiteError::WritableOpenRequired {
        detail: "no Lite identity".into(),
    }
    .into();
    assert_eq!(writable.code(), ErrorCode::OBJECT_NOT_READY, "{writable}");
}
