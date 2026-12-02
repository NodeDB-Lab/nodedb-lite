// SPDX-License-Identifier: Apache-2.0

//! The public error of a refused change to the user-defined CRS set.
//!
//! Each kind carries the error code Origin's DDL gives the same refusal.

use nodedb_crs::CustomCrsError;
use nodedb_types::error::{ErrorCode, ErrorDetails, NodeDbError};

/// `e` as Origin reports it, with Origin's message.
///
/// - A code outside the user range: `DATA_EXCEPTION` (SQLSTATE `22023`).
/// - A live or dropped code: `ALREADY_EXISTS` (SQLSTATE `42710`).
/// - A drop of a code that is not live: `UNDEFINED_OBJECT` (SQLSTATE `42704`).
pub(super) fn custom_crs_error(e: CustomCrsError) -> NodeDbError {
    let message = e.to_string();
    match e {
        CustomCrsError::NotUserCode(_) => NodeDbError::data_exception(message),
        CustomCrsError::Exists { srid } | CustomCrsError::WasDropped { srid } => {
            NodeDbError::from_wire_with_details(
                ErrorCode::ALREADY_EXISTS,
                message,
                Some(ErrorDetails::AlreadyExists {
                    object: format!("SRID {srid}"),
                }),
            )
        }
        CustomCrsError::NotFound { srid } => NodeDbError::from_wire_with_details(
            ErrorCode::UNDEFINED_OBJECT,
            message,
            Some(ErrorDetails::UndefinedObject {
                object: format!("SRID {srid}"),
            }),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_crs::Srid;

    #[test]
    fn each_refusal_keeps_origin_code() {
        let srid = Srid::new(910_100).expect("user code");
        let cases = [
            (CustomCrsError::Exists { srid }, ErrorCode::ALREADY_EXISTS),
            (
                CustomCrsError::WasDropped { srid },
                ErrorCode::ALREADY_EXISTS,
            ),
            (
                CustomCrsError::NotFound { srid },
                ErrorCode::UNDEFINED_OBJECT,
            ),
        ];
        for (error, code) in cases {
            let message = error.to_string();
            let public = custom_crs_error(error);
            assert_eq!(public.code(), code, "{message}");
            assert_eq!(public.message(), message);
        }
        let not_user = Srid::new_user(4326).expect_err("built-in code");
        assert_eq!(
            custom_crs_error(CustomCrsError::from(not_user)).code(),
            ErrorCode::DATA_EXCEPTION
        );
    }
}
