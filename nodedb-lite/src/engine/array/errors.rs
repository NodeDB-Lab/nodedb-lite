// SPDX-License-Identifier: Apache-2.0

//! The one mapping from an array-engine error to a `LiteError`.
//!
//! Each class matches the SQLSTATE Origin answers for the same fault.

use nodedb_array::ArrayError;
use nodedb_array::query::zone_frame::ZoneFrameError;

use crate::error::LiteError;

/// `e` classified as Origin classifies it, its detail prefixed by `context`.
///
/// - Integer overflow and a literal past its attr width: `22003`.
/// - A cell of another type than its attr declares: `42804`.
/// - An exact aggregate past its distinct-value budget: `54000`.
/// - A bad georef, attr metadata or zone position: `22000`.
/// - A zone with an SRID on an array with no georef: `55000`.
/// - Stored-data damage: corruption.
/// - Every other fault: a bad request.
pub(crate) fn array_error(context: &str, e: ArrayError) -> LiteError {
    let detail = format!("{context}: {e}");
    match e {
        ArrayError::NumericOverflow { .. } => LiteError::NumericValueOutOfRange { detail },
        ArrayError::Narrow { ref source, .. } if source.is_out_of_range() => {
            LiteError::NumericValueOutOfRange { detail }
        }
        ArrayError::Narrow { ref array, .. } | ArrayError::CellTypeMismatch { ref array, .. } => {
            LiteError::TypeMismatch {
                collection: array.clone(),
                detail,
            }
        }
        ArrayError::AggregateBudgetExceeded { .. } => LiteError::ProgramLimitExceeded { detail },
        ArrayError::InvalidGeoref { .. } | ArrayError::InvalidAttrMeta { .. } => {
            LiteError::DataException { detail }
        }
        ArrayError::ZoneFrame(frame) => zone_frame_error(context, frame),
        ArrayError::SegmentCorruption { .. } => LiteError::Corrupted { detail },
        _ => LiteError::BadRequest { detail },
    }
}

/// A zone that cannot frame over an array's dims, classified by cause.
pub(crate) fn zone_frame_error(context: &str, e: ZoneFrameError) -> LiteError {
    let detail = format!("{context}: {e}");
    match e {
        ZoneFrameError::NoGeoref { array } => LiteError::ObjectNotReady {
            object: format!("array '{array}'"),
            detail,
        },
        ZoneFrameError::VertexBudget { .. } => LiteError::ProgramLimitExceeded { detail },
        ZoneFrameError::OutOfDomain { .. }
        | ZoneFrameError::EmptyZone { .. }
        | ZoneFrameError::Crs { .. } => LiteError::DataException { detail },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_class_keeps_its_sqlstate() {
        assert!(matches!(
            array_error("x", ArrayError::NumericOverflow { detail: "d".into() }),
            LiteError::NumericValueOutOfRange { .. }
        ));
        assert!(matches!(
            array_error(
                "x",
                ArrayError::AggregateBudgetExceeded { detail: "d".into() }
            ),
            LiteError::ProgramLimitExceeded { .. }
        ));
        assert!(matches!(
            array_error(
                "x",
                ArrayError::CellTypeMismatch {
                    array: "a".into(),
                    attr: "v".into(),
                    detail: "d".into()
                }
            ),
            LiteError::TypeMismatch { .. }
        ));
        assert!(matches!(
            zone_frame_error("x", ZoneFrameError::NoGeoref { array: "a".into() }),
            LiteError::ObjectNotReady { .. }
        ));
    }
}
