// SPDX-License-Identifier: Apache-2.0

//! Parse a `CREATE SPATIAL_REF_SYS` definition, as Origin parses it.

use nodedb_crs::{CrsDef, CustomCrsError, Srid, parse_proj_string, parse_projjson, parse_wkt2};
#[cfg(feature = "sql")]
use nodedb_sql::ddl_ast::CrsTextFormat;

use crate::error::LiteError;

/// `code` as an SRID in the user range. Any other code refuses with
/// `DATA_EXCEPTION` (SQLSTATE `22023`).
pub(crate) fn user_srid(code: u64) -> Result<Srid, LiteError> {
    Srid::new_user(code).map_err(|e| LiteError::CustomCrs(CustomCrsError::from(e)))
}

/// Parse `text` in `format` as the CRS `srid` named `name`. Text that does
/// not parse refuses with `DATA_EXCEPTION` (SQLSTATE `22023`).
#[cfg(feature = "sql")]
pub(crate) fn parse_definition(
    srid: Srid,
    name: &str,
    format: CrsTextFormat,
    text: &str,
) -> Result<CrsDef, LiteError> {
    let (label, parsed) = match format {
        CrsTextFormat::Proj => ("PROJ", parse_proj_string(srid, name, text)),
        CrsTextFormat::ProjJson => ("PROJJSON", parse_projjson(srid, name, text)),
        CrsTextFormat::Wkt2 => ("WKT2", parse_wkt2(srid, name, text)),
    };
    parsed.map_err(|e| LiteError::DataException {
        detail: format!("SRID {srid}: invalid {label} definition: {e}"),
    })
}

#[cfg(all(test, feature = "spatial"))]
mod tests {
    use super::*;

    #[test]
    fn codes_outside_the_user_range_are_refused() {
        assert!(user_srid(910_000).is_ok());
        assert!(user_srid(989_999).is_ok());
        for code in [0, 4326, 909_999, 990_001, u64::from(u32::MAX) + 1] {
            let err = user_srid(code).expect_err("outside the user range");
            assert!(
                matches!(err, LiteError::CustomCrs(CustomCrsError::NotUserCode(_))),
                "{code}: {err:?}"
            );
        }
    }

    #[test]
    fn definitions_parse_in_each_format() {
        let srid = Srid::new(910_100).expect("user code");
        let def = parse_definition(srid, "n", CrsTextFormat::Proj, "+proj=longlat +datum=WGS84")
            .expect("parses");
        let wkt = def.to_wkt2();
        let json = def.to_projjson();
        assert_eq!(
            parse_definition(srid, "n", CrsTextFormat::Wkt2, &wkt).expect("wkt2"),
            def
        );
        assert_eq!(
            parse_definition(srid, "n", CrsTextFormat::ProjJson, &json).expect("projjson"),
            def
        );
        let err = parse_definition(srid, "n", CrsTextFormat::Proj, "+proj=bonne")
            .expect_err("unsupported projection");
        assert!(matches!(err, LiteError::DataException { .. }), "{err:?}");
    }
}
