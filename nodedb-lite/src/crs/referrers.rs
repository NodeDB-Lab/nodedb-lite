// SPDX-License-Identifier: Apache-2.0

//! The definitions that name a user-defined SRID, as `DROP SPATIAL_REF_SYS`
//! scans them.
//!
//! A number counts only in an SRID role, as
//! `nodedb_query::geo_functions::srid_refs` defines it. So
//! `amount < 910001` names nothing. The parts Origin scans count here too:
//! field types, column DEFAULT and generated expressions, partial-index
//! predicates, and an array GEOREF.
//!
//! Stored rows are data, not definitions. A geometry a row stores keeps its
//! code after the drop, and a read of it reports the code as dropped.

use nodedb_crs::Srid;
use nodedb_query::SqlExpr;
use nodedb_query::geo_functions::{expr_names_srid, type_names_srid};
use nodedb_types::collection::CollectionType;
use nodedb_types::columnar::{ColumnDef, DocumentMode};

use super::named::{stored_expr, text_expr};

/// Collects every definition that names one SRID, one line each.
pub(crate) struct SridReferrers {
    code: u32,
    found: Vec<String>,
}

impl SridReferrers {
    /// An empty scan for `srid`.
    pub(crate) fn new(srid: Srid) -> Self {
        Self {
            code: srid.code(),
            found: Vec::new(),
        }
    }

    /// A declared field type of `collection`.
    pub(crate) fn field_type(&mut self, collection: &str, field: &str, type_text: &str) {
        if type_names_srid(type_text, self.code) {
            self.collection_part(collection, format!("field '{field}' type"));
        }
    }

    /// The DEFAULT and generated expressions of `collection`'s columns.
    pub(crate) fn columns(&mut self, collection: &str, columns: &[ColumnDef]) {
        for column in columns {
            let name = &column.name;
            if column
                .default
                .as_deref()
                .is_some_and(|text| text_names_srid(text, self.code))
            {
                self.collection_part(collection, format!("column '{name}' DEFAULT"));
            }
            if column
                .generated_expr
                .as_deref()
                .is_some_and(|text| stored_names_srid(text, self.code))
            {
                self.collection_part(collection, format!("column '{name}' generated column"));
            }
        }
    }

    /// The columns a collection type declares: a strict or key-value schema.
    pub(crate) fn collection_type(&mut self, collection: &str, collection_type: &CollectionType) {
        match collection_type {
            CollectionType::Document(DocumentMode::Strict(schema)) => {
                self.columns(collection, &schema.columns);
            }
            CollectionType::KeyValue(config) => self.columns(collection, &config.schema.columns),
            CollectionType::Document(DocumentMode::Schemaless) | CollectionType::Columnar(_) => {}
        }
    }

    /// The predicate of partial index `index` on `collection`.
    pub(crate) fn index_predicate(&mut self, collection: &str, index: &str, predicate: &SqlExpr) {
        if expr_names_srid(predicate, self.code) {
            self.collection_part(collection, format!("index '{index}' predicate"));
        }
    }

    /// The GEOREF SRID of `array`, when it declares one.
    pub(crate) fn array_georef(&mut self, array: &str, georef: Option<Srid>) {
        if georef.is_some_and(|srid| srid.code() == self.code) {
            self.found.push(format!("array '{array}': GEOREF"));
        }
    }

    /// Every line found, sorted with no repeats.
    pub(crate) fn into_sorted(mut self) -> Vec<String> {
        self.found.sort();
        self.found.dedup();
        self.found
    }

    fn collection_part(&mut self, collection: &str, part: String) {
        self.found
            .push(format!("collection '{collection}': {part}"));
    }
}

/// Whether expression text names `code`.
fn text_names_srid(text: &str, code: u32) -> bool {
    text_expr(text).is_some_and(|expr| expr_names_srid(&expr, code))
}

/// Whether a serialized expression tree, else expression text, names `code`.
fn stored_names_srid(text: &str, code: u32) -> bool {
    stored_expr(text).is_some_and(|expr| expr_names_srid(&expr, code))
}

/// The message of a drop refused for the definitions in `referrers`, as
/// Origin words it.
pub(crate) fn dependents_message(srid: Srid, referrers: &[String]) -> String {
    format!(
        "cannot drop SRID {srid}: {} catalog definition(s) name it: {}; \
         alter or drop them first",
        referrers.len(),
        referrers.join("; ")
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_types::columnar::ColumnType;

    const CODE: u32 = 910_042;

    fn srid() -> Srid {
        Srid::new(CODE).expect("user code")
    }

    #[test]
    fn every_srid_role_is_reported() {
        let mut scan = SridReferrers::new(srid());
        scan.field_type("parcels", "site", "GEOMETRY(Point, 910042)");
        let mut column = ColumnDef::nullable("local", ColumnType::Geometry);
        column.default = Some("ST_Transform(ST_GeomFromText('POINT(0 0)'), 910042)".into());
        scan.columns("parcels", &[column]);
        let (predicate, _) =
            nodedb_query::expr_parse::parse_generated_expr("ST_X(ST_Transform(loc, 910042)) > 0")
                .expect("parses");
        scan.index_predicate("parcels", "by_x", &predicate);
        scan.array_georef("scene", Some(srid()));
        assert_eq!(
            scan.into_sorted(),
            vec![
                "array 'scene': GEOREF".to_string(),
                "collection 'parcels': column 'local' DEFAULT".to_string(),
                "collection 'parcels': field 'site' type".to_string(),
                "collection 'parcels': index 'by_x' predicate".to_string(),
            ]
        );
    }

    /// The code as a plain number holds nothing: the drop proceeds.
    #[test]
    fn the_same_number_in_another_role_is_not_a_reference() {
        let mut scan = SridReferrers::new(srid());
        let (predicate, _) =
            nodedb_query::expr_parse::parse_generated_expr("amount < 910042").expect("parses");
        scan.index_predicate("ledger", "small", &predicate);
        let mut column = ColumnDef::nullable("limit", ColumnType::Int64);
        column.default = Some("910042".into());
        scan.columns("ledger", &[column]);
        scan.field_type("ledger", "g", "GEOMETRY(Point, 4326)");
        scan.array_georef("scene", Srid::new(4326).ok());
        assert!(scan.into_sorted().is_empty());
    }

    #[test]
    fn a_refused_drop_names_every_dependent() {
        let message = dependents_message(
            srid(),
            &[
                "array 'scene': GEOREF".to_string(),
                "collection 'parcels': index 'z' predicate".to_string(),
            ],
        );
        assert!(
            message.starts_with("cannot drop SRID 910042: 2 catalog"),
            "{message}"
        );
        assert!(message.contains("index 'z' predicate"), "{message}");
    }
}
