// SPDX-License-Identifier: Apache-2.0

//! The column names a statement's rows leave with.
//!
//! A WHERE subquery becomes a semi, anti, scalar cross or scalar left join
//! that emits one relation's rows. The join keys each field `<relation>.<column>`, so
//! every clause over those rows names it that way. The client reads the
//! relation alone, so each column shows its bare name, as without the
//! subquery.

use nodedb_sql::types::{JoinType, SqlPlan};
use nodedb_types::result::QueryResult;

use crate::query::query_ops::joins::scalar_cross::{emits_relation_rows, physical_join_type};

/// Whether a join of `join_type` emits only its left side's rows: a semi
/// or anti join, or a scalar cross or scalar left join, which attaches a
/// working value.
fn emits_left_rows(join_type: JoinType) -> bool {
    emits_relation_rows(physical_join_type(join_type))
}

/// Show each column of `result`, the rows of the statement `plan`, under
/// its bare name when `plan` reads one relation through semi, anti or
/// scalar joins.
pub(crate) fn show_relation_names(plan: &SqlPlan, result: &mut QueryResult) {
    let Some(qualifier) = semi_joined_relation(plan) else {
        return;
    };
    let prefix = format!("{qualifier}.");
    for column in &mut result.columns {
        if let Some(bare) = column.strip_prefix(&prefix) {
            *column = bare.to_string();
        }
    }
}

/// The qualifier of the one relation a chain of semi, anti or scalar joins
/// reads, below any tails over it. `None` for any other plan.
fn semi_joined_relation(plan: &SqlPlan) -> Option<&str> {
    match plan {
        SqlPlan::Subquery { input, .. } => semi_joined_relation(input),
        SqlPlan::Join {
            left, join_type, ..
        } if emits_left_rows(*join_type) => joined_relation(left),
        _ => None,
    }
}

/// The relation the left side `plan` of a semi, anti or scalar join reads.
fn joined_relation(plan: &SqlPlan) -> Option<&str> {
    match plan {
        SqlPlan::Join {
            left, join_type, ..
        } if emits_left_rows(*join_type) => joined_relation(left),
        SqlPlan::Scan { .. } | SqlPlan::PointGet { .. } | SqlPlan::DocumentIndexLookup(_) => {
            super::side_catalog::row_qualifier(plan)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use nodedb_sql::types::{EngineType, JoinType};

    use super::*;

    fn scan(collection: &str) -> SqlPlan {
        SqlPlan::Scan {
            collection: collection.into(),
            alias: None,
            engine: EngineType::DocumentStrict,
            filters: Vec::new(),
            projection: Vec::new(),
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
            window_functions: Vec::new(),
            temporal: nodedb_sql::temporal::TemporalScope::default(),
        }
    }

    fn join(left: SqlPlan, join_type: JoinType) -> SqlPlan {
        SqlPlan::Join {
            left: Box::new(left),
            right: Box::new(scan("groups")),
            on: Vec::new(),
            join_type,
            condition: None,
            limit: None,
            projection: Vec::new(),
            filters: Vec::new(),
        }
    }

    fn names(plan: &SqlPlan) -> Vec<String> {
        let mut result = QueryResult {
            columns: vec!["items.k".into(), "items.qty".into(), "k".into()],
            rows: Vec::new(),
            rows_affected: 0,
            command: None,
        };
        show_relation_names(plan, &mut result);
        result.columns
    }

    #[test]
    fn a_semi_joined_relation_shows_bare_names() {
        let semi = join(join(scan("items"), JoinType::Anti), JoinType::Semi);
        assert_eq!(names(&semi), ["k", "qty", "k"]);
    }

    #[test]
    fn a_scalar_cross_joined_relation_shows_bare_names() {
        let scalar = join(
            join(scan("items"), JoinType::ScalarCross),
            JoinType::ScalarCross,
        );
        assert_eq!(names(&scalar), ["k", "qty", "k"]);
        let mixed = join(join(scan("items"), JoinType::Semi), JoinType::ScalarCross);
        assert_eq!(names(&mixed), ["k", "qty", "k"]);
    }

    #[test]
    fn a_correlated_subquery_joined_relation_shows_bare_names() {
        let scalar = join(
            join(scan("items"), JoinType::AntiNullAwareCorrelated),
            JoinType::ScalarLeft,
        );
        assert_eq!(names(&scalar), ["k", "qty", "k"]);
    }

    #[test]
    fn a_cross_join_keeps_its_qualifiers() {
        assert_eq!(
            names(&join(scan("items"), JoinType::Cross)),
            ["items.k", "items.qty", "k"]
        );
    }

    #[test]
    fn a_join_that_emits_both_sides_keeps_its_qualifiers() {
        assert_eq!(
            names(&join(scan("items"), JoinType::Inner)),
            ["items.k", "items.qty", "k"]
        );
    }
}
