// SPDX-License-Identifier: Apache-2.0

//! Window values beside a star.
//!
//! A star lists every column the rows hold, and a window's SELECT entry
//! shows the window's value. So beside a star, a listed window writes under
//! a working key. Its entry and a bare sort key on its alias read that key.
//! The star then never lists the value twice, and a stored column of the
//! alias's name keeps its own value.

use nodedb_query::working_field::{WORKING_FIELD_MARK, is_working_field};
use nodedb_sql::types::query::{Projection, SortKey, WindowSpec};
use nodedb_sql::types_expr::SqlExpr;

/// The windows, SELECT list and sort keys of one tail.
pub(super) struct WindowClauses {
    pub(super) specs: Vec<WindowSpec>,
    pub(super) projection: Vec<Projection>,
    pub(super) sort_keys: Vec<SortKey>,
}

/// The clauses with each window listed beside a star moved to a working
/// key. `None` when no window moves.
pub(super) fn key_windows_beside_a_star(
    specs: &[WindowSpec],
    projection: &[Projection],
    sort_keys: &[SortKey],
) -> Option<WindowClauses> {
    let has_star = projection
        .iter()
        .any(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)));
    if !has_star {
        return None;
    }
    let moved: Vec<(String, String)> = specs
        .iter()
        .enumerate()
        .filter(|(_, spec)| !is_working_field(&spec.alias))
        .filter(|(_, spec)| {
            projection
                .iter()
                .any(|p| matches!(p, Projection::Computed { alias, .. } if *alias == spec.alias))
        })
        .map(|(index, spec)| {
            let key = format!("{WORKING_FIELD_MARK}window:{index}:{}", spec.alias);
            (spec.alias.clone(), key)
        })
        .collect();
    if moved.is_empty() {
        return None;
    }
    let key_of = |alias: &str| {
        moved
            .iter()
            .find(|(old, _)| old == alias)
            .map(|(_, key)| key.clone())
    };
    let specs = specs
        .iter()
        .map(|spec| {
            let mut spec = spec.clone();
            if let Some(key) = key_of(&spec.alias) {
                spec.alias = key;
            }
            spec
        })
        .collect();
    let projection = projection
        .iter()
        .map(|entry| match entry {
            Projection::Computed { alias, .. } => match key_of(alias) {
                Some(key) => Projection::Computed {
                    expr: SqlExpr::Column {
                        table: None,
                        name: key,
                    },
                    alias: alias.clone(),
                },
                None => entry.clone(),
            },
            other => other.clone(),
        })
        .collect();
    let sort_keys = sort_keys
        .iter()
        .map(|sort| {
            let mut sort = sort.clone();
            if let SqlExpr::Column { table: None, name } = &mut sort.expr
                && let Some(key) = key_of(name)
            {
                *name = key;
            }
            sort
        })
        .collect();
    Some(WindowClauses {
        specs,
        projection,
        sort_keys,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn window(alias: &str) -> WindowSpec {
        WindowSpec {
            function: "row_number".into(),
            args: Vec::new(),
            partition_by: Vec::new(),
            order_by: Vec::new(),
            alias: alias.into(),
            frame: nodedb_query::WindowFrame::default(),
        }
    }

    fn entry(alias: &str) -> Projection {
        Projection::Computed {
            expr: SqlExpr::Function {
                name: "row_number".into(),
                args: Vec::new(),
                distinct: false,
            },
            alias: alias.into(),
        }
    }

    fn column(name: &str) -> SqlExpr {
        SqlExpr::Column {
            table: None,
            name: name.into(),
        }
    }

    #[test]
    fn a_listed_window_beside_a_star_reads_its_working_key() {
        let sort = SortKey {
            expr: column("k"),
            ascending: true,
            nulls_first: false,
        };
        let keyed = key_windows_beside_a_star(
            &[window("k")],
            &[Projection::Star, entry("k")],
            std::slice::from_ref(&sort),
        )
        .expect("the window moves");
        let key = "\0\0window:0:k";
        assert_eq!(keyed.specs[0].alias, key);
        assert!(matches!(
            &keyed.projection[1],
            Projection::Computed { expr: SqlExpr::Column { name, .. }, alias }
                if name == key && alias == "k"
        ));
        assert!(matches!(&keyed.sort_keys[0].expr, SqlExpr::Column { name, .. } if name == key));
    }

    #[test]
    fn no_star_or_no_listed_entry_moves_nothing() {
        assert!(key_windows_beside_a_star(&[window("k")], &[entry("k")], &[]).is_none());
        assert!(key_windows_beside_a_star(&[window("rn")], &[Projection::Star], &[]).is_none());
        let working = "\0\0distinct_on_row";
        assert!(
            key_windows_beside_a_star(&[window(working)], &[Projection::Star, entry(working)], &[])
                .is_none()
        );
    }
}
