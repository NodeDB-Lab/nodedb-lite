// SPDX-License-Identifier: Apache-2.0
//! A join target list with its stars expanded over the merged row.
//!
//! Every star expands here, in place, so `t.*` beside named columns keeps
//! both. An empty list keeps every merged column, as a lone `*` does. `*`
//! lists every shown column, and `t.*` the columns qualified by `t`.
//!
//! A star over closed sides lists each side's columns in its declared order,
//! left side first, then every unlisted key in byte order. A star over any
//! open side lists every key in byte order, as a star over rows does.

use nodedb_physical::physical_plan::query::JoinProjection;
use nodedb_sql::types::query::Projection;
use nodedb_types::columnar::schema::is_reserved_bitemporal_column;

use crate::error::LiteError;

use super::projection::join_projections;

/// The columns a star lists over one join side.
pub(crate) struct SideStar {
    /// The side's columns in declared or SELECT-list order. `None` when the
    /// side is open: it accepts undeclared fields or reads no stored relation.
    pub(crate) listed: Option<Vec<String>>,
    /// Every other key the side's rows hold, in byte order.
    pub(crate) unlisted: Vec<String>,
}

/// Whether a star lists the row key `column`. Working keys and the strict
/// bitemporal slots stay hidden.
pub(crate) fn is_star_column(column: &str) -> bool {
    super::working_keys::is_visible(column)
        && !is_reserved_bitemporal_column(column.rsplit_once('.').map_or(column, |(_, name)| name))
}

/// The columns a star over the merged rows of `sides` lists, in order.
pub(crate) fn join_star_order(sides: &[SideStar]) -> Vec<String> {
    fn push(column: &str, ordered: &mut Vec<String>) {
        if !ordered.iter().any(|seen| seen == column) {
            ordered.push(column.to_string());
        }
    }
    let mut ordered: Vec<String> = Vec::new();
    if sides.iter().all(|side| side.listed.is_some()) {
        for side in sides {
            for column in side.listed.iter().flatten() {
                push(column, &mut ordered);
            }
        }
        let mut unlisted: Vec<&String> = sides.iter().flat_map(|s| &s.unlisted).collect();
        unlisted.sort();
        for column in unlisted {
            push(column, &mut ordered);
        }
        return ordered;
    }
    let mut every: Vec<&String> = sides
        .iter()
        .flat_map(|side| side.listed.iter().flatten().chain(&side.unlisted))
        .collect();
    every.sort();
    for column in every {
        push(column, &mut ordered);
    }
    ordered
}

/// `projection` as join projections over a merged row whose shown columns
/// are `columns`, in their star order.
pub(super) fn expand_join_projection(
    projection: &[Projection],
    columns: &[String],
    context: &str,
) -> Result<Vec<JoinProjection>, LiteError> {
    let pass_through = |column: &String| JoinProjection {
        source: column.clone(),
        output: column.clone(),
    };
    if projection.is_empty() {
        return Ok(columns.iter().map(pass_through).collect());
    }
    let mut expanded = Vec::with_capacity(columns.len() + projection.len());
    for item in projection {
        match item {
            Projection::Star => expanded.extend(columns.iter().map(pass_through)),
            Projection::QualifiedStar(qualifier) => {
                let prefix = format!("{qualifier}.");
                expanded.extend(
                    columns
                        .iter()
                        .filter(|column| column.starts_with(&prefix))
                        .map(pass_through),
                );
            }
            named => expanded.extend(join_projections(std::slice::from_ref(named), context)?),
        }
    }
    Ok(expanded)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn columns() -> Vec<String> {
        ["u.id", "u.name", "x.amount"]
            .into_iter()
            .map(String::from)
            .collect()
    }

    fn sources(projection: &[JoinProjection]) -> Vec<&str> {
        projection.iter().map(|p| p.source.as_str()).collect()
    }

    fn strings(items: &[&str]) -> Vec<String> {
        items.iter().map(|item| (*item).to_string()).collect()
    }

    #[test]
    fn a_qualified_star_beside_a_named_column_keeps_both() {
        let expanded = expand_join_projection(
            &[
                Projection::Column("u.name".into()),
                Projection::QualifiedStar("x".into()),
            ],
            &columns(),
            "JOIN",
        )
        .expect("expand");
        assert_eq!(sources(&expanded), vec!["u.name", "x.amount"]);
    }

    #[test]
    fn a_lone_star_and_an_empty_list_list_every_shown_column() {
        for projection in [vec![Projection::Star], Vec::new()] {
            let expanded = expand_join_projection(&projection, &columns(), "JOIN").expect("expand");
            assert_eq!(sources(&expanded), vec!["u.id", "u.name", "x.amount"]);
        }
    }

    #[test]
    fn closed_sides_keep_their_declared_order_left_first() {
        let sides = [
            SideStar {
                listed: Some(strings(&["l.id", "l.value"])),
                unlisted: Vec::new(),
            },
            SideStar {
                listed: Some(strings(&["e.value", "e.id"])),
                unlisted: strings(&["e.extra"]),
            },
        ];
        assert_eq!(
            join_star_order(&sides),
            ["l.id", "l.value", "e.value", "e.id", "e.extra"]
        );
    }

    #[test]
    fn an_open_side_lists_every_key_in_byte_order() {
        let sides = [
            SideStar {
                listed: Some(strings(&["l.value", "l.id"])),
                unlisted: Vec::new(),
            },
            SideStar {
                listed: None,
                unlisted: strings(&["d.b", "d.a"]),
            },
        ];
        assert_eq!(join_star_order(&sides), ["d.a", "d.b", "l.id", "l.value"]);
    }
}
