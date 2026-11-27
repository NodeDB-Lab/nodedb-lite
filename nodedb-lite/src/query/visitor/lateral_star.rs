// SPDX-License-Identifier: Apache-2.0
//! The columns a `*` over LATERAL rows lists.
//!
//! A LATERAL row merges the outer row, keyed `<outer alias>.<column>`, and
//! one inner row, keyed `<lateral alias>.<column>`. A merged outer row, such
//! as a join's, keeps its own qualified keys. When both sides are
//! closed, a star lists the outer columns in declared order, then the inner
//! ones, then every unlisted key in byte order. An inner SELECT list of
//! named entries closes the inner side in its own order. Over any open side
//! a star lists every key in byte order.

use nodedb_sql::types::query::Projection;
use nodedb_types::result::QueryResult;

use crate::error::LiteError;
use crate::query::query_ops::joins::common::maps_to_result_with_projection;
use crate::query::query_ops::lateral_columns::InnerColumns;
use crate::query::query_ops::lateral_top_k::LateralRows;

use super::join_star::{SideStar, expand_join_projection, is_star_column, join_star_order};
use super::side_catalog::Declared;

/// How a star over LATERAL rows reads each side.
pub(super) struct LateralSides<'a> {
    pub(super) outer_alias: &'a str,
    pub(super) lateral_alias: &'a str,
    /// The outer read's declared columns. `None` for an open outer side.
    pub(super) outer: Option<Declared>,
    /// The inner SELECT list. `None` keeps every inner field.
    pub(super) inner_list: Option<&'a InnerColumns>,
    /// The inner read's declared columns. `None` for an open inner side.
    pub(super) inner: Option<Declared>,
}

/// The LATERAL result: the merged rows of `lateral` shaped to the outer
/// target list `projection`.
pub(super) fn shape(
    lateral: LateralRows,
    projection: &[Projection],
    sides: LateralSides<'_>,
) -> Result<QueryResult, LiteError> {
    // An empty alias marks a merged outer side, whose keys are qualified
    // already.
    let qualify = |alias: &str, columns: &[String]| -> Vec<String> {
        columns
            .iter()
            .filter(|column| is_star_column(column))
            .map(|column| {
                if alias.is_empty() {
                    column.clone()
                } else {
                    format!("{alias}.{column}")
                }
            })
            .collect()
    };
    let mut covered: Vec<String> = Vec::new();
    for (alias, declared) in [
        (sides.outer_alias, &sides.outer),
        (sides.lateral_alias, &sides.inner),
    ] {
        if let Some(declared) = declared {
            covered.extend(qualify(alias, &declared.covered));
        }
    }
    let outer = sides
        .outer
        .as_ref()
        .map(|declared| qualify(sides.outer_alias, &declared.keys));
    let inner: Option<Vec<String>> = match sides.inner_list {
        Some(list) if !list.keeps_every_field() => Some(
            list.outputs()
                .map(|output| format!("{}.{output}", sides.lateral_alias))
                .collect(),
        ),
        // A star beside named entries lists no closed set of columns.
        Some(list) if list.outputs().next().is_some() => None,
        Some(_) | None => sides
            .inner
            .as_ref()
            .map(|declared| qualify(sides.lateral_alias, &declared.keys)),
    };
    let listed: Vec<&String> = outer.iter().chain(inner.iter()).flatten().collect();
    let mut unlisted: Vec<String> = lateral
        .rows
        .iter()
        .flat_map(|row| row.keys())
        .filter(|key| {
            is_star_column(key)
                && !covered.contains(*key)
                && !listed.iter().any(|column| column == key)
        })
        .cloned()
        .collect();
    unlisted.sort();
    unlisted.dedup();
    let star = join_star_order(&[
        SideStar {
            listed: outer,
            unlisted: Vec::new(),
        },
        SideStar {
            listed: inner,
            unlisted,
        },
    ]);
    let proj = expand_join_projection(projection, &star, "LATERAL")?;
    Ok(maps_to_result_with_projection(
        lateral.rows,
        Vec::new(),
        &proj,
    ))
}
