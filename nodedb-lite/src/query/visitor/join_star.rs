// SPDX-License-Identifier: Apache-2.0
//! A join target list with its stars expanded over the merged row.
//!
//! A lone `*` over full sides keeps every merged column, and the join
//! executor lists them. Any other list holding a star expands it here, in
//! place, so `t.*` beside named columns keeps both. A side that shows only
//! some of its fields always expands, so its hidden fields stay hidden.
//! `*` lists every column, and `t.*` the columns qualified by `t`.

use nodedb_physical::physical_plan::query::JoinProjection;
use nodedb_sql::types::query::Projection;

use crate::error::LiteError;

use super::projection::join_projections;

/// `projection` as join projections over a merged row whose shown columns
/// are `columns`, in their star order. `narrowed` is true when a side shows
/// only some of its fields.
pub(super) fn expand_join_projection(
    projection: &[Projection],
    columns: &[String],
    narrowed: bool,
    context: &str,
) -> Result<Vec<JoinProjection>, LiteError> {
    let has_star = projection
        .iter()
        .any(|item| matches!(item, Projection::Star | Projection::QualifiedStar(_)));
    if !has_star || (!narrowed && matches!(projection, [Projection::Star])) {
        return join_projections(projection, context);
    }
    let pass_through = |column: &String| JoinProjection {
        source: column.clone(),
        output: column.clone(),
    };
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

    #[test]
    fn a_qualified_star_beside_a_named_column_keeps_both() {
        let expanded = expand_join_projection(
            &[
                Projection::Column("u.name".into()),
                Projection::QualifiedStar("x".into()),
            ],
            &columns(),
            false,
            "JOIN",
        )
        .expect("expand");
        assert_eq!(sources(&expanded), vec!["u.name", "x.amount"]);
    }

    #[test]
    fn a_lone_star_keeps_the_executor_listing() {
        let expanded =
            expand_join_projection(&[Projection::Star], &columns(), false, "JOIN").expect("expand");
        assert!(expanded.is_empty());
    }

    #[test]
    fn a_lone_star_over_a_narrowed_side_lists_only_the_shown_columns() {
        let shown = vec!["u.id".to_string(), "x.amount".to_string()];
        let expanded =
            expand_join_projection(&[Projection::Star], &shown, true, "JOIN").expect("expand");
        assert_eq!(sources(&expanded), vec!["u.id", "x.amount"]);
    }
}
