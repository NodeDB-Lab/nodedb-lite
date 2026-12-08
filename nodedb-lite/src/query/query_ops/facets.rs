// SPDX-License-Identifier: Apache-2.0
//! FacetCounts — per-field value-frequency aggregation over a filtered collection.

use std::collections::HashMap;

use nodedb_types::SystemTimeScope;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::query_ops::joins::common::{
    apply_rls_and_filters, decode_filters, maps_to_result, scan_collection,
};
use crate::storage::engine::StorageEngine;

/// Compute per-field facet counts for a filtered collection.
///
/// For each field in `fields`, scans the (optionally filtered) collection and
/// returns `(value, count)` pairs sorted by count descending and truncated to
/// `limit_per_facet` (0 = unlimited).
///
/// Output rows have three columns: `field`, `value`, `count`.
pub async fn execute_facet_counts<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rls_filters: &[u8],
    filters: &[u8],
    fields: &[String],
    limit_per_facet: usize,
    scope: SystemTimeScope,
) -> Result<QueryResult, LiteError> {
    let parsed_rls = decode_filters(rls_filters)?;
    let parsed_filters = decode_filters(filters)?;
    let all_rows = scan_collection(engine, collection, scope).await?;
    let rows = apply_rls_and_filters(
        all_rows,
        &parsed_rls,
        &parsed_filters,
        &engine.crs_context(),
    )?;

    let mut output: Vec<HashMap<String, Value>> = Vec::new();

    for field in fields {
        let buckets = field_buckets(&rows, field)?;
        let take = if limit_per_facet == 0 {
            buckets.len()
        } else {
            limit_per_facet.min(buckets.len())
        };

        for (val, count) in buckets.into_iter().take(take) {
            let mut row: HashMap<String, Value> = HashMap::new();
            row.insert("field".to_string(), Value::String(field.clone()));
            row.insert("value".to_string(), val);
            row.insert("count".to_string(), Value::Integer(count as i64));
            output.push(row);
        }
    }

    Ok(maps_to_result(output))
}

/// The `(value, count)` buckets of `field` over `rows`, by count descending,
/// then by bucket identity ascending.
///
/// Rows bucket by value identity, so a decimal `1.5` and `1.50` are one
/// bucket. A bucket renders as its first row's value, so a decimal keeps the
/// scale that row stores.
fn field_buckets(
    rows: &[HashMap<String, Value>],
    field: &str,
) -> Result<Vec<(Value, u64)>, LiteError> {
    let mut counts: HashMap<String, (Value, u64)> = HashMap::new();
    for row in rows {
        let val = row.get(field).cloned().unwrap_or(Value::Null);
        let key = facet_key(&val)?;
        counts
            .entry(key)
            .and_modify(|(_, c)| *c += 1)
            .or_insert((val, 1));
    }
    let mut buckets: Vec<(String, Value, u64)> = counts
        .into_iter()
        .map(|(key, (val, count))| (key, val, count))
        .collect();
    buckets.sort_by(|(ka, _, ca), (kb, _, cb)| cb.cmp(ca).then_with(|| ka.cmp(kb)));
    Ok(buckets
        .into_iter()
        .map(|(_, val, count)| (val, count))
        .collect())
}

/// The bucket identity of one facet value: the canonical group identity,
/// the one a GROUP BY key takes.
fn facet_key(v: &Value) -> Result<String, LiteError> {
    crate::query::value_identity::values_identity(std::slice::from_ref(v))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_row(fields: &[(&str, Value)]) -> HashMap<String, Value> {
        fields
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    /// Buckets count each value and order by count descending.
    #[test]
    fn test_facet_counts_bucket_ordering() {
        let rows = vec![
            make_row(&[
                ("category", Value::String("electronics".into())),
                ("brand", Value::String("acme".into())),
            ]),
            make_row(&[
                ("category", Value::String("electronics".into())),
                ("brand", Value::String("acme".into())),
            ]),
            make_row(&[
                ("category", Value::String("electronics".into())),
                ("brand", Value::String("bravo".into())),
            ]),
            make_row(&[
                ("category", Value::String("clothing".into())),
                ("brand", Value::String("acme".into())),
            ]),
            make_row(&[
                ("category", Value::String("clothing".into())),
                ("brand", Value::String("charlie".into())),
            ]),
        ];

        let categories = field_buckets(&rows, "category").expect("buckets");
        assert_eq!(categories.len(), 2);
        assert_eq!(categories[0], (Value::String("electronics".into()), 3));

        let brands = field_buckets(&rows, "brand").expect("buckets");
        assert_eq!(brands.len(), 3);
        assert_eq!(brands[0], (Value::String("acme".into()), 3));
    }

    /// limit_per_facet=1 truncates to the top bucket per field.
    #[test]
    fn test_facet_counts_limit_per_facet() {
        let rows = vec![
            make_row(&[("color", Value::String("red".into()))]),
            make_row(&[("color", Value::String("red".into()))]),
            make_row(&[("color", Value::String("blue".into()))]),
        ];
        let truncated: Vec<_> = field_buckets(&rows, "color")
            .expect("buckets")
            .into_iter()
            .take(1)
            .collect();
        assert_eq!(truncated.len(), 1);
        assert_eq!(truncated[0].1, 2); // red appears twice
    }

    /// `1.5` and `1.50` are one bucket, rendered at its first row's scale.
    #[test]
    fn decimals_of_one_value_are_one_bucket() {
        let decimal = |text: &str| Value::Decimal(text.parse().expect("decimal"));
        let rows = vec![
            make_row(&[("d", decimal("1.50"))]),
            make_row(&[("d", decimal("1.5"))]),
            make_row(&[("d", decimal("2"))]),
        ];
        let buckets = field_buckets(&rows, "d").expect("buckets");
        assert_eq!(buckets.len(), 2);
        assert!(
            matches!(&buckets[0], (Value::Decimal(d), 2) if d.to_string() == "1.50"),
            "{buckets:?}"
        );
    }
}
