// SPDX-License-Identifier: Apache-2.0
//! The declared columns of a join or LATERAL side, from Lite's catalog.
//!
//! A side that reads a named collection is closed when the collection
//! accepts no undeclared field: a strict, columnar-family or KV collection.
//! Its star lists the declared columns in schema order. A read with a
//! SELECT list of named entries lists those entries in their order. A
//! nested join or a LATERAL is closed when every collection it reads is. A
//! statement binding, a schemaless collection and any other plan are open.

use std::collections::HashSet;

use super::projection::is_star;
use nodedb_sql::types::query::Projection;
use nodedb_sql::types::{
    DocumentIndexLookupPlan, HybridSearchPlan, HybridSearchTriplePlan, JoinType, RangeScanPlan,
    RecursiveScanPlan, SqlPlan, TextSearchPlan, TimeseriesScanPlan,
};
use nodedb_types::columnar::schema::is_reserved_bitemporal_column;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::statement_rows::StatementRows;
use crate::storage::engine::StorageEngine;

/// The columns a closed side declares, as the side's rows key them.
pub(crate) struct Declared {
    /// The row key of each declared column, in declared order.
    pub(crate) keys: Vec<String>,
    /// Declared names a star does not list: each one's column reads another
    /// row key, as a KV primary key reads `key`.
    pub(crate) covered: Vec<String>,
}

impl Declared {
    fn of(keys: Vec<String>) -> Self {
        Self {
            keys,
            covered: Vec::new(),
        }
    }
}

/// What one leaf of a side reads.
enum Leaf<'p> {
    /// A whole-row read of the named collection.
    Collection(&'p str),
    /// A read whose SELECT list names its columns.
    Listed,
    /// A plan that reads no stored collection by name.
    Open,
}

/// The declared columns of the side `plan`, whose read returned the
/// columns `columns` in order. `None` for an open side. `bindings` are the
/// statement's derived relations, which declare no columns.
pub(crate) async fn side_declared<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    bindings: &StatementRows,
    plan: &SqlPlan,
    columns: &[String],
) -> Result<Option<Declared>, LiteError> {
    let mut leaves = Vec::new();
    collect_leaves(plan, &mut leaves);
    let mut whole_row = None;
    for leaf in &leaves {
        match leaf {
            Leaf::Open => return Ok(None),
            Leaf::Listed => {}
            Leaf::Collection(collection) => {
                let Some(declared) =
                    collection_declared(engine, bindings, collection, columns).await?
                else {
                    return Ok(None);
                };
                whole_row = Some(declared);
            }
        }
    }
    // One whole-row read lists its catalog order. A listed read or a join
    // returns its columns in star order already.
    Ok(Some(match whole_row {
        Some(declared) if leaves.len() == 1 => declared,
        Some(_) | None => Declared::of(
            columns
                .iter()
                .filter(|column| super::join_star::is_star_column(column))
                .cloned()
                .collect(),
        ),
    }))
}

/// The declared columns of the collection `collection` that its read
/// returned as `read`, in schema order. A private storage column, such as
/// an implicit row id, is declared but never read, so it stays out. `None`
/// when a statement binding shadows the name, when the collection accepts
/// undeclared fields, or when no engine holds it.
pub(crate) async fn collection_declared<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    bindings: &StatementRows,
    collection: &str,
    read: &[String],
) -> Result<Option<Declared>, LiteError> {
    if bindings.get(collection).is_some() {
        return Ok(None);
    }
    let mut declared = match schema_declared(engine, collection).await? {
        Some(declared) => declared,
        None => return Ok(None),
    };
    declared.keys.retain(|key| read.contains(key));
    Ok(Some(declared))
}

/// The declared columns of `collection` in schema order, from its strict,
/// columnar or KV schema.
async fn schema_declared<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<Option<Declared>, LiteError> {
    if let Some(schema) = engine.strict.schema(collection) {
        return Ok(Some(Declared::of(
            schema
                .columns
                .iter()
                .filter(|column| !is_reserved_bitemporal_column(&column.name))
                .map(|column| column.name.clone())
                .collect(),
        )));
    }
    if let Some(schema) = engine.columnar.schema(collection)? {
        return Ok(Some(Declared::of(
            schema
                .columns
                .iter()
                .map(|column| column.name.clone())
                .collect(),
        )));
    }
    let Some(columns) =
        crate::query::kv_ops::writes::statement::declared_row_keys(engine, collection).await?
    else {
        return Ok(None);
    };
    let covered = columns
        .iter()
        .filter(|(key, name)| key != name)
        .map(|(_, name)| name.clone())
        .collect();
    Ok(Some(Declared {
        keys: columns.into_iter().map(|(key, _)| key).collect(),
        covered,
    }))
}

/// The qualifier a join's merged row keys the fields of side `plan` by:
/// its alias, else the collection it reads by name, as Origin qualifies a
/// read with no alias slot. A derived table takes its body's qualifier.
/// `None` for a plan that reads no collection by name.
///
/// A grouped timeseries scan emits group rows, as an aggregate does. Their
/// keys are bare, so the side has no qualifier.
pub(crate) fn row_qualifier(plan: &SqlPlan) -> Option<&str> {
    match plan {
        SqlPlan::TimeseriesScan(scan) if emits_group_rows(scan) => None,
        SqlPlan::Scan {
            collection, alias, ..
        }
        | SqlPlan::PointGet {
            collection, alias, ..
        }
        | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan {
            collection, alias, ..
        }) => Some(alias.as_deref().unwrap_or(collection)),
        SqlPlan::RangeScan(RangeScanPlan { collection, .. })
        | SqlPlan::TimeseriesScan(TimeseriesScanPlan { collection, .. })
        | SqlPlan::SpatialScan { collection, .. }
        | SqlPlan::VectorSearch { collection, .. }
        | SqlPlan::MultiVectorSearch { collection, .. }
        | SqlPlan::SparseSearch { collection, .. }
        | SqlPlan::TextSearch(TextSearchPlan { collection, .. })
        | SqlPlan::HybridSearch(HybridSearchPlan { collection, .. })
        | SqlPlan::HybridSearchTriple(HybridSearchTriplePlan { collection, .. })
        | SqlPlan::RecursiveScan(RecursiveScanPlan { collection, .. }) => Some(collection),
        SqlPlan::Cte(plan) => row_qualifier(&plan.outer),
        SqlPlan::Subquery { input, .. } => row_qualifier(input),
        SqlPlan::Join { .. }
        | SqlPlan::ConstantResult { .. }
        | SqlPlan::Insert { .. }
        | SqlPlan::KvInsert { .. }
        | SqlPlan::Upsert { .. }
        | SqlPlan::InsertSelect { .. }
        | SqlPlan::Update { .. }
        | SqlPlan::UpdateFrom { .. }
        | SqlPlan::Delete { .. }
        | SqlPlan::Truncate { .. }
        | SqlPlan::Aggregate { .. }
        | SqlPlan::TimeseriesIngest { .. }
        | SqlPlan::Union { .. }
        | SqlPlan::Intersect { .. }
        | SqlPlan::Except { .. }
        | SqlPlan::RecursiveValue { .. }
        | SqlPlan::CreateArray { .. }
        | SqlPlan::DropArray { .. }
        | SqlPlan::AlterArray { .. }
        | SqlPlan::InsertArray { .. }
        | SqlPlan::DeleteArray { .. }
        | SqlPlan::ArraySlice { .. }
        | SqlPlan::ArrayAgg { .. }
        | SqlPlan::ArrayElementwise { .. }
        | SqlPlan::ArrayFlush { .. }
        | SqlPlan::ArrayCompact { .. }
        | SqlPlan::Merge { .. }
        | SqlPlan::LateralTopK { .. }
        | SqlPlan::LateralLoop { .. }
        | SqlPlan::VectorPrimaryInsert { .. }
        | SqlPlan::VectorPrimaryDelete { .. }
        | SqlPlan::VectorPrimaryTruncate { .. }
        | SqlPlan::VectorPrimaryUpdate { .. }
        | SqlPlan::CreateIndex { .. }
        | SqlPlan::DropIndex { .. } => None,
    }
}

/// Whether the timeseries scan `scan` emits group rows: it groups or
/// aggregates. A raw scan emits the stored rows.
fn emits_group_rows(scan: &TimeseriesScanPlan) -> bool {
    !scan.aggregates.is_empty() || !scan.group_keys.is_empty()
}

/// The qualifier a LATERAL row keys its outer fields by: the outer alias,
/// else the name of the collection a scan, point read or index lookup
/// reads, as Origin's lowering names it. Empty for any other outer plan,
/// whose rows carry their merged keys already.
pub(crate) fn lateral_outer_qualifier(alias: Option<&str>, outer: &SqlPlan) -> String {
    if let Some(alias) = alias {
        return alias.to_string();
    }
    let (SqlPlan::Scan { collection, .. }
    | SqlPlan::PointGet { collection, .. }
    | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan { collection, .. })) = outer
    else {
        return String::new();
    };
    collection.clone()
}

/// Insert into `out` each qualifier a merged row of `plan` keys its fields
/// by: the qualifier of every relation a join reads, and of a LATERAL its
/// outer qualifier and its alias.
pub(crate) fn merged_qualifiers(plan: &SqlPlan, out: &mut HashSet<String>) {
    match plan {
        SqlPlan::Join { left, right, .. } => {
            merged_qualifiers(left, out);
            merged_qualifiers(right, out);
        }
        SqlPlan::LateralTopK(lateral) => lateral_qualifiers(
            lateral.outer_alias.as_deref(),
            &lateral.outer,
            &lateral.lateral_alias,
            out,
        ),
        SqlPlan::LateralLoop(lateral) => lateral_qualifiers(
            lateral.outer_alias.as_deref(),
            &lateral.outer,
            &lateral.lateral_alias,
            out,
        ),
        other => {
            if let Some(qualifier) = row_qualifier(other) {
                out.insert(qualifier.to_string());
            }
        }
    }
}

/// Insert into `out` the qualifiers of a LATERAL row: its outer side's,
/// then its alias `alias`.
fn lateral_qualifiers(
    outer_alias: Option<&str>,
    outer: &SqlPlan,
    alias: &str,
    out: &mut HashSet<String>,
) {
    let qualifier = lateral_outer_qualifier(outer_alias, outer);
    if qualifier.is_empty() {
        merged_qualifiers(outer, out);
    } else {
        out.insert(qualifier);
    }
    out.insert(alias.to_string());
}

/// Push what each leaf of `plan` reads onto `out`. A join contributes the
/// leaves of both its sides.
fn collect_leaves<'p>(plan: &'p SqlPlan, out: &mut Vec<Leaf<'p>>) {
    match plan {
        // A scalar cross or scalar left join emits its outer rows, and its
        // star lists the outer side alone, in star order.
        SqlPlan::Join {
            left,
            join_type: JoinType::ScalarCross | JoinType::ScalarLeft,
            ..
        } => {
            collect_leaves(left, out);
            out.push(Leaf::Listed);
        }
        SqlPlan::Join { left, right, .. } => {
            collect_leaves(left, out);
            collect_leaves(right, out);
        }
        // A LATERAL lists its outer side, then its inner side, in star
        // order. A SELECT list of named entries lists them.
        SqlPlan::LateralTopK(plan) if lists_named_entries(&plan.projection) => {
            out.push(Leaf::Listed)
        }
        SqlPlan::LateralLoop(plan) if lists_named_entries(&plan.projection) => {
            out.push(Leaf::Listed)
        }
        SqlPlan::LateralTopK(plan) => {
            collect_leaves(&plan.outer, out);
            out.push(read_leaf(&plan.inner_collection, &plan.inner_projection));
        }
        SqlPlan::LateralLoop(plan) => {
            collect_leaves(&plan.outer, out);
            collect_leaves(&plan.inner, out);
        }
        SqlPlan::Scan {
            collection,
            projection,
            ..
        }
        | SqlPlan::PointGet {
            collection,
            projection,
            ..
        }
        | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan {
            collection,
            projection,
            ..
        }) => out.push(read_leaf(collection, projection)),
        SqlPlan::RangeScan(RangeScanPlan { collection, .. })
        | SqlPlan::TimeseriesScan(TimeseriesScanPlan { collection, .. })
        | SqlPlan::SpatialScan { collection, .. }
        | SqlPlan::VectorSearch { collection, .. }
        | SqlPlan::MultiVectorSearch { collection, .. }
        | SqlPlan::SparseSearch { collection, .. }
        | SqlPlan::TextSearch(TextSearchPlan { collection, .. })
        | SqlPlan::HybridSearch(HybridSearchPlan { collection, .. })
        | SqlPlan::HybridSearchTriple(HybridSearchTriplePlan { collection, .. })
        | SqlPlan::RecursiveScan(RecursiveScanPlan { collection, .. }) => {
            out.push(Leaf::Collection(collection))
        }
        // A derived table's rows carry the keys its body emits. Every other
        // plan reads no single stored collection.
        SqlPlan::Cte { .. }
        | SqlPlan::Subquery { .. }
        | SqlPlan::ConstantResult { .. }
        | SqlPlan::Insert { .. }
        | SqlPlan::KvInsert { .. }
        | SqlPlan::Upsert { .. }
        | SqlPlan::InsertSelect { .. }
        | SqlPlan::Update { .. }
        | SqlPlan::UpdateFrom { .. }
        | SqlPlan::Delete { .. }
        | SqlPlan::Truncate { .. }
        | SqlPlan::Aggregate { .. }
        | SqlPlan::TimeseriesIngest { .. }
        | SqlPlan::Union { .. }
        | SqlPlan::Intersect { .. }
        | SqlPlan::Except { .. }
        | SqlPlan::RecursiveValue { .. }
        | SqlPlan::CreateArray { .. }
        | SqlPlan::DropArray { .. }
        | SqlPlan::AlterArray { .. }
        | SqlPlan::InsertArray { .. }
        | SqlPlan::DeleteArray { .. }
        | SqlPlan::ArraySlice { .. }
        | SqlPlan::ArrayAgg { .. }
        | SqlPlan::ArrayElementwise { .. }
        | SqlPlan::ArrayFlush { .. }
        | SqlPlan::ArrayCompact { .. }
        | SqlPlan::Merge { .. }
        | SqlPlan::VectorPrimaryInsert { .. }
        | SqlPlan::VectorPrimaryDelete { .. }
        | SqlPlan::VectorPrimaryTruncate { .. }
        | SqlPlan::VectorPrimaryUpdate { .. }
        | SqlPlan::CreateIndex { .. }
        | SqlPlan::DropIndex { .. } => out.push(Leaf::Open),
    }
}

/// Whether the SELECT list `projection` names each of its entries: no star
/// and at least one entry.
fn lists_named_entries(projection: &[Projection]) -> bool {
    !projection.is_empty() && !projection.iter().any(is_star)
}

/// The leaf a read of `collection` through `projection` is. An empty list
/// reads the whole row. A list of named entries lists them. A star beside
/// named entries lists no closed set of columns.
fn read_leaf<'p>(collection: &'p str, projection: &[Projection]) -> Leaf<'p> {
    let stars = projection.iter().filter(|p| is_star(p)).count();
    if stars == projection.len() {
        Leaf::Collection(collection)
    } else if stars == 0 {
        Leaf::Listed
    } else {
        Leaf::Open
    }
}
