// SPDX-License-Identifier: Apache-2.0

//! `LiteVisitor` struct + `PlanVisitor` trait impl. Every method is a
//! one-line delegation to a sibling module split by statement family — see
//! `mod.rs` for the concern-to-module map. Adding a new `SqlPlan` variant
//! becomes a hard compile error here, which is the intended forcing
//! function for exhaustive coverage.

use nodedb_sql::PlanVisitor;
use nodedb_sql::temporal::TemporalScope;
use nodedb_sql::types::SqlValue;
use nodedb_sql::types::filter::Filter;
use nodedb_sql::types::query::EngineType;
use nodedb_sql::types_expr::SqlExpr;
use nodedb_sql::{
    AggregateVisitArgs, CreateArrayVisitArgs, DocumentIndexLookupVisitArgs,
    HybridSearchTripleVisitArgs, HybridSearchVisitArgs, InsertVisitArgs, JoinVisitArgs,
    LateralLoopVisitArgs, LateralTopKVisitArgs, MergeVisitArgs, RecursiveValueVisitArgs,
    ScanVisitArgs, SpatialScanVisitArgs, SubqueryVisitArgs, TextSearchVisitArgs,
    TimeseriesScanVisitArgs, UpdateFromVisitArgs, UpdateVisitArgs, UpsertVisitArgs,
    VectorPrimaryDeleteVisitArgs, VectorPrimaryInsertVisitArgs, VectorPrimaryUpdateVisitArgs,
    VectorSearchVisitArgs,
};

use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

use super::{admin, array, ddl, dml, kv, reads_combine, reads_scan, reads_search, vector};

use super::types::{LiteFut, LiteVisitor};

impl<'a, S: StorageEngine + 'a> PlanVisitor for LiteVisitor<'a, S> {
    type Output = LiteFut<'a>;
    type Error = LiteError;

    fn constant_result(
        &mut self,
        columns: &[String],
        values: &[SqlValue],
    ) -> Result<LiteFut<'a>, LiteError> {
        reads_scan::constant_result(self.engine, columns, values)
    }

    fn scan(&mut self, args: ScanVisitArgs<'_>) -> Result<LiteFut<'a>, LiteError> {
        reads_scan::scan(self.engine, self.context.txn, args)
    }

    fn point_get(
        &mut self,
        collection: &str,
        alias: Option<&str>,
        engine_type: EngineType,
        key_column: &str,
        key_value: &SqlValue,
    ) -> Result<LiteFut<'a>, LiteError> {
        reads_scan::point_get(
            self.engine,
            self.context.txn,
            collection,
            alias,
            engine_type,
            key_column,
            key_value,
        )
    }

    fn insert(&mut self, args: InsertVisitArgs<'_>) -> Result<LiteFut<'a>, LiteError> {
        dml::insert(self.engine, self.mutation_permit()?, args)
    }

    fn upsert(&mut self, args: UpsertVisitArgs<'_>) -> Result<LiteFut<'a>, LiteError> {
        dml::upsert(self.engine, self.mutation_permit()?, args)
    }

    fn update(&mut self, args: UpdateVisitArgs<'_>) -> Result<LiteFut<'a>, LiteError> {
        let UpdateVisitArgs {
            collection,
            engine: engine_type,
            assignments,
            valid_time,
            filters,
            target_keys,
            returning,
        } = args;
        // A columnar update reads valid time from its assignments. A
        // document update carries the change beside its assignments, since
        // a document row body never holds valid time.
        let (assignments, valid_time) = match engine_type {
            EngineType::DocumentSchemaless | EngineType::DocumentStrict => (
                std::borrow::Cow::Borrowed(assignments),
                nodedb_physical::physical_plan::ValidTimeChange {
                    from_ms: valid_time.from_ms,
                    until_ms: valid_time.until_ms,
                },
            ),
            EngineType::KeyValue
            | EngineType::Columnar
            | EngineType::Timeseries
            | EngineType::Spatial
            | EngineType::Array
            | EngineType::ContinuousAggregate
            | EngineType::StreamingMaterializedView => (
                nodedb_sql::valid_time::assignments_with_valid_time(assignments, &valid_time),
                nodedb_physical::physical_plan::ValidTimeChange::default(),
            ),
        };
        dml::update(
            self.engine,
            self.mutation_permit()?,
            dml::UpdateRequest {
                collection,
                engine_type,
                assignments: &assignments,
                valid_time,
                filters,
                target_keys,
                returning,
            },
        )
    }

    fn delete(
        &mut self,
        collection: &str,
        engine_type: EngineType,
        filters: &[Filter],
        target_keys: &[SqlValue],
        returning: Option<&nodedb_sql::types::ResolvedReturning>,
        _limit: Option<usize>,
    ) -> Result<LiteFut<'a>, LiteError> {
        dml::delete(
            self.engine,
            self.mutation_permit()?,
            collection,
            engine_type,
            filters,
            target_keys,
            returning,
        )
    }

    fn truncate(
        &mut self,
        collection: &str,
        engine: EngineType,
        restart_identity: bool,
    ) -> Result<LiteFut<'a>, LiteError> {
        admin::truncate(
            self.engine,
            self.mutation_permit()?,
            collection,
            engine,
            restart_identity,
        )
    }

    fn vector_search(&mut self, args: VectorSearchVisitArgs<'_>) -> Result<LiteFut<'a>, LiteError> {
        reads_search::vector_search(self.engine, self.context.txn, args)
    }

    fn text_search(&mut self, args: TextSearchVisitArgs<'_>) -> Result<LiteFut<'a>, LiteError> {
        reads_search::text_search(self.engine, args)
    }

    fn document_index_lookup(
        &mut self,
        args: DocumentIndexLookupVisitArgs<'_>,
    ) -> Result<LiteFut<'a>, LiteError> {
        reads_scan::document_index_lookup(self.engine, self.context.txn, args)
    }

    fn range_scan(
        &mut self,
        collection: &str,
        field: &str,
        lower: Option<&SqlValue>,
        upper: Option<&SqlValue>,
        limit: usize,
    ) -> Result<LiteFut<'a>, LiteError> {
        reads_scan::range_scan(
            self.engine,
            self.context.txn,
            collection,
            field,
            lower,
            upper,
            limit,
        )
    }

    fn insert_select(
        &mut self,
        target: &str,
        source: &nodedb_sql::types::SqlPlan,
        column_map: &[(String, SqlExpr)],
        source_columns: &[(String, String)],
        returning: Option<&nodedb_sql::types::ResolvedReturning>,
    ) -> Result<LiteFut<'a>, LiteError> {
        dml::insert_select(
            self.engine,
            self.context.clone(),
            target,
            source,
            column_map,
            source_columns,
            returning,
        )
    }

    fn update_from(&mut self, args: UpdateFromVisitArgs<'_>) -> Result<LiteFut<'a>, LiteError> {
        dml::update_from(self.engine, self.context.clone(), args)
    }

    fn join(&mut self, args: JoinVisitArgs<'_>) -> Result<LiteFut<'a>, LiteError> {
        reads_combine::join(self.engine, self.context.clone(), args)
    }

    fn aggregate(&mut self, args: AggregateVisitArgs<'_>) -> Result<LiteFut<'a>, LiteError> {
        reads_combine::aggregate(self.engine, self.context.clone(), args)
    }

    fn union(
        &mut self,
        inputs: &[nodedb_sql::types::SqlPlan],
        distinct: bool,
    ) -> Result<LiteFut<'a>, LiteError> {
        reads_combine::union(self.engine, self.context.clone(), inputs, distinct)
    }

    fn intersect(
        &mut self,
        left: &nodedb_sql::types::SqlPlan,
        right: &nodedb_sql::types::SqlPlan,
        all: bool,
    ) -> Result<LiteFut<'a>, LiteError> {
        reads_combine::intersect(self.engine, self.context.clone(), left, right, all)
    }

    fn except(
        &mut self,
        left: &nodedb_sql::types::SqlPlan,
        right: &nodedb_sql::types::SqlPlan,
        all: bool,
    ) -> Result<LiteFut<'a>, LiteError> {
        reads_combine::except(self.engine, self.context.clone(), left, right, all)
    }

    fn cte(
        &mut self,
        definitions: &[(String, nodedb_sql::types::SqlPlan)],
        outer: &nodedb_sql::types::SqlPlan,
    ) -> Result<LiteFut<'a>, LiteError> {
        reads_combine::cte(self.engine, self.context.clone(), definitions, outer)
    }

    fn subquery(&mut self, args: SubqueryVisitArgs<'_>) -> Result<LiteFut<'a>, LiteError> {
        reads_combine::subquery(self.engine, self.context.clone(), args)
    }

    fn merge(&mut self, args: MergeVisitArgs<'_>) -> Result<LiteFut<'a>, LiteError> {
        dml::merge(self.engine, self.context.clone(), args)
    }

    fn multi_vector_search(
        &mut self,
        collection: &str,
        query_vector: &[f32],
        top_k: usize,
        ef_search: usize,
        temporal: &TemporalScope,
    ) -> Result<LiteFut<'a>, LiteError> {
        reads_search::multi_vector_search(
            self.engine,
            collection,
            query_vector,
            top_k,
            ef_search,
            temporal,
        )
    }

    fn sparse_search(
        &mut self,
        collection: &str,
        field: &str,
        query_entries: &[(u32, f32)],
        top_k: Option<usize>,
        filters: &[Filter],
        temporal: &TemporalScope,
    ) -> Result<LiteFut<'a>, LiteError> {
        reads_search::sparse_search(
            self.engine,
            reads_search::SparseSearch {
                collection,
                field,
                query_entries,
                top_k,
                filters,
                temporal,
            },
        )
    }

    fn hybrid_search(&mut self, args: HybridSearchVisitArgs<'_>) -> Result<LiteFut<'a>, LiteError> {
        reads_search::hybrid_search(self.engine, args)
    }

    fn hybrid_search_triple(
        &mut self,
        args: HybridSearchTripleVisitArgs<'_>,
    ) -> Result<LiteFut<'a>, LiteError> {
        reads_search::hybrid_search_triple(self.engine, args)
    }

    fn spatial_scan(&mut self, args: SpatialScanVisitArgs<'_>) -> Result<LiteFut<'a>, LiteError> {
        reads_scan::spatial_scan(self.engine, args)
    }

    fn timeseries_scan(
        &mut self,
        args: TimeseriesScanVisitArgs<'_>,
    ) -> Result<LiteFut<'a>, LiteError> {
        reads_scan::timeseries_scan(self.engine, args)
    }

    fn timeseries_ingest(
        &mut self,
        collection: &str,
        rows: &[Vec<(String, SqlValue)>],
        valid_time: &[Option<nodedb_sql::types::ValidInterval>],
        returning: Option<&nodedb_sql::types::ResolvedReturning>,
    ) -> Result<LiteFut<'a>, LiteError> {
        // The timeseries ingest reads valid time from the row's own cells.
        let rows = nodedb_sql::valid_time::rows_with_valid_time(collection, rows, valid_time)?;
        dml::timeseries_ingest(
            self.engine,
            self.mutation_permit()?,
            collection,
            &rows,
            returning,
        )
    }

    fn vector_primary_insert(
        &mut self,
        args: VectorPrimaryInsertVisitArgs<'_>,
    ) -> Result<LiteFut<'a>, LiteError> {
        vector::vector_primary_insert(self.engine, self.mutation_permit()?, args)
    }

    fn vector_primary_delete(
        &mut self,
        args: VectorPrimaryDeleteVisitArgs<'_>,
    ) -> Result<LiteFut<'a>, LiteError> {
        vector::vector_primary_delete(self.engine, self.mutation_permit()?, args)
    }

    fn vector_primary_truncate(
        &mut self,
        collection: &str,
        field: &str,
        restart_identity: bool,
    ) -> Result<LiteFut<'a>, LiteError> {
        vector::vector_primary_truncate(
            self.engine,
            self.mutation_permit()?,
            collection,
            field,
            restart_identity,
        )
    }

    fn vector_primary_update(
        &mut self,
        args: VectorPrimaryUpdateVisitArgs<'_>,
    ) -> Result<LiteFut<'a>, LiteError> {
        vector::vector_primary_update(self.engine, self.mutation_permit()?, args)
    }

    fn recursive_scan(
        &mut self,
        plan: &nodedb_sql::types::RecursiveScanPlan,
    ) -> Result<LiteFut<'a>, LiteError> {
        reads_scan::recursive_scan(self.engine, plan)
    }

    fn recursive_value(
        &mut self,
        args: RecursiveValueVisitArgs<'_>,
    ) -> Result<LiteFut<'a>, LiteError> {
        reads_scan::recursive_value(self.engine, args)
    }

    fn lateral_top_k(&mut self, args: LateralTopKVisitArgs<'_>) -> Result<LiteFut<'a>, LiteError> {
        reads_scan::lateral_top_k(self.engine, self.context.clone(), args)
    }

    fn lateral_loop(&mut self, args: LateralLoopVisitArgs<'_>) -> Result<LiteFut<'a>, LiteError> {
        reads_scan::lateral_loop(self.engine, self.context.clone(), args)
    }

    fn kv_insert(
        &mut self,
        collection: &str,
        entries: &[(SqlValue, Vec<(String, SqlValue)>)],
        ttl_secs: &[Option<u64>],
        intent: nodedb_sql::types::plan::KvInsertIntent,
        on_conflict_updates: &[(String, SqlExpr)],
        returning: Option<&nodedb_sql::types::ResolvedReturning>,
    ) -> Result<LiteFut<'a>, LiteError> {
        kv::kv_insert(
            self.engine,
            collection,
            entries,
            ttl_secs,
            intent,
            on_conflict_updates,
            returning,
        )
    }

    fn create_array(&mut self, args: CreateArrayVisitArgs<'_>) -> Result<LiteFut<'a>, LiteError> {
        ddl::create_array(self.engine, args)
    }

    fn drop_array(&mut self, name: &str, if_exists: bool) -> Result<LiteFut<'a>, LiteError> {
        ddl::drop_array(self.engine, name, if_exists)
    }

    fn alter_array(
        &mut self,
        args: nodedb_sql::AlterArrayVisitArgs<'_>,
    ) -> Result<LiteFut<'a>, LiteError> {
        ddl::alter_array(self.engine, args)
    }

    fn insert_array(
        &mut self,
        name: &str,
        rows: &[nodedb_sql::types_array::ArrayInsertRow],
        valid_time: Option<nodedb_sql::types::ValidInterval>,
    ) -> Result<LiteFut<'a>, LiteError> {
        array::insert_array(self.engine, name, rows, valid_time)
    }

    fn delete_array(
        &mut self,
        name: &str,
        coords: &[Vec<nodedb_sql::types_array::ArrayCoordLiteral>],
    ) -> Result<LiteFut<'a>, LiteError> {
        array::delete_array(self.engine, name, coords)
    }

    fn array_slice(
        &mut self,
        args: nodedb_sql::ArraySliceVisitArgs<'_>,
    ) -> Result<LiteFut<'a>, LiteError> {
        array::array_slice(self.engine, args)
    }

    fn array_agg(
        &mut self,
        args: nodedb_sql::ArrayAggVisitArgs<'_>,
    ) -> Result<LiteFut<'a>, LiteError> {
        array::array_agg(self.engine, args)
    }

    fn array_elementwise(
        &mut self,
        left: &str,
        right: &str,
        op: nodedb_sql::types_array::ArrayBinaryOpAst,
        attr: &str,
        temporal: &TemporalScope,
    ) -> Result<LiteFut<'a>, LiteError> {
        array::array_elementwise(self.engine, left, right, op, attr, temporal)
    }

    fn array_flush(&mut self, name: &str) -> Result<LiteFut<'a>, LiteError> {
        array::array_flush(self.engine, name)
    }

    fn array_compact(&mut self, name: &str) -> Result<LiteFut<'a>, LiteError> {
        array::array_compact(self.engine, name)
    }

    fn create_index(
        &mut self,
        index_name: Option<&str>,
        collection: &str,
        field: &str,
        unique: bool,
        if_not_exists: bool,
        case_insensitive: bool,
    ) -> Result<LiteFut<'a>, LiteError> {
        admin::create_index(
            self.engine,
            index_name,
            collection,
            field,
            unique,
            if_not_exists,
            case_insensitive,
        )
    }

    fn drop_index(
        &mut self,
        index_name: &str,
        collection: Option<&str>,
        if_exists: bool,
    ) -> Result<LiteFut<'a>, LiteError> {
        admin::drop_index(self.engine, index_name, collection, if_exists)
    }
}
