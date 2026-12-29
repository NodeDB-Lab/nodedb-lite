// SPDX-License-Identifier: Apache-2.0

//! Physical visitor admission context and operation routing.

use std::future::Future;
use std::pin::Pin;

use nodedb_physical::PhysicalTaskVisitor;
use nodedb_physical::physical_plan::{
    ArrayOp, ColumnarOp, CrdtOp, DocumentOp, GraphOp, KvOp, MetaOp, QueryOp, SpatialOp, TextOp,
    TimeseriesOp, VectorOp,
};
use nodedb_types::result::QueryResult;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

#[cfg(feature = "array")]
use super::array;
#[cfg(feature = "columnar")]
use super::columnar;
#[cfg(feature = "graph")]
use super::graph;
use super::read_visibility::read_operation;
#[cfg(feature = "spatial")]
use super::spatial;
use super::timeseries;
use super::{crdt, document};
use super::{kv, meta, query};

#[cfg(not(target_arch = "wasm32"))]
pub(crate) type LitePhysicalFut<'a> =
    Pin<Box<dyn Future<Output = Result<QueryResult, LiteError>> + Send + 'a>>;

#[cfg(target_arch = "wasm32")]
pub(crate) type LitePhysicalFut<'a> =
    Pin<Box<dyn Future<Output = Result<QueryResult, LiteError>> + 'a>>;

pub(crate) struct LiteDataPlaneVisitor<'a, S: StorageEngine> {
    pub(crate) engine: &'a LiteQueryEngine<S>,
    pub(crate) permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
}

impl<'a, S: StorageEngine> LiteDataPlaneVisitor<'a, S> {
    pub(crate) fn new(engine: &'a LiteQueryEngine<S>) -> Self {
        Self {
            engine,
            permit: None,
        }
    }
}

impl<'a, S: StorageEngine + 'a> PhysicalTaskVisitor for LiteDataPlaneVisitor<'a, S> {
    type Output = LitePhysicalFut<'a>;
    type Error = LiteError;

    fn vector(&mut self, op: &VectorOp) -> Result<LitePhysicalFut<'a>, LiteError> {
        self.engine.fts_state.commits.check_readable()?;

        #[cfg(feature = "vector")]
        {
            read_operation(
                self.engine,
                matches!(
                    op,
                    VectorOp::Search { .. }
                        | VectorOp::MultiSearch { .. }
                        | VectorOp::SparseSearch { .. }
                        | VectorOp::MultiVectorScoreSearch { .. }
                        | VectorOp::QueryStats { .. }
                ),
                || match self.permit {
                    Some(permit) => super::super::vector_op::execute_vector_op_admitted(
                        self.engine,
                        Some(permit),
                        op,
                    ),
                    None => super::super::vector_op::execute_vector_op(self.engine, op),
                },
            )
        }
        #[cfg(not(feature = "vector"))]
        {
            let _ = op;
            Err(LiteError::EngineNotCompiled {
                engine: "vector",
                feature: "vector",
            })
        }
    }

    fn array(&mut self, op: &ArrayOp) -> Result<LitePhysicalFut<'a>, LiteError> {
        #[cfg(feature = "array")]
        {
            array::dispatch(self.engine, op)
        }
        #[cfg(not(feature = "array"))]
        {
            let _ = op;
            Err(LiteError::EngineNotCompiled {
                engine: "array",
                feature: "array",
            })
        }
    }

    fn text(&mut self, op: &TextOp) -> Result<LitePhysicalFut<'a>, LiteError> {
        self.engine.fts_state.commits.check_readable()?;

        #[cfg(feature = "fts")]
        {
            read_operation(
                self.engine,
                matches!(
                    op,
                    TextOp::Search { .. }
                        | TextOp::BM25ScoreScan { .. }
                        | TextOp::PhraseSearch { .. }
                        | TextOp::HybridSearch { .. }
                        | TextOp::HybridSearchTriple { .. }
                ),
                || match self.permit {
                    Some(permit) => super::super::text_op::execute_text_op_admitted(
                        self.engine,
                        Some(permit),
                        op,
                    ),
                    None => super::super::text_op::execute_text_op(self.engine, op),
                },
            )
        }
        #[cfg(not(feature = "fts"))]
        {
            let _ = op;
            Err(LiteError::EngineNotCompiled {
                engine: "fts",
                feature: "fts",
            })
        }
    }

    fn document(&mut self, op: &DocumentOp) -> Result<LitePhysicalFut<'a>, LiteError> {
        self.engine.fts_state.commits.check_readable()?;

        read_operation(
            self.engine,
            matches!(
                op,
                DocumentOp::PointGet { .. }
                    | DocumentOp::Scan { .. }
                    | DocumentOp::RangeScan { .. }
                    | DocumentOp::IndexLookup { .. }
                    | DocumentOp::IndexedFetch { .. }
                    | DocumentOp::EstimateCount { .. }
                    | DocumentOp::MaterializeScan { .. }
            ),
            || document::dispatch(self.engine, self.permit, op),
        )
    }

    fn kv(&mut self, op: &KvOp) -> Result<LitePhysicalFut<'a>, LiteError> {
        kv::dispatch(self.engine, op)
    }

    fn crdt(&mut self, op: &CrdtOp) -> Result<LitePhysicalFut<'a>, LiteError> {
        self.engine.fts_state.commits.check_readable()?;

        crdt::dispatch(self.engine, self.permit, op)
    }

    fn meta(&mut self, op: &MetaOp) -> Result<LitePhysicalFut<'a>, LiteError> {
        meta::dispatch(self.engine, self.permit, op)
    }

    fn columnar(&mut self, op: &ColumnarOp) -> Result<LitePhysicalFut<'a>, LiteError> {
        #[cfg(feature = "columnar")]
        {
            read_operation(
                self.engine,
                matches!(
                    op,
                    ColumnarOp::Scan { .. } | ColumnarOp::MaterializeScan { .. }
                ),
                || columnar::dispatch(self.engine, self.permit, op),
            )
        }
        #[cfg(not(feature = "columnar"))]
        {
            let _ = op;
            Err(LiteError::EngineNotCompiled {
                engine: "columnar",
                feature: "columnar",
            })
        }
    }

    fn timeseries(&mut self, op: &TimeseriesOp) -> Result<LitePhysicalFut<'a>, LiteError> {
        timeseries::dispatch(self.engine, self.permit, op)
    }

    fn spatial(&mut self, op: &SpatialOp) -> Result<LitePhysicalFut<'a>, LiteError> {
        #[cfg(feature = "spatial")]
        {
            read_operation(self.engine, matches!(op, SpatialOp::Scan { .. }), || {
                spatial::dispatch(self.engine, self.permit, op)
            })
        }
        #[cfg(not(feature = "spatial"))]
        {
            let _ = op;
            Err(LiteError::EngineNotCompiled {
                engine: "spatial",
                feature: "spatial",
            })
        }
    }

    fn graph(&mut self, op: &GraphOp) -> Result<LitePhysicalFut<'a>, LiteError> {
        self.engine.fts_state.commits.check_readable()?;

        #[cfg(feature = "graph")]
        {
            read_operation(
                self.engine,
                matches!(
                    op,
                    GraphOp::Hop { .. }
                        | GraphOp::Neighbors { .. }
                        | GraphOp::NeighborsMulti { .. }
                        | GraphOp::Path { .. }
                        | GraphOp::Subgraph { .. }
                        | GraphOp::RagFusion { .. }
                        | GraphOp::Algo { .. }
                        | GraphOp::Match { .. }
                        | GraphOp::MatchContinuation { .. }
                        | GraphOp::MatchVarLenResume { .. }
                        | GraphOp::TemporalNeighbors { .. }
                        | GraphOp::Stats { .. }
                        | GraphOp::NodePresenceRead { .. }
                ),
                || graph::dispatch_admitted(self.engine, self.permit, op),
            )
        }
        #[cfg(not(feature = "graph"))]
        {
            let _ = op;
            Err(LiteError::EngineNotCompiled {
                engine: "graph",
                feature: "graph",
            })
        }
    }

    fn query(&mut self, op: &QueryOp) -> Result<LitePhysicalFut<'a>, LiteError> {
        self.engine.fts_state.commits.check_readable()?;

        read_operation(self.engine, true, || query::dispatch(self.engine, op))
    }

    fn cluster_array(
        &mut self,
        _op: &nodedb_physical::physical_plan::ClusterArrayOp,
    ) -> Result<LitePhysicalFut<'a>, LiteError> {
        Err(LiteError::Unsupported {
            detail: "ClusterArray requires a coordinator and cluster-enabled planner".into(),
        })
    }

    fn cluster_event(
        &mut self,
        _op: &nodedb_physical::physical_plan::ClusterEventOp,
    ) -> Result<LitePhysicalFut<'a>, LiteError> {
        // ClusterEvent (topic publish / stream consume) is a coordinator-only
        // cluster operation constructed by the event/CDC/topic subsystem — not
        // just the SQL planner — so unlike `cluster_array` it is not provably
        // unreachable here. Lite is single-node and links to Origin via Loro; it
        // never runs cluster event plans, so reject it explicitly (matching every
        // other unsupported-in-Lite op) rather than panic on a reachable path.
        Err(LiteError::Unsupported {
            detail: "ClusterEvent (topic publish / stream consume) is a \
                     coordinator-only cluster operation; unsupported on the \
                     single-node Lite engine"
                .into(),
        })
    }
}
