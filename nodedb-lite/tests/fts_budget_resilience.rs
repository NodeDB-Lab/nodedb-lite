// SPDX-License-Identifier: Apache-2.0

//! End-to-end integration tests for NodeDB-Lite FTS budget resilience,
//! per-engine isolation, lease reclamation, graceful suspension, recovery, and health reporting.
//!
//! Run with:
//!   cargo nextest run -p nodedb-lite --test fts_budget_resilience

#[path = "fts_budget_resilience/mod.rs"]
mod fts_budget_resilience;
