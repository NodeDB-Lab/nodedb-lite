// SPDX-License-Identifier: Apache-2.0
//! Correlated scalar, IN and NOT IN subqueries in WHERE, and scalar
//! subqueries in the SELECT list.
//!
//! Each correlated subquery reads the outer row through an equality in its
//! WHERE clause. Every expected row is the PostgreSQL result.
//!
//! Run with:
//!   cargo nextest run -p nodedb-lite --test sql_correlated_subquery

#[path = "sql_correlated_subquery/mod.rs"]
mod sql_correlated_subquery;
