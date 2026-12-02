// SPDX-License-Identifier: Apache-2.0
//! SQL transaction blocks on schemaless document, strict and columnar collections.
//!
//! Mirrors Origin's `sql_transactions*` wire cases: buffered writes, reads of
//! the block's own writes, aborted blocks, savepoints, refused statements,
//! rollback on drop, durability across reopen, and the atomic batch API.
//! It also covers one batch across engines and writes from outside a block.
//!
//! Run with:
//!   cargo nextest run -p nodedb-lite --test sql_transactions

#[path = "sql_transactions/mod.rs"]
mod sql_transactions;
