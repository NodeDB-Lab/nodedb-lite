// SPDX-License-Identifier: Apache-2.0

//! Typeguard DDL parsing, validation, and execution handlers.

mod handlers;
mod parse;
mod validate;

pub(in crate::query) use parse::{claims_typeguard_ddl, parse_typeguard_ddl};
