// SPDX-License-Identifier: Apache-2.0
mod columnar;
mod derived;
mod history;
#[cfg(not(target_arch = "wasm32"))]
mod outbound;
mod outcome;
mod schemaless;
mod strict;
mod vectors;

pub(crate) use columnar::purge_columnar_derived;
pub use outcome::PurgeOutcome;
pub(crate) use schemaless::purge_schemaless;
pub(crate) use strict::purge_strict;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) use vectors::outbound_deletes;
pub(crate) use vectors::stage_vector_removal;
