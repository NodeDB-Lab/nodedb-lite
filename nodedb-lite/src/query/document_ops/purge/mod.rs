// SPDX-License-Identifier: Apache-2.0
#[cfg(all(feature = "sql", feature = "columnar"))]
mod columnar;
#[cfg(feature = "sql")]
mod derived;
#[cfg(feature = "sql")]
mod history;
#[cfg(all(feature = "sql", not(target_arch = "wasm32")))]
mod outbound;
mod outcome;
#[cfg(feature = "sql")]
mod schemaless;
#[cfg(feature = "sql")]
mod strict;
#[cfg(all(feature = "sql", feature = "vector"))]
mod vectors;

#[cfg(all(feature = "sql", feature = "columnar"))]
pub(crate) use columnar::purge_columnar_derived;
pub use outcome::PurgeOutcome;
#[cfg(feature = "sql")]
pub(crate) use schemaless::purge_schemaless;
#[cfg(feature = "sql")]
pub(crate) use strict::purge_strict;
#[cfg(all(feature = "sql", feature = "vector", not(target_arch = "wasm32")))]
pub(crate) use vectors::outbound_deletes;
#[cfg(all(feature = "sql", feature = "vector"))]
pub(crate) use vectors::stage_vector_removal;
