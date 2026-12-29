// SPDX-License-Identifier: Apache-2.0

//! Persistence phases for `NodeDbLite::flush`.

pub(crate) mod execute;
#[cfg(feature = "vector")]
mod indexes;
mod phase1;
mod phase2;
mod phase3;
#[cfg(any(feature = "vector", feature = "graph"))]
mod segments;
mod versions;
