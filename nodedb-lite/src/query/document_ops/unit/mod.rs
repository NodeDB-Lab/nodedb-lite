// SPDX-License-Identifier: Apache-2.0

#[cfg(feature = "sql")]
mod dispatch;
#[cfg(feature = "sql")]
mod materialize;
#[cfg(feature = "sql")]
mod native;
#[cfg(feature = "sql")]
mod native_helpers;
mod native_identity;
#[cfg(feature = "sql")]
mod request;
#[cfg(feature = "sql")]
mod strict;
#[cfg(feature = "sql")]
mod strict_block;
#[cfg(feature = "sql")]
mod strict_commit;
#[cfg(feature = "sql")]
mod strict_derived;

#[cfg(feature = "sql")]
pub(crate) use dispatch::{execute_admitted, execute_coordinated};
#[cfg(feature = "sql")]
pub(crate) use materialize::DeclaredRowMaterializer;
pub(crate) use native_identity::{
    declared_key_identity, declared_primary_key_of, resolve_document_identity,
    resolve_owned_document_identity,
};
#[cfg(feature = "sql")]
pub(crate) use request::{DocumentMutation, DocumentTarget, DocumentWriteOptions};
#[cfg(all(feature = "sql", feature = "vector"))]
pub(crate) use strict_block::staged_row_vectors;
#[cfg(feature = "sql")]
pub(crate) use strict_block::{
    BlockStrict, prepare_block_strict, prepare_block_strict_with_removals, staged_row_images,
};
#[cfg(feature = "sql")]
pub(crate) use strict_commit::{
    StrictCommitLocks, StrictVectorWrites, commit_strict_unit, statement_rows,
};
#[cfg(all(feature = "sql", feature = "columnar"))]
pub(crate) use strict_derived::strict_derived;
#[cfg(feature = "sql")]
pub(crate) use strict_derived::{DerivedEntries, derives};

#[cfg(all(test, feature = "sql"))]
mod tests;
