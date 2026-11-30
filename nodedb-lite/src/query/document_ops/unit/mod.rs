// SPDX-License-Identifier: Apache-2.0

mod dispatch;
mod materialize;
mod native;
mod native_identity;
mod request;
mod strict;
mod strict_block;
mod strict_commit;
mod strict_derived;

pub(crate) use dispatch::{execute_admitted, execute_coordinated};
pub(crate) use materialize::DeclaredRowMaterializer;
pub(crate) use native_identity::{
    declared_key_identity, declared_primary_key_of, resolve_document_identity,
    resolve_owned_document_identity,
};
pub(crate) use request::{DocumentMutation, DocumentTarget, DocumentWriteOptions};
pub(crate) use strict_block::{
    BlockStrict, prepare_block_strict, prepare_block_strict_with_removals, staged_row_images,
    staged_row_vectors,
};
pub(crate) use strict_commit::{
    StrictCommitLocks, StrictVectorWrites, commit_strict_unit, statement_rows,
};
pub(crate) use strict_derived::{DerivedEntries, derives, strict_derived};

#[cfg(test)]
mod tests;
