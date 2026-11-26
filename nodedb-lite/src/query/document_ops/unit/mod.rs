// SPDX-License-Identifier: Apache-2.0

mod dispatch;
mod materialize;
mod native;
mod request;
mod strict;
mod strict_block;
mod strict_commit;

pub(crate) use dispatch::{execute_admitted, execute_coordinated};
pub(crate) use materialize::DeclaredRowMaterializer;
pub(crate) use request::{DocumentMutation, DocumentTarget, DocumentWriteOptions};
pub(crate) use strict_block::{
    BlockStrict, prepare_block_strict, staged_row_images, staged_row_vectors,
};
pub(crate) use strict_commit::{StrictCommitLocks, StrictVectorWrites, commit_strict_unit};

#[cfg(test)]
mod tests;
