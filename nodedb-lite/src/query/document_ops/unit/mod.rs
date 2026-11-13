// SPDX-License-Identifier: Apache-2.0

mod dispatch;
mod materialize;
mod native;
mod request;
mod strict;

pub(crate) use dispatch::{execute_admitted, execute_coordinated};
pub(crate) use materialize::DeclaredRowMaterializer;
pub(crate) use request::{DocumentMutation, DocumentTarget, DocumentWriteOptions};

#[cfg(test)]
mod tests;
