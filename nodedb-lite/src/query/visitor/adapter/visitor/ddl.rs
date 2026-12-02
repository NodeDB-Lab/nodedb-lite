// SPDX-License-Identifier: Apache-2.0

//! Array DDL family: create_array/drop_array/alter_array.

use nodedb_sql::{AlterArrayVisitArgs, CreateArrayVisitArgs};

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::visitor::array::{lower_alter_array, lower_create_array, lower_drop_array};
use crate::storage::engine::StorageEngine;

use super::LiteFut;

pub(super) fn create_array<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: CreateArrayVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    lower_create_array(engine, args)
}

pub(super) fn drop_array<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    name: &str,
    if_exists: bool,
) -> Result<LiteFut<'a>, LiteError> {
    lower_drop_array(engine, name, if_exists)
}

pub(super) fn alter_array<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: AlterArrayVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    lower_alter_array(engine, args)
}
