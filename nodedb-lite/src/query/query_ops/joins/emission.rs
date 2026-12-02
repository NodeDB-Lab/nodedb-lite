// SPDX-License-Identifier: Apache-2.0
//! Predicate acceptance and bounded JOIN output.

use super::{common, spec::JoinSpec};
use crate::error::LiteError;
use nodedb_crs::CrsContext;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::{Value, result::QueryResult};
use std::collections::HashMap;

pub(super) struct JoinEmission<'a, 'b> {
    spec: &'a JoinSpec<'a>,
    crs: &'a CrsContext<'b>,
    filters: &'a [ScanFilter],
    left_alias: Option<&'a str>,
}

impl<'a, 'b> JoinEmission<'a, 'b> {
    pub(super) fn new(
        spec: &'a JoinSpec<'a>,
        crs: &'a CrsContext<'b>,
        filters: &'a [ScanFilter],
        left_alias: Option<&'a str>,
    ) -> Self {
        Self {
            spec,
            crs,
            filters,
            left_alias,
        }
    }
    pub(super) fn join_type(&self) -> &str {
        self.spec.join_type
    }
    pub(super) fn has_residual(&self) -> bool {
        self.spec.residual.is_some()
    }
    pub(super) fn accept(
        &self,
        row: HashMap<String, Value>,
    ) -> Result<Option<HashMap<String, Value>>, LiteError> {
        let Some(predicate) = self.spec.residual else {
            return Ok(Some(row));
        };
        let row = Value::Object(row);
        if predicate.matches_value(&row, self.crs)?
            && let Value::Object(row) = row
        {
            return Ok(Some(row));
        }
        Ok(None)
    }
    pub(super) fn emit(
        &self,
        mut row: HashMap<String, Value>,
        emit: &mut impl FnMut(HashMap<String, Value>) -> bool,
    ) -> Result<bool, LiteError> {
        if let Some(alias) = self.left_alias {
            row = row
                .into_iter()
                .map(|(key, value)| {
                    let key = if key.contains('.') {
                        key
                    } else {
                        format!("{alias}.{key}")
                    };
                    (key, value)
                })
                .collect();
        }
        if self.filters.is_empty() {
            return Ok(emit(row));
        }
        let row = Value::Object(row);
        if ScanFilter::all_match_value(self.filters, &row, self.crs)?
            && let Value::Object(row) = row
        {
            return Ok(emit(row));
        }
        Ok(false)
    }
}

pub(super) fn execute(
    left: Vec<HashMap<String, Value>>,
    right: Vec<HashMap<String, Value>>,
    right_alias: Option<&str>,
    left_alias: Option<&str>,
    spec: &JoinSpec<'_>,
    crs: &CrsContext<'_>,
) -> Result<QueryResult, LiteError> {
    super::scalar_cross::check_scalar_side(spec.join_type, &right)?;
    let mut columns = common::columns_with_rows(spec.left_columns, &left);
    let right_columns = common::columns_with_rows(spec.right_columns, &right);
    if !super::null_aware::emits_left_only(spec.join_type) {
        columns.extend(right_columns.into_iter().map(|key| match right_alias {
            Some(alias) if !alias.is_empty() => format!("{alias}.{key}"),
            _ => key,
        }));
    }
    if let Some(alias) = left_alias {
        columns = columns
            .into_iter()
            .map(|key| {
                if key.contains('.') {
                    key
                } else {
                    format!("{alias}.{key}")
                }
            })
            .collect();
    }
    let filters = common::decode_filters(spec.post_filters)?;
    let mut rows = Vec::new();
    let limit = spec.effective_limit();
    if limit > 0 {
        let (left_keys, right_keys) = spec.split_keys();
        let mut stage = JoinEmission::new(spec, crs, &filters, left_alias);
        common::hash_join_into(
            &right,
            &left,
            &right_keys,
            &left_keys,
            right_alias,
            &mut stage,
            &mut |row| {
                rows.push(row);
                rows.len() >= limit
            },
        )?;
    }
    Ok(common::maps_to_result_with_projection(
        rows,
        columns,
        spec.projection,
    ))
}

#[cfg(test)]
#[path = "emission_tests.rs"]
mod tests;
