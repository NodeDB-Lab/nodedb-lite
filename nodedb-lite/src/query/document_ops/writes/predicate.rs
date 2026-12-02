// SPDX-License-Identifier: Apache-2.0

//! Predicate selection and one atomic document mutation list.

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::document_ops::sets::read_documents;
use crate::query::document_ops::unit::{self, DocumentMutation, DocumentWriteOptions};
use crate::query::engine::LiteQueryEngine;
use crate::query::scan_filter_convert::decode_scan_filters;
use crate::storage::engine::StorageEngine;
use nodedb_physical::physical_plan::{UpdateValue, ValidTimeChange};
use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::{SystemTimeScope, Value, result::QueryResult};

pub(crate) enum PredicateMutation<'a> {
    /// Assign the updates to each matched row. The valid-time change applies
    /// to each row's own interval.
    Update(&'a [(String, UpdateValue)], ValidTimeChange),
    Delete,
}

pub(crate) struct PredicateWrite<'a> {
    pub collection: &'a str,
    pub filters: &'a [u8],
    pub scope: SystemTimeScope,
    pub mutation: PredicateMutation<'a>,
    pub options: DocumentWriteOptions<'a>,
}

pub(crate) async fn execute_predicate_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    request: PredicateWrite<'_>,
) -> Result<QueryResult, LiteError> {
    if let Some(permit) = permit {
        return execute_predicate_admitted(engine, permit, request).await;
    }
    let guard = engine.fts_state.admit_mutation().await?;
    let result = execute_predicate_admitted(engine, guard.permit(), request).await;
    guard.finish(result)
}

async fn execute_predicate_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    request: PredicateWrite<'_>,
) -> Result<QueryResult, LiteError> {
    // An assignment to a generated column refuses the statement, whether or
    // not a row matches it.
    if let PredicateMutation::Update(updates, _) = &request.mutation {
        engine
            .refuse_assigned_generated(
                request.collection,
                updates.iter().map(|(name, _)| name.as_str()),
            )
            .await?;
    }
    let rows = read_documents(engine, request.collection, request.scope).await?;
    let filters = decode_scan_filters(request.filters)?;
    let mutations = {
        let crs = engine.crs_context();
        let mut mutations = Vec::with_capacity(rows.len());
        for (id, fields) in rows {
            if !ScanFilter::all_match_value(&filters, &Value::Object(fields), &crs)? {
                continue;
            }
            mutations.push(match &request.mutation {
                PredicateMutation::Update(updates, valid_time) => DocumentMutation::Update {
                    id,
                    updates: updates.to_vec(),
                    valid_time: *valid_time,
                },
                PredicateMutation::Delete => DocumentMutation::Delete { id },
            });
        }
        mutations
    };
    unit::execute_admitted(
        engine,
        permit,
        request.collection,
        mutations,
        request.options,
    )
    .await
}
