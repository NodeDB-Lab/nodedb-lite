// SPDX-License-Identifier: Apache-2.0
//! Secondary-index reads inside a transaction block.
//!
//! The index holds published entries only. A read inside a block that wrote
//! the collection takes the index's candidates for the rows the block left
//! alone, and judges each row the block wrote from its staged image.

use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::index::document::row_value;
use crate::index::key::doc_id_of_key;
use crate::index::{IndexDef, IndexEngine};
use crate::query::document_rows;
use crate::query::engine::LiteQueryEngine;
use crate::query::kv_ops::reads::split_kv_key;
use crate::query::txn::block::TxnBlock;
use crate::storage::engine::StorageEngine;

use super::index_reads::published_candidate_rows;

/// Columns and `(id, row)` pairs of a candidate read.
type CandidateRows = (Vec<String>, Vec<(String, Vec<Value>)>);

/// The candidate rows of `ids` for `def` in `block`'s view. `None` when the
/// block never wrote `def`'s collection, so the published rows answer.
pub(super) async fn staged_candidate_rows<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    block: &TxnBlock,
    def: &IndexDef,
    ids: &[String],
    keep: &impl Fn(&Value) -> bool,
) -> Result<Option<CandidateRows>, LiteError> {
    let collection = def.collection.as_str();
    match def.engine {
        IndexEngine::Document => {
            let own = block
                .state()?
                .history
                .as_ref()
                .and_then(|history| history.candidate_rows(collection));
            let Some(own) = own else {
                return Ok(None);
            };
            let published: Vec<String> = ids
                .iter()
                .filter(|id| !own.contains_key(*id))
                .cloned()
                .collect();
            let (columns, mut rows) =
                published_candidate_rows(engine, def, published, keep).await?;
            for (id, row) in own {
                let Some(row) = row else {
                    continue;
                };
                if keep(&row_value(&row)?) {
                    let shaped = document_rows::crdt_row(&id, &row)?;
                    rows.push((id, shaped));
                }
            }
            Ok(Some((columns, rows)))
        }
        IndexEngine::Strict => {
            let candidate = block.state()?.strict.get(collection).cloned();
            let Some(candidate) = candidate else {
                return Ok(None);
            };
            let changed = crate::query::document_ops::unit::staged_row_images(engine, &candidate);
            let published: Vec<String> = ids
                .iter()
                .filter(|id| !changed.contains_key(*id))
                .cloned()
                .collect();
            let (columns, mut rows) =
                published_candidate_rows(engine, def, published, keep).await?;
            let current = block
                .strict_rows(engine.storage.as_ref(), collection)
                .await?
                .unwrap_or_default();
            for values in current {
                let id = engine
                    .strict
                    .key_from_row(collection, &values)?
                    .storage_id()?;
                if !changed.contains_key(&id) {
                    continue;
                }
                let doc = Value::Object(
                    columns
                        .iter()
                        .cloned()
                        .zip(values.iter().cloned())
                        .collect(),
                );
                if keep(&doc) {
                    rows.push((id, values));
                }
            }
            Ok(Some((columns, rows)))
        }
        // A KV read merges the block's entries itself. Each live staged key
        // joins the candidates.
        IndexEngine::KeyValue => {
            let Some(staged) = block.kv_staged(collection)? else {
                return Ok(None);
            };
            let mut all: Vec<String> = ids.to_vec();
            for (key, _) in staged.live_entries()? {
                if let Some((_, user)) = split_kv_key(&key) {
                    let id = doc_id_of_key(user);
                    if !all.contains(&id) {
                        all.push(id);
                    }
                }
            }
            published_candidate_rows(engine, def, all, keep)
                .await
                .map(Some)
        }
    }
}
