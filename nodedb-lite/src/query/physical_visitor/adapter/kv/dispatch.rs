// SPDX-License-Identifier: Apache-2.0
//! `KvOp` dispatch entry point for the Lite physical visitor.

use nodedb_physical::physical_plan::KvOp;
use nodedb_types::RlsWriteCheck;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
#[cfg(feature = "columnar")]
use crate::query::system_cut::kv_read_cut;
use crate::storage::engine::StorageEngine;

#[cfg(not(feature = "columnar"))]
fn kv_read_cut(
    _collection: &str,
    _system_time: nodedb_types::SystemTimeScope,
) -> Result<(), LiteError> {
    Ok(())
}

use super::super::LitePhysicalFut;
use super::super::policy::deny_policy;
use super::{indexes, reads, unsupported, writes};

pub(crate) fn dispatch<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    op: &KvOp,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    match op {
        KvOp::Get {
            collection,
            key,
            rls_filters,
            surrogate_ceiling,
            system_time,
        } => {
            kv_read_cut(collection.as_str(), *system_time)?;
            reads::get(engine, collection, key, rls_filters, *surrogate_ceiling)
        }

        KvOp::Scan {
            collection,
            cursor,
            count,
            filters,
            rls_filters,
            projection,
            computed_columns,
            match_pattern,
            sort_keys,
            surrogate_ceiling,
            system_time,
            sync_envelopes,
        } => {
            kv_read_cut(collection.as_str(), *system_time)?;
            // Scan carries no write-check slot: it never writes.
            deny_policy(
                "KvOp::Scan",
                None,
                &[rls_filters.as_slice()],
                &RlsWriteCheck::NoPolicyApplies,
            )?;
            // Lite's KV scan pages by cursor and key pattern only. Every other
            // stage changes the result, so a plan that carries one is refused.
            let unsupported = [
                (!filters.is_empty(), "filters"),
                (!projection.is_empty(), "a projection"),
                (!computed_columns.is_empty(), "computed columns"),
                (!sort_keys.is_empty(), "sort keys"),
                (*sync_envelopes, "sync envelopes"),
            ];
            if let Some((_, what)) = unsupported.iter().find(|(present, _)| *present) {
                return Err(LiteError::Unsupported {
                    detail: format!(
                        "KvOp::Scan of '{}' with {what} is not supported in Lite",
                        collection.as_str()
                    ),
                });
            }
            reads::scan(
                engine,
                collection,
                cursor,
                *count,
                match_pattern.as_deref(),
                *surrogate_ceiling,
            )
        }

        KvOp::GetTtl { collection, key } => reads::get_ttl(engine, collection, key),

        KvOp::BatchGet {
            collection,
            keys,
            rls_filters,
            system_time,
        } => {
            kv_read_cut(collection.as_str(), *system_time)?;
            reads::batch_get(engine, collection, keys, rls_filters)
        }

        KvOp::FieldGet {
            collection,
            key,
            fields,
            rls_filters,
            system_time,
        } => {
            kv_read_cut(collection.as_str(), *system_time)?;
            reads::field_get(engine, collection, key, fields, rls_filters)
        }

        KvOp::MaterializeScan {
            collection,
            cursor,
            count,
            system_time,
            only_key,
        } => {
            kv_read_cut(collection.as_str(), *system_time)?;
            reads::materialize_scan(engine, collection, cursor, *count, only_key.as_deref())
        }

        KvOp::Put {
            collection,
            // The Origin declared-column rule. Lite reads none of it.
            declared_columns: _,
            key,
            value,
            ttl_ms,
            surrogate: _,
            rls_write_check,
            returning,
            rls_filters,
            // Provenance marks a write pushed by a sync producer. Lite is
            // the producer and never receives one.
            provenance: _,
        } => writes::put(
            engine,
            collection,
            writes::SingleWriteArgs {
                key,
                value,
                ttl_ms: *ttl_ms,
                rls_write_check,
                returning,
                rls_filters,
            },
        ),

        KvOp::Insert {
            collection,
            declared_columns: _,
            key,
            value,
            ttl_ms,
            surrogate: _,
            rls_write_check,
            returning,
            rls_filters,
        } => writes::insert(
            engine,
            collection,
            writes::SingleWriteArgs {
                key,
                value,
                ttl_ms: *ttl_ms,
                rls_write_check,
                returning,
                rls_filters,
            },
        ),

        KvOp::InsertIfAbsent {
            collection,
            declared_columns: _,
            key,
            value,
            ttl_ms,
            surrogate: _,
            returning,
            rls_filters,
        } => writes::insert_if_absent(
            engine,
            collection,
            key,
            value,
            *ttl_ms,
            returning,
            rls_filters,
        ),

        KvOp::InsertOnConflictUpdate {
            collection,
            declared_columns: _,
            key,
            value,
            ttl_ms,
            zero_ttl,
            updates,
            surrogate: _,
            rls_write_check,
            returning,
            rls_filters,
        } => writes::insert_on_conflict_update(
            engine,
            collection,
            key,
            writes::ConflictUpdateArgs {
                value,
                ttl_ms: *ttl_ms,
                zero_ttl: *zero_ttl,
                updates,
                rls_write_check,
                returning,
                rls_filters,
            },
        ),

        KvOp::Delete {
            collection,
            keys,
            rls_write_check,
            returning,
            rls_filters,
            provenance: _,
        } => writes::delete(
            engine,
            collection,
            keys,
            rls_write_check,
            returning,
            rls_filters,
        ),

        KvOp::BatchPut {
            collection,
            declared_columns: _,
            entries,
            entry_ttls_ms,
            intent,
            surrogates: _,
            rls_write_check,
            returning,
            rls_filters,
        } => writes::batch_put(
            engine,
            collection,
            writes::BatchWriteArgs {
                entries,
                entry_ttls_ms,
                intent,
                rls_write_check,
                returning,
                rls_filters,
            },
        ),

        KvOp::Expire {
            collection,
            key,
            ttl_ms,
            rls_write_check,
        } => writes::expire(engine, collection, key, *ttl_ms, rls_write_check),

        KvOp::Persist {
            collection,
            key,
            rls_write_check,
        } => writes::persist(engine, collection, key, rls_write_check),

        KvOp::Truncate {
            collection,
            restart_identity,
        } => writes::truncate(engine, collection, *restart_identity),

        KvOp::Incr {
            collection,
            declared_columns: _,
            key,
            delta,
            ttl_ms,
            ttl_mode: _,
            surrogate: _,
            rls_write_check,
            shape,
        } => writes::incr(
            engine,
            collection,
            key,
            *delta,
            *ttl_ms,
            shape,
            rls_write_check,
        ),

        KvOp::IncrFloat {
            collection,
            declared_columns: _,
            key,
            delta,
            surrogate: _,
            rls_write_check,
            shape,
        } => writes::incr_float(engine, collection, key, delta, shape, rls_write_check),

        KvOp::Cas {
            collection,
            declared_columns: _,
            key,
            expected,
            new_value,
            surrogate: _,
            rls_write_check,
        } => writes::cas(
            engine,
            collection,
            key,
            expected,
            new_value,
            rls_write_check,
        ),

        KvOp::GetSet {
            collection,
            declared_columns: _,
            key,
            new_value,
            surrogate: _,
            rls_filters,
            rls_write_check,
        } => writes::get_set(
            engine,
            collection,
            key,
            new_value,
            rls_filters,
            rls_write_check,
        ),

        KvOp::FieldSet {
            collection,
            declared_columns: _,
            key,
            updates,
            surrogate: _,
            if_present,
            rls_write_check,
            returning,
            rls_filters,
        } => writes::field_set(
            engine,
            writes::FieldSetArgs {
                collection,
                key,
                updates,
                if_present: *if_present,
                rls_write_check,
                returning,
                rls_filters,
            },
        ),

        KvOp::Transfer {
            collection,
            declared_columns: _,
            source_key,
            dest_key,
            field,
            amount,
            debit_surrogate: _,
            credit_surrogate: _,
            rls_write_check,
        } => writes::transfer(
            engine,
            collection,
            source_key,
            dest_key,
            field,
            *amount,
            rls_write_check,
        ),

        KvOp::TransferItem {
            source_collection,
            dest_collection,
            declared_columns: _,
            item_key,
            dest_key,
            surrogate: _,
            source_rls_write_check,
            dest_rls_write_check,
        } => writes::transfer_item(
            engine,
            source_collection,
            dest_collection,
            item_key,
            dest_key,
            source_rls_write_check,
            dest_rls_write_check,
        ),

        KvOp::RegisterIndex {
            collection,
            field,
            backfill,
            ..
        } => indexes::register_index(engine, collection, field, *backfill),

        KvOp::DropIndex { collection, field } => indexes::drop_index(engine, collection, field),

        KvOp::RegisterSortedIndex {
            collection,
            index_name,
            sort_columns,
            key_column,
            window_type,
            window_timestamp_column,
            window_start_ms,
            window_end_ms,
        } => indexes::register_sorted_index(
            engine,
            indexes::RegisterSortedIndexArgs {
                collection,
                index_name,
                sort_columns,
                key_column,
                window_type,
                window_timestamp_column,
                window_start_ms: *window_start_ms,
                window_end_ms: *window_end_ms,
            },
        ),

        KvOp::DropSortedIndex { index_name } => indexes::drop_sorted_index(engine, index_name),

        KvOp::SortedIndexRank {
            index_name,
            primary_key,
            system_time,
        } => {
            kv_read_cut(index_name, *system_time)?;
            indexes::sorted_index_rank(engine, index_name, primary_key)
        }

        KvOp::SortedIndexTopK {
            index_name,
            k,
            system_time,
        } => {
            kv_read_cut(index_name, *system_time)?;
            indexes::sorted_index_top_k(engine, index_name, *k)
        }

        KvOp::SortedIndexRange {
            index_name,
            score_min,
            score_max,
            system_time,
        } => {
            kv_read_cut(index_name, *system_time)?;
            indexes::sorted_index_range(
                engine,
                index_name,
                score_min.as_deref(),
                score_max.as_deref(),
            )
        }

        KvOp::SortedIndexCount {
            index_name,
            system_time,
        } => {
            kv_read_cut(index_name, *system_time)?;
            indexes::sorted_index_count(engine, index_name)
        }

        KvOp::SortedIndexScore {
            index_name,
            primary_key,
            system_time,
        } => {
            kv_read_cut(index_name, *system_time)?;
            indexes::sorted_index_score(engine, index_name, primary_key)
        }

        KvOp::SortedIndexTxnRead { collection, .. } => {
            Err(unsupported::sorted_index_txn_read(collection.as_str()))
        }

        // ResolveWrite/ResolvedWrite are the resolve-before-propose wire
        // shape Origin's cross-vshard write path uses to decide a policy
        // once and replay it identically on every replica. Lite is
        // single-node with no Raft replay, so its SQL visitor and CRDT sync
        // resolve every write directly and never emit these variants.
        KvOp::ResolveWrite(_) => Err(unsupported::resolve_write()),

        KvOp::ResolvedWrite { .. } => Err(unsupported::resolved_write()),

        // PredicateUpdate/PredicateDelete carry a WHERE predicate for the Data
        // Plane to resolve against current state. Lite's SQL visitor always
        // resolves WHERE to an explicit key list before building a KvOp, so it
        // never constructs these variants.
        KvOp::PredicateUpdate { collection, .. } => {
            Err(unsupported::predicate_update(collection.as_str()))
        }

        KvOp::PredicateDelete { collection, .. } => {
            Err(unsupported::predicate_delete(collection.as_str()))
        }
    }
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::KvOp;
    use nodedb_types::{DatabaseId, QualifiedCollection, SystemTimeScope};

    use super::dispatch;
    use crate::error::LiteError;
    use crate::query::engine::test_engine;

    fn get_at(system_time: SystemTimeScope) -> KvOp {
        KvOp::Get {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "kv"),
            key: b"k".to_vec(),
            rls_filters: Vec::new(),
            surrogate_ceiling: None,
            system_time,
        }
    }

    #[tokio::test]
    async fn kv_refuses_as_of_and_reads_current() {
        let engine = test_engine().await;
        for scope in [SystemTimeScope::AsOf(1_000), SystemTimeScope::AllVersions] {
            let err = dispatch(&engine, &get_at(scope)).err().expect("refused");
            assert!(
                matches!(&err, LiteError::Unsupported { detail } if detail.contains("'kv'")),
                "{err}"
            );
        }
        let current = dispatch(&engine, &get_at(SystemTimeScope::Current))
            .expect("current dispatches")
            .await
            .expect("current read");
        assert!(current.rows.is_empty());
    }

    #[tokio::test]
    async fn kv_materialize_scan_with_only_key_answers_one_payload() {
        let engine = test_engine().await;
        let op = KvOp::MaterializeScan {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "kv"),
            cursor: Vec::new(),
            count: 10,
            system_time: SystemTimeScope::Current,
            only_key: Some(b"absent".to_vec()),
        };
        let result = dispatch(&engine, &op)
            .expect("dispatches")
            .await
            .expect("reads");
        assert_eq!(result.rows.len(), 1, "one payload row");
    }
}
