// SPDX-License-Identifier: Apache-2.0

//! Freeze graph source candidates and history into one owned durable commit.

use crate::engine::crdt::engine::PreparedCrdtUnit;
#[cfg(feature = "fts")]
use crate::engine::fts::manager::TextStamp;
use crate::error::LiteError;
use crate::index::document::row_value;
use crate::nodedb::LockExt;
use crate::query::document_ops::source_commit::OwnedSourceCommit;
use crate::storage::engine::{StorageEngine, WriteOp};

use super::handles::EdgeUnitHandles;
use super::pending::PendingPasses;

pub(super) async fn publish<S: StorageEngine>(
    handles: EdgeUnitHandles<'_, S>,
    units: Vec<PreparedCrdtUnit>,
    writes: Vec<WriteOp>,
    steps: PendingPasses,
    ordinal: i64,
) -> Result<(), LiteError> {
    let permit = handles.permit.ok_or_else(|| LiteError::BadRequest {
        detail: "graph source publication requires mutation admission. Acquire source admission before graph gates".into(),
    })?;
    let ddl = handles
        .engine
        .indexes
        .durable_ddl
        .clone()
        .read_owned()
        .await;
    let mut commits = Vec::with_capacity(units.len());
    let mut derived = Vec::with_capacity(units.len());
    for unit in units {
        let collection = unit.collection().to_owned();
        let sync_enabled = unit.sync_enabled();
        let ids: Vec<String> = unit.changed_ids().map(str::to_owned).collect();
        let rows = ids
            .iter()
            .map(|id| Ok((id.as_str(), unit.read_deep(id).map(row_value).transpose()?)))
            .collect::<Result<Vec<_>, LiteError>>()?;
        #[cfg(feature = "fts")]
        derived.push(
            crate::query::text_index::prepare_derived_publication(
                handles.engine,
                &collection,
                &rows,
                // Edge writes store their history versions at `ordinal`.
                TextStamp::kept(ordinal),
                sync_enabled,
                |id| {
                    handles
                        .crdt
                        .lock_or_recover()
                        .read_document(&collection, id)
                        .map(|row| row_value(&row))
                        .transpose()
                },
            )
            .await?,
        );
        #[cfg(not(feature = "fts"))]
        derived.push(
            crate::query::text_index::prepare_derived_no_fts(
                handles.engine,
                &collection,
                &rows,
                true,
                ordinal,
                false,
                |id| {
                    handles
                        .crdt
                        .lock_or_recover()
                        .read_document(&collection, id)
                        .map(|row| row_value(&row))
                        .transpose()
                },
            )
            .await?,
        );
        commits.push(
            handles
                .crdt
                .lock_or_recover()
                .plan_prepared_persistence(unit)?,
        );
    }
    OwnedSourceCommit {
        publication: Some(()),
        retained_guards: Vec::new(),
        #[cfg(not(target_arch = "wasm32"))]
        native_queues: Vec::new(),
        storage: handles.storage.clone(),
        crdt: handles.crdt.clone(),
        fts: handles.admission.clone(),
        indexes: handles.engine.indexes.clone(),
        sparse: handles.engine.sparse_state.clone(),
        units: commits,
        prerequisite_memory: None,
        derived,
        writes,
        permit: permit.clone(),
        guards: vec![ddl],
        finalizer: Some(Box::new(steps)),
    }
    .execute()
    .await
}
