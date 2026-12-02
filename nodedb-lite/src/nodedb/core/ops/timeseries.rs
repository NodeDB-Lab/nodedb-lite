//! Checked native Timeseries source operations.

use crate::{
    engine::timeseries::{
        TimeseriesMaintenance, TimeseriesMaintenanceResult,
        engine::prepared::PreparedTimeseriesMutation,
    },
    error::LiteError,
    nodedb::{LockExt, NodeDbLite},
    storage::engine::StorageEngine,
};
use nodedb_types::{Value, result::QueryResult, timeseries::BatteryState};
use std::sync::Arc;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Commit decoded native samples and their outbound entries together.
    pub async fn timeseries_ingest(
        &self,
        collection: &str,
        payload: &[u8],
        format: &str,
        wal_lsn: Option<u64>,
    ) -> Result<QueryResult, LiteError> {
        crate::nodedb::collection::check_user_collection(collection)?;
        crate::query::timeseries_ops::writes::ingest(
            &self.query_engine,
            collection,
            payload,
            format,
            wal_lsn,
            &[],
        )
        .await
        .map(|(result, _)| result)
    }

    /// Commit native maintenance with its complete source checkpoint.
    pub async fn timeseries_maintenance(
        &self,
        command: TimeseriesMaintenance,
    ) -> Result<TimeseriesMaintenanceResult, LiteError> {
        let mut prepared = PreparedTimeseriesMutation::prepare(
            Arc::clone(&self.timeseries),
            &self.fts_state.commits,
        )
        .await?;
        let mut queues = Vec::new();
        if let TimeseriesMaintenance::ReplayWal(entries) = &command
            && let Some(outbound) = &self.timeseries_outbound
        {
            let mut collections = std::collections::BTreeMap::<String, Vec<Vec<Value>>>::new();
            for entry in entries
                .iter()
                .filter(|entry| entry.seq > prepared.candidate.wal_watermark())
            {
                let series = prepared.candidate.catalog().get(entry.series_id).ok_or_else(|| LiteError::BadRequest {
                    detail: format!("native WAL replay names unknown series {}: ingest its series before replay", entry.series_id),
                })?;
                collections
                    .entry(entry.collection.clone())
                    .or_default()
                    .push(vec![
                        Value::Integer(entry.timestamp_ms),
                        Value::Float(entry.value),
                        Value::String(series.metric.clone()),
                        Value::Object(
                            series
                                .tags
                                .iter()
                                .map(|(key, value)| (key.clone(), Value::String(value.clone())))
                                .collect(),
                        ),
                    ]);
            }
            let rows = collections
                .into_iter()
                .map(|(collection, rows)| {
                    (
                        collection,
                        vec!["ts".into(), "value".into(), "metric".into(), "tags".into()],
                        rows,
                    )
                })
                .collect();
            queues.push(outbound.prepare_collections(rows).await?);
        }
        enum MaintenanceScope {
            Single(String),
            Multi(std::collections::HashMap<String, usize>),
            None,
        }
        let scope = match &command {
            TimeseriesMaintenance::PurgeBefore { collection, .. }
            | TimeseriesMaintenance::Compact { collection }
            | TimeseriesMaintenance::RunMaintenance { collection } => {
                MaintenanceScope::Single(collection.clone())
            }
            TimeseriesMaintenance::Retention { .. }
            | TimeseriesMaintenance::RetentionWithSync { .. }
            | TimeseriesMaintenance::EnforceBudget { .. } => {
                MaintenanceScope::Multi(prepared.candidate.partition_counts())
            }
            _ => MaintenanceScope::None,
        };
        let result = command.apply(&mut prepared.candidate)?;
        match (scope, &result) {
            (
                MaintenanceScope::Single(collection),
                TimeseriesMaintenanceResult::Dropped(dropped),
            ) if !dropped.is_empty() => {
                prepared.bump_structural(&self.fts_state.commits.snapshots, collection);
            }
            (
                MaintenanceScope::Single(collection),
                TimeseriesMaintenanceResult::Compaction(Some(_)),
            ) => {
                prepared.bump_structural(&self.fts_state.commits.snapshots, collection);
            }
            (MaintenanceScope::Single(collection), TimeseriesMaintenanceResult::Maintenance(m))
                if m.compaction.is_some() =>
            {
                prepared.bump_structural(&self.fts_state.commits.snapshots, collection);
            }
            (MaintenanceScope::Multi(before), _) => {
                let after = prepared.candidate.partition_counts();
                for (collection, before_count) in before {
                    let after_count = after.get(&collection).copied().unwrap_or(0);
                    if after_count < before_count {
                        prepared.bump_structural(&self.fts_state.commits.snapshots, collection);
                    }
                }
            }
            _ => {}
        }
        prepared
            .commit(
                Arc::clone(&self.storage),
                Arc::clone(&self.fts_state.commits),
                queues,
                Arc::clone(&self.governor),
                // Native maintenance takes no text admission: its native lease serializes it.
                None,
            )
            .await?;
        Ok(result)
    }

    /// Update ephemeral battery state under native mutation admission.
    pub async fn timeseries_set_battery_state(&self, state: BatteryState) -> Result<(), LiteError> {
        self.fts_state.commits.check_available()?;
        let preparation = self.timeseries.lock_or_recover().preparation();
        let _lease = tokio::select! {
            lease = preparation.lock_owned() => lease,
            error = self.fts_state.commits.unavailable() => return Err(error),
        };
        self.fts_state.commits.check_available()?;
        self.timeseries.lock_or_recover().set_battery_state(state);
        Ok(())
    }
}
