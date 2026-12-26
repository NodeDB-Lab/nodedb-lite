// SPDX-License-Identifier: Apache-2.0

//! The per-collection write gate of the edge units.
//!
//! An edge unit holds the gate of each collection it writes, from its first
//! history read until its commit resolves. No other unit on the collection
//! runs between them. So the CSR check a unit makes before its commit still
//! holds when the live CSR takes its passes, and a history read always sees
//! the history the unit's batch extends.
//!
//! The graph API and the SQL edge handlers share one set of gates.
//!
//! The gate is a `tokio` mutex, so a unit holds it across its awaits. No
//! `std` guard is held across an await.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::OwnedMutexGuard;

use crate::nodedb::LockExt;

type Gate = Arc<tokio::sync::Mutex<()>>;

/// One write gate per graph collection that has an edge unit in flight.
#[derive(Default)]
pub(crate) struct EdgeWriteGates {
    gates: Arc<Mutex<HashMap<String, Gate>>>,
}

/// A held gate. Dropping it releases the gate, and removes it from the map
/// when no other unit holds or waits for it.
pub(crate) struct EdgeWriteGuard {
    guard: Option<OwnedMutexGuard<()>>,
    _lease: EdgeGateLease,
}

/// Every holder and waiter owns a lease before it starts acquiring the mutex.
struct EdgeGateLease {
    gates: Arc<Mutex<HashMap<String, Gate>>>,
    collection: String,
    gate: Gate,
}

impl EdgeWriteGates {
    fn lease(&self, collection: &str) -> EdgeGateLease {
        let gate = {
            let mut gates = self.gates.lock_or_recover();
            Arc::clone(gates.entry(collection.to_string()).or_default())
        };
        EdgeGateLease {
            gates: Arc::clone(&self.gates),
            collection: collection.to_string(),
            gate,
        }
    }

    /// Wait for the gate of `collection` and hold it.
    pub(crate) async fn lock(&self, collection: &str) -> EdgeWriteGuard {
        let lease = self.lease(collection);
        let guard = Arc::clone(&lease.gate).lock_owned().await;
        EdgeWriteGuard {
            guard: Some(guard),
            _lease: lease,
        }
    }

    /// Take the gate without waiting. Contention leaves the collection unchanged.
    #[cfg(test)]
    pub(crate) fn try_lock(
        &self,
        collection: &str,
    ) -> Result<EdgeWriteGuard, crate::error::LiteError> {
        let lease = self.lease(collection);
        let guard = Arc::clone(&lease.gate).try_lock_owned().map_err(|_| crate::error::LiteError::Backpressure {
            detail: format!("edge mutation admission busy for '{collection}': retry after the current mutation"),
        })?;
        Ok(EdgeWriteGuard {
            guard: Some(guard),
            _lease: lease,
        })
    }

    /// Check collection availability without exporting guards to ordering tests.
    #[cfg(test)]
    pub(crate) async fn check_available(&self, collections: &[&str]) {
        drop(self.lock_all(collections).await);
    }

    /// Wait for the gate of every collection in `collections` and hold them
    /// all. A name given twice takes its gate once.
    ///
    /// Every unit takes its gates in name order, so two units never wait on
    /// each other.
    pub(super) async fn lock_all(&self, collections: &[&str]) -> Vec<EdgeWriteGuard> {
        let mut names: Vec<&str> = collections.to_vec();
        names.sort_unstable();
        names.dedup();
        let mut guards = Vec::with_capacity(names.len());
        for name in names {
            guards.push(self.lock(name).await);
        }
        guards
    }
}

impl Drop for EdgeWriteGuard {
    fn drop(&mut self) {
        // Release ownership before the lease checks whether another holder or waiter remains.
        drop(self.guard.take());
    }
}

impl Drop for EdgeGateLease {
    fn drop(&mut self) {
        let mut gates = self.gates.lock_or_recover();
        // Acquisition and removal share this lock. Only the map and this lease remain at two references.
        if Arc::strong_count(&self.gate) == 2 {
            gates.remove(&self.collection);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_second_unit_waits_for_the_first() {
        let gates = EdgeWriteGates::default();
        let first = gates.lock("g").await;
        let mut second = std::pin::pin!(gates.lock("g"));
        assert!(
            futures_poll_once(second.as_mut()).is_none(),
            "the gate is held"
        );
        let other = gates.lock("h").await;
        drop(other);
        drop(first);
        assert!(
            futures_poll_once(second.as_mut()).is_some(),
            "the gate is free"
        );
    }

    #[tokio::test]
    async fn lock_all_takes_each_named_gate_once() {
        let gates = EdgeWriteGates::default();
        let held = gates.lock_all(&["h", "g", "h"]).await;
        assert_eq!(held.len(), 2);
        let mut waiting = std::pin::pin!(gates.lock("h"));
        assert!(futures_poll_once(waiting.as_mut()).is_none());
        drop(held);
        assert!(futures_poll_once(waiting.as_mut()).is_some());
    }

    #[tokio::test]
    async fn a_released_gate_leaves_the_map() {
        let gates = EdgeWriteGates::default();
        drop(gates.lock("g").await);
        assert!(gates.gates.lock_or_recover().is_empty());
    }

    #[tokio::test]
    async fn a_cancelled_waiter_releases_the_last_gate_lease() {
        let gates = EdgeWriteGates::default();
        let first = gates.lock("g").await;
        let mut waiting = Box::pin(gates.lock("g"));
        assert!(futures_poll_once(waiting.as_mut()).is_none());
        drop(first);
        assert_eq!(gates.gates.lock_or_recover().len(), 1);
        drop(waiting);
        assert!(gates.gates.lock_or_recover().is_empty());
        let next = gates.try_lock("g").expect("the gate is free");
        assert!(gates.try_lock("g").is_err());
        drop(next);
        assert!(gates.gates.lock_or_recover().is_empty());
    }

    /// Poll `future` once with a no-op waker.
    fn futures_poll_once<F: std::future::Future + Unpin>(future: F) -> Option<F::Output> {
        let mut future = future;
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        match std::pin::Pin::new(&mut future).poll(&mut cx) {
            std::task::Poll::Ready(out) => Some(out),
            std::task::Poll::Pending => None,
        }
    }
}
