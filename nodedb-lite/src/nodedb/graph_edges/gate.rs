// SPDX-License-Identifier: Apache-2.0

//! The per-collection write gate of the edge units.
//!
//! An edge unit holds its collection's gate from its first history read to
//! its commit or its revert. No other unit on the collection runs between
//! them. So a revert puts back the state before its own unit, never over a
//! concurrent unit's write, and a history read always sees the history the
//! unit's batch extends.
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
    gates: Mutex<HashMap<String, Gate>>,
}

/// A held gate. Dropping it releases the gate, and removes it from the map
/// when no other unit holds or waits for it.
pub(super) struct EdgeWriteGuard<'g> {
    gates: &'g EdgeWriteGates,
    collection: String,
    guard: Option<OwnedMutexGuard<()>>,
}

impl EdgeWriteGates {
    /// Wait for the gate of `collection` and hold it.
    pub(super) async fn lock(&self, collection: &str) -> EdgeWriteGuard<'_> {
        let gate = {
            let mut gates = self.gates.lock_or_recover();
            Arc::clone(gates.entry(collection.to_string()).or_default())
        };
        EdgeWriteGuard {
            gates: self,
            collection: collection.to_string(),
            guard: Some(gate.lock_owned().await),
        }
    }
}

impl Drop for EdgeWriteGuard<'_> {
    fn drop(&mut self) {
        let Some(guard) = self.guard.take() else {
            return;
        };
        {
            // Every unit clones the gate under this lock, so the count is
            // stable while it is held. The map and this guard make two.
            let mut gates = self.gates.gates.lock_or_recover();
            if Arc::strong_count(OwnedMutexGuard::mutex(&guard)) == 2 {
                gates.remove(&self.collection);
            }
        }
        drop(guard);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_second_unit_waits_for_the_first() {
        let gates = EdgeWriteGates::default();
        let first = gates.lock("g").await;
        let mut second = Box::pin(gates.lock("g"));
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
    async fn a_released_gate_leaves_the_map() {
        let gates = EdgeWriteGates::default();
        drop(gates.lock("g").await);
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
