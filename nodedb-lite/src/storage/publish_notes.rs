// SPDX-License-Identifier: Apache-2.0

//! Work an in-memory publication defers until the storage reader gate is free.

/// Work an `expose` body returns for its executor to run after the commit returns.
///
/// An `expose` body runs with the reader gate held for write.
/// Logs, fences and drops of replaced state wait here and run after the gate.
/// Each piece of work runs once, in the order it joined.
/// Dropping the notes unhandled drops the deferred state and skips the logs and fences.
#[must_use = "handle the notes once the storage commit returns"]
#[derive(Default)]
pub(crate) struct PublishNotes(Vec<Box<dyn FnOnce() + Send>>);

impl PublishNotes {
    /// Notes that defer no work.
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Run `work` after the gate.
    pub(crate) fn after_gate(&mut self, work: impl FnOnce() + Send + 'static) {
        self.0.push(Box::new(work));
    }

    /// Drop `value` after the gate.
    pub(crate) fn defer_drop<T: Send + 'static>(&mut self, value: T) {
        self.after_gate(move || drop(value));
    }

    /// Append the work of `other` after this work.
    pub(crate) fn extend(&mut self, other: Self) {
        self.0.extend(other.0);
    }

    /// Whether no work waits.
    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Run every piece of work. Call it after the reader gate is released.
    pub(crate) fn handle(self) {
        for work in self.0 {
            work();
        }
    }
}

/// Counts the warn and error events a closure emits on this thread.
#[cfg(test)]
pub(crate) mod test_events {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Level, Metadata, Subscriber};

    struct CountWarnings(Arc<AtomicUsize>);

    impl Subscriber for CountWarnings {
        fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _span: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _span: &Id, _values: &Record<'_>) {}
        fn record_follows_from(&self, _span: &Id, _follows: &Id) {}
        fn event(&self, event: &Event<'_>) {
            if *event.metadata().level() <= Level::WARN {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        fn enter(&self, _span: &Id) {}
        fn exit(&self, _span: &Id) {}
    }

    /// Run `work`. Returns its result and the warn and error events it emits.
    pub(crate) fn count_warnings<R>(work: impl FnOnce() -> R) -> (R, usize) {
        let count = Arc::new(AtomicUsize::new(0));
        let result = tracing::subscriber::with_default(CountWarnings(Arc::clone(&count)), work);
        (result, count.load(Ordering::SeqCst))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[test]
    fn notes_run_in_the_order_they_joined() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let mut notes = PublishNotes::new();
        assert!(notes.is_empty());
        let first = Arc::clone(&seen);
        notes.after_gate(move || first.lock().unwrap().push(1));
        let mut later = PublishNotes::new();
        let second = Arc::clone(&seen);
        later.after_gate(move || second.lock().unwrap().push(2));
        notes.extend(later);
        let held = Arc::new(());
        notes.defer_drop(Arc::clone(&held));
        assert_eq!(Arc::strong_count(&held), 2);
        notes.handle();
        assert_eq!(*seen.lock().unwrap(), vec![1, 2]);
        assert_eq!(Arc::strong_count(&held), 1);
    }
}
