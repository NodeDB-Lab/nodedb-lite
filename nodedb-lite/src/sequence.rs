//! Local sequence support for NodeDB-Lite.
//!
//! Stores sequence definitions via the StorageEngine.
//! Provides nextval/currval/setval for local use. Definitions sync
//! from Origin via CRDT; counter state is ephemeral (in-memory only,
//! reset to `start_value` on restart).

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, Ordering};

use serde::{Deserialize, Serialize};

use crate::error::LiteError;

/// A sequence accessor the registry refuses.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SequenceError {
    /// No sequence of this name is registered. SQLSTATE `42704`.
    #[error("sequence \"{name}\" does not exist")]
    Undefined { name: String },
    /// `currval` before any `nextval` or `setval` on the sequence. SQLSTATE
    /// `55000`.
    #[error("currval of sequence \"{name}\" is not yet defined in this session")]
    NotYetDefined { name: String },
    /// `nextval` past the bound of a sequence that does not cycle.
    #[error("nextval: reached the bound of sequence \"{name}\"")]
    Exhausted { name: String },
    /// `setval` outside the sequence's bounds. SQLSTATE `22003`.
    #[error("setval: value {value} is out of bounds for sequence \"{name}\" ({min}..{max})")]
    OutOfBounds {
        name: String,
        value: i64,
        min: i64,
        max: i64,
    },
}

impl From<SequenceError> for LiteError {
    fn from(e: SequenceError) -> Self {
        let detail = e.to_string();
        match e {
            SequenceError::Undefined { name } => Self::UndefinedObject {
                object: format!("sequence \"{name}\""),
            },
            SequenceError::NotYetDefined { .. } => Self::ObjectNotReady {
                object: "sequence".into(),
                detail,
            },
            SequenceError::Exhausted { .. } => Self::DataException { detail },
            SequenceError::OutOfBounds { .. } => Self::NumericValueOutOfRange { detail },
        }
    }
}

#[cfg(feature = "sql")]
impl From<SequenceError> for nodedb_sql::SqlError {
    fn from(e: SequenceError) -> Self {
        let detail = e.to_string();
        match e {
            SequenceError::Undefined { name } => Self::UndefinedObject {
                kind: "sequence",
                name,
            },
            SequenceError::NotYetDefined { .. } => Self::ObjectNotInPrerequisiteState {
                object: "sequence".into(),
                detail,
            },
            SequenceError::Exhausted { .. } => Self::DataException { detail },
            SequenceError::OutOfBounds { .. } => Self::ConstantOverflow { detail },
        }
    }
}

/// Lite-side sequence definition (synced from Origin via CRDT).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiteSequenceDef {
    pub name: String,
    pub start_value: i64,
    pub increment: i64,
    pub min_value: i64,
    pub max_value: i64,
    pub cycle: bool,
}

/// Per-sequence atomic counter.
struct LiteSeqHandle {
    counter: AtomicI64,
    called: std::sync::atomic::AtomicBool,
    def: LiteSequenceDef,
}

/// Local sequence registry for NodeDB-Lite.
///
/// Definitions arrive via CRDT sync from Origin. State (current_value)
/// is purely local — each Lite instance has its own counter within
/// an allocated range.
pub struct LiteSequenceRegistry {
    sequences: Mutex<HashMap<String, LiteSeqHandle>>,
}

impl LiteSequenceRegistry {
    pub fn new() -> Self {
        Self {
            sequences: Mutex::new(HashMap::new()),
        }
    }

    /// Register a sequence (from CRDT sync or local creation).
    pub fn register(&self, def: LiteSequenceDef) {
        let initial = def.start_value - def.increment;
        let mut map = self.sequences.lock().unwrap_or_else(|p| p.into_inner());
        map.insert(
            def.name.clone(),
            LiteSeqHandle {
                counter: AtomicI64::new(initial),
                called: std::sync::atomic::AtomicBool::new(false),
                def,
            },
        );
    }

    /// Get next value (lock-free on the hot path).
    pub fn nextval(&self, name: &str) -> Result<i64, SequenceError> {
        let map = self.sequences.lock().unwrap_or_else(|p| p.into_inner());
        let handle = map.get(name).ok_or_else(|| undefined(name))?;

        let inc = handle.def.increment;
        let prev = handle.counter.fetch_add(inc, Ordering::Relaxed);
        let new_val = prev + inc;
        handle.called.store(true, Ordering::Relaxed);

        if inc > 0 && new_val > handle.def.max_value {
            if handle.def.cycle {
                handle
                    .counter
                    .store(handle.def.min_value, Ordering::Relaxed);
                return Ok(handle.def.min_value);
            }
            handle.counter.store(prev, Ordering::Relaxed);
            return Err(SequenceError::Exhausted {
                name: name.to_string(),
            });
        }
        if inc < 0 && new_val < handle.def.min_value {
            if handle.def.cycle {
                handle
                    .counter
                    .store(handle.def.max_value, Ordering::Relaxed);
                return Ok(handle.def.max_value);
            }
            handle.counter.store(prev, Ordering::Relaxed);
            return Err(SequenceError::Exhausted {
                name: name.to_string(),
            });
        }

        Ok(new_val)
    }

    /// Get current value (last returned by nextval).
    pub fn currval(&self, name: &str) -> Result<i64, SequenceError> {
        let map = self.sequences.lock().unwrap_or_else(|p| p.into_inner());
        let handle = map.get(name).ok_or_else(|| undefined(name))?;
        if !handle.called.load(Ordering::Relaxed) {
            return Err(SequenceError::NotYetDefined {
                name: name.to_string(),
            });
        }
        Ok(handle.counter.load(Ordering::Relaxed))
    }

    /// Set the counter to a specific value.
    pub fn setval(&self, name: &str, value: i64) -> Result<i64, SequenceError> {
        let map = self.sequences.lock().unwrap_or_else(|p| p.into_inner());
        let handle = map.get(name).ok_or_else(|| undefined(name))?;
        if value < handle.def.min_value || value > handle.def.max_value {
            return Err(SequenceError::OutOfBounds {
                name: name.to_string(),
                value,
                min: handle.def.min_value,
                max: handle.def.max_value,
            });
        }
        handle.counter.store(value, Ordering::Relaxed);
        handle.called.store(true, Ordering::Relaxed);
        Ok(value)
    }

    /// Restart every sequence named `<collection>_<field>_seq` so its next
    /// value is its start value. Backs `TRUNCATE ... RESTART IDENTITY`.
    /// Returns the names restarted.
    pub fn restart_collection_sequences(&self, collection: &str) -> Vec<String> {
        let prefix = format!("{collection}_");
        let map = self.sequences.lock().unwrap_or_else(|p| p.into_inner());
        let mut restarted = Vec::new();
        for (name, handle) in map.iter() {
            if !(name.starts_with(&prefix) && name.ends_with("_seq")) {
                continue;
            }
            handle.counter.store(
                handle.def.start_value - handle.def.increment,
                Ordering::Relaxed,
            );
            handle.called.store(false, Ordering::Relaxed);
            restarted.push(name.clone());
        }
        restarted
    }

    /// List all sequence names.
    pub fn names(&self) -> Vec<String> {
        let map = self.sequences.lock().unwrap_or_else(|p| p.into_inner());
        map.keys().cloned().collect()
    }

    /// Remove a sequence by name.
    pub fn remove(&self, name: &str) -> bool {
        let mut map = self.sequences.lock().unwrap_or_else(|p| p.into_inner());
        map.remove(name).is_some()
    }
}

fn undefined(name: &str) -> SequenceError {
    SequenceError::Undefined {
        name: name.to_string(),
    }
}

impl Default for LiteSequenceRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_def(name: &str) -> LiteSequenceDef {
        LiteSequenceDef {
            name: name.to_string(),
            start_value: 1,
            increment: 1,
            min_value: 1,
            max_value: i64::MAX,
            cycle: false,
        }
    }

    #[test]
    fn basic_nextval() {
        let reg = LiteSequenceRegistry::new();
        reg.register(make_def("s1"));
        assert_eq!(reg.nextval("s1").unwrap(), 1);
        assert_eq!(reg.nextval("s1").unwrap(), 2);
        assert_eq!(reg.currval("s1").unwrap(), 2);
    }

    #[test]
    fn setval_and_nextval() {
        let reg = LiteSequenceRegistry::new();
        reg.register(make_def("s1"));
        reg.setval("s1", 50).unwrap();
        assert_eq!(reg.nextval("s1").unwrap(), 51);
    }

    #[test]
    fn restart_collection_sequences_makes_start_the_next_value() {
        let reg = LiteSequenceRegistry::new();
        reg.register(make_def("orders_id_seq"));
        reg.register(make_def("orders_line_seq"));
        reg.register(make_def("orders_archive_id_seq"));
        reg.register(make_def("users_id_seq"));
        for _ in 0..3 {
            reg.nextval("orders_id_seq").unwrap();
            reg.nextval("orders_line_seq").unwrap();
            reg.nextval("orders_archive_id_seq").unwrap();
            reg.nextval("users_id_seq").unwrap();
        }
        let mut restarted = reg.restart_collection_sequences("orders");
        restarted.sort();
        assert_eq!(
            restarted,
            vec![
                "orders_archive_id_seq".to_string(),
                "orders_id_seq".to_string(),
                "orders_line_seq".to_string()
            ]
        );
        assert!(
            reg.currval("orders_id_seq").is_err(),
            "restart clears currval"
        );
        assert_eq!(reg.nextval("orders_id_seq").unwrap(), 1);
        assert_eq!(reg.nextval("orders_line_seq").unwrap(), 1);
        assert_eq!(reg.nextval("users_id_seq").unwrap(), 4);
    }

    #[test]
    fn not_found() {
        let reg = LiteSequenceRegistry::new();
        assert_eq!(
            reg.nextval("nope"),
            Err(SequenceError::Undefined {
                name: "nope".into()
            })
        );
    }

    #[test]
    fn each_refusal_keeps_its_class() {
        use nodedb_types::error::{ErrorCode, NodeDbError};
        let reg = LiteSequenceRegistry::new();
        reg.register(make_def("s1"));
        let class = |e: SequenceError| NodeDbError::from(LiteError::from(e)).code();
        assert_eq!(
            class(reg.currval("s1").expect_err("no nextval yet")),
            ErrorCode::OBJECT_NOT_READY
        );
        assert_eq!(
            class(reg.nextval("nope").expect_err("no such sequence")),
            ErrorCode::UNDEFINED_OBJECT
        );
        assert_eq!(
            class(reg.setval("s1", 0).expect_err("below the minimum")),
            ErrorCode::OVERFLOW
        );
    }
}
