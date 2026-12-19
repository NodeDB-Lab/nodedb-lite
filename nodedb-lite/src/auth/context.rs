// SPDX-License-Identifier: Apache-2.0

//! Local session authentication context for offline `$auth.*` RLS evaluation.

use std::collections::HashMap;
use std::sync::{Arc, PoisonError, RwLock};

use nodedb_types::Value;
use serde::{Deserialize, Serialize};

/// Authenticated principal context installed on a [`crate::NodeDbLite`]
/// instance for offline-first `$auth.*` and `jwt_claim(...)` RLS evaluation.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AuthContext {
    #[serde(default)]
    pub sub: Option<String>,
    #[serde(default)]
    pub org_id: Option<String>,
    #[serde(default)]
    pub roles: Vec<String>,
    #[serde(default)]
    pub permissions: Vec<String>,
    #[serde(default)]
    pub act: Option<String>,
    #[serde(default)]
    pub impersonated_by: Option<String>,
    #[serde(default)]
    pub custom: HashMap<String, Value>,
}

impl AuthContext {
    /// Resolve a `$auth.<path>` reference to a typed [`Value`].
    ///
    /// Returns `None` when the referenced claim is absent or unset, so RLS
    /// compilation fails closed.
    pub fn resolve_auth_ref(&self, path: &str) -> Option<Value> {
        match path {
            "sub" | "id" => self.sub.as_ref().map(|s| Value::String(s.clone())),
            "org_id" => self.org_id.as_ref().map(|s| Value::String(s.clone())),
            "roles" => Some(Value::Array(
                self.roles
                    .iter()
                    .map(|r| Value::String(r.clone()))
                    .collect(),
            )),
            "permissions" => Some(Value::Array(
                self.permissions
                    .iter()
                    .map(|p| Value::String(p.clone()))
                    .collect(),
            )),
            "act" => self.act.as_ref().map(|s| Value::String(s.clone())),
            "impersonated_by" => self
                .impersonated_by
                .as_ref()
                .map(|s| Value::String(s.clone())),
            "custom" => Some(Value::Object(self.custom.clone())),
            _ => path
                .strip_prefix("custom.")
                .and_then(|rest| lookup_nested(&self.custom, rest)),
        }
    }

    /// Resolve a `jwt_claim('<path>')` reference to a typed [`Value`].
    ///
    /// Checks top-level standard claims (`sub`, `id` alias for `sub`, `org_id`,
    /// `roles`, `permissions`, `act`, `impersonated_by`), `custom.<path>`, and
    /// finally `<path>` inside `custom`.
    pub fn jwt_claim(&self, path: &str) -> Option<Value> {
        if let Some(value) = self.resolve_auth_ref(path) {
            return Some(value);
        }
        lookup_nested(&self.custom, path)
    }
}

fn lookup_nested(root: &HashMap<String, Value>, path: &str) -> Option<Value> {
    let mut segments = path.split('.');
    let first = segments.next()?;
    let mut current = root.get(first)?;
    for segment in segments {
        match current {
            Value::Object(map) => {
                current = map.get(segment)?;
            }
            _ => return None,
        }
    }
    if matches!(current, Value::Null) {
        None
    } else {
        Some(current.clone())
    }
}

/// Thread-safe shared slot holding the active [`AuthContext`].
///
/// Mirrors [`crate::nodedb::SyncGate`] storage so [`crate::NodeDbLite`] and
/// [`crate::query::LiteQueryEngine`] observe updates atomically without
/// cross-locking.
#[derive(Clone, Default)]
pub struct AuthContextSlot {
    inner: Arc<RwLock<Option<AuthContext>>>,
}

impl AuthContextSlot {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set(&self, ctx: AuthContext) {
        let mut guard = self.inner.write().unwrap_or_else(PoisonError::into_inner);
        *guard = Some(ctx);
    }

    pub fn clear(&self) {
        let mut guard = self.inner.write().unwrap_or_else(PoisonError::into_inner);
        *guard = None;
    }

    pub fn get(&self) -> Option<AuthContext> {
        self.inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}
