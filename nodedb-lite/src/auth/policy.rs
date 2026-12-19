// SPDX-License-Identifier: Apache-2.0

//! Local `$auth.*` / `jwt_claim(...)` RLS policy registry.

use std::collections::HashMap;
use std::sync::{Arc, PoisonError, RwLock};

use nodedb_crs::CrsContext;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::result::QueryResult;
use nodedb_types::{RlsWriteCheck, Value};
use serde::{Deserialize, Serialize};

use crate::error::LiteError;

use super::compile::compile_predicate;
use super::context::{AuthContext, AuthContextSlot};

/// Statement operation governed by an [`RlsPolicy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RlsOp {
    Select,
    Insert,
    Update,
    Delete,
    All,
}

impl RlsOp {
    pub fn matches(self, target: RlsOp) -> bool {
        self == RlsOp::All || target == RlsOp::All || self == target
    }
}

/// Declarative row-level security policy enforced locally offline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RlsPolicy {
    pub id: String,
    pub collection: String,
    #[serde(default = "default_ops")]
    pub ops: Vec<RlsOp>,
    #[serde(default)]
    pub using_expr: Option<String>,
    #[serde(default)]
    pub with_check_expr: Option<String>,
}

fn default_ops() -> Vec<RlsOp> {
    vec![RlsOp::All]
}

impl RlsPolicy {
    /// Policy applying `expr` to all operations (`SELECT`, `INSERT`, `UPDATE`, `DELETE`).
    pub fn new(
        id: impl Into<String>,
        collection: impl Into<String>,
        expr: impl Into<String>,
    ) -> Self {
        let expr = expr.into();
        Self {
            id: id.into(),
            collection: collection.into(),
            ops: vec![RlsOp::All],
            using_expr: Some(expr.clone()),
            with_check_expr: Some(expr),
        }
    }

    /// Policy targeting explicit operations and separate read/write predicates.
    pub fn for_ops(
        id: impl Into<String>,
        collection: impl Into<String>,
        ops: Vec<RlsOp>,
        using_expr: Option<String>,
        with_check_expr: Option<String>,
    ) -> Self {
        Self {
            id: id.into(),
            collection: collection.into(),
            ops,
            using_expr,
            with_check_expr,
        }
    }

    fn applies_to(&self, collection: &str, op: RlsOp) -> bool {
        self.collection == collection && self.ops.iter().any(|o| o.matches(op))
    }

    fn expr_for(&self, op: RlsOp) -> Option<&str> {
        match op {
            RlsOp::Select => self.using_expr.as_deref(),
            RlsOp::Insert | RlsOp::Update | RlsOp::Delete | RlsOp::All => self
                .with_check_expr
                .as_deref()
                .or(self.using_expr.as_deref()),
        }
    }
}

/// Thread-safe registry of local [`RlsPolicy`] definitions.
#[derive(Clone, Default)]
pub struct RlsPolicyRegistry {
    inner: Arc<RwLock<Vec<RlsPolicy>>>,
}

impl RlsPolicyRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert or replace a policy with the same `id`.
    pub fn add(&self, policy: RlsPolicy) {
        let mut guard = self.inner.write().unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = guard.iter_mut().find(|p| p.id == policy.id) {
            *existing = policy;
        } else {
            guard.push(policy);
        }
    }

    /// Remove the policy with `policy_id`. Returns `true` if a policy was removed.
    pub fn remove(&self, policy_id: &str) -> bool {
        let mut guard = self.inner.write().unwrap_or_else(PoisonError::into_inner);
        let before = guard.len();
        guard.retain(|p| p.id != policy_id);
        guard.len() != before
    }

    /// Return a snapshot of all registered policies.
    pub fn list(&self) -> Vec<RlsPolicy> {
        self.inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Return all policies governing `(collection, op)`.
    pub fn policies_for(&self, collection: &str, op: RlsOp) -> Vec<RlsPolicy> {
        self.inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|p| p.applies_to(collection, op))
            .cloned()
            .collect()
    }

    /// Return `true` if any registered policy governs a write operation
    /// (`Insert`, `Update`, `Delete`, or `All`) on `collection`.
    pub fn has_write_policy(&self, collection: &str) -> bool {
        self.inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .any(|p| {
                p.collection == collection
                    && p.ops.iter().any(|o| {
                        matches!(
                            o,
                            RlsOp::Insert | RlsOp::Update | RlsOp::Delete | RlsOp::All
                        )
                    })
            })
    }

    /// Evaluate applicable write RLS policies for `(collection, op)` on `row`
    /// against `auth`.
    ///
    /// Returns `Ok(())` when no policy governs `(collection, op)`. Fails closed
    /// with [`LiteError::AuthorizationDenied`] when a policy applies and `auth`
    /// is `None`, a referenced claim is missing, or the predicate denies `row`.
    pub fn admit_write(
        &self,
        collection: &str,
        op: RlsOp,
        auth: Option<&AuthContext>,
        row: &Value,
    ) -> Result<(), LiteError> {
        let filters = self.compile_with_auth(collection, op, auth)?;
        if filters.is_empty() {
            return Ok(());
        }
        let crs = CrsContext::builtin_only();
        let accepted = ScanFilter::all_match_value(&filters, row, &crs).map_err(|error| {
            LiteError::AuthorizationDenied {
                resource: format!(
                    "RLS write policy on '{collection}' cannot evaluate the row: {error}"
                ),
            }
        })?;
        if accepted {
            Ok(())
        } else {
            Err(LiteError::AuthorizationDenied {
                resource: format!("RLS write policy on '{collection}' rejected the row"),
            })
        }
    }

    /// Compile all applicable read policies into `ScanFilter`s.
    ///
    /// Empty output means no policy governs `(collection, Select)`. Fails closed
    /// with [`LiteError::AuthorizationDenied`] when a policy applies and `auth`
    /// is unset or a referenced claim is missing.
    pub fn compile_read_filters(
        &self,
        collection: &str,
        auth_slot: &AuthContextSlot,
    ) -> Result<Vec<ScanFilter>, LiteError> {
        self.compile_for(collection, RlsOp::Select, auth_slot)
    }

    /// Compile all applicable read policies into zerompk `rls_filters` bytes.
    pub fn compile_read_filter_bytes(
        &self,
        collection: &str,
        auth_slot: &AuthContextSlot,
    ) -> Result<Vec<u8>, LiteError> {
        let filters = self.compile_read_filters(collection, auth_slot)?;
        if filters.is_empty() {
            return Ok(Vec::new());
        }
        zerompk::to_msgpack_vec(&filters).map_err(|e| LiteError::Serialization {
            detail: format!("encode RLS filters for '{collection}': {e}"),
        })
    }

    /// Compile all applicable write policies into an [`RlsWriteCheck`].
    ///
    /// Returns [`RlsWriteCheck::NoPolicyApplies`] when no policy governs
    /// `(collection, op)`. Fails closed when a policy applies and `auth` is
    /// unset or a referenced claim is missing.
    pub fn compile_write_check(
        &self,
        collection: &str,
        op: RlsOp,
        auth_slot: &AuthContextSlot,
    ) -> Result<RlsWriteCheck, LiteError> {
        let filters = self.compile_for(collection, op, auth_slot)?;
        if filters.is_empty() {
            return Ok(RlsWriteCheck::NoPolicyApplies);
        }
        let bytes = zerompk::to_msgpack_vec(&filters).map_err(|e| LiteError::Serialization {
            detail: format!("encode RLS write check for '{collection}': {e}"),
        })?;
        Ok(RlsWriteCheck::Predicate(bytes))
    }

    fn compile_for(
        &self,
        collection: &str,
        op: RlsOp,
        auth_slot: &AuthContextSlot,
    ) -> Result<Vec<ScanFilter>, LiteError> {
        let auth = auth_slot.get();
        self.compile_with_auth(collection, op, auth.as_ref())
    }

    fn compile_with_auth(
        &self,
        collection: &str,
        op: RlsOp,
        auth: Option<&AuthContext>,
    ) -> Result<Vec<ScanFilter>, LiteError> {
        let applicable: Vec<String> = {
            let guard = self.inner.read().unwrap_or_else(PoisonError::into_inner);
            let mut exprs = Vec::new();
            for policy in guard.iter().filter(|p| p.applies_to(collection, op)) {
                match policy.expr_for(op) {
                    Some(expr) => exprs.push(expr.to_owned()),
                    None if policy.using_expr.is_none() && policy.with_check_expr.is_none() => {
                        return Err(LiteError::AuthorizationDenied {
                            resource: format!(
                                "RLS policy '{}' on '{collection}' defines no predicate expression",
                                policy.id
                            ),
                        });
                    }
                    None => {}
                }
            }
            exprs
        };
        if applicable.is_empty() {
            return Ok(Vec::new());
        }
        let Some(auth) = auth else {
            return Err(LiteError::AuthorizationDenied {
                resource: format!("RLS policy on '{collection}' requires an authenticated context"),
            });
        };
        let mut combined = Vec::new();
        for expr in &applicable {
            combined.extend(compile_predicate(expr, Some(auth))?);
        }
        Ok(combined)
    }
}

/// Filter `result` rows in place against compiled `rls` predicates.
///
/// For schemaless document rows, decodes the `data` MessagePack blob alongside
/// the identity column so document fields match directly.
pub(crate) fn filter_query_result(
    result: &mut QueryResult,
    rls: &[ScanFilter],
    schemaless: bool,
    crs: &CrsContext<'_>,
) -> Result<(), LiteError> {
    if rls.is_empty() {
        return Ok(());
    }
    let columns = &result.columns;
    let mut kept = Vec::with_capacity(result.rows.len());
    for row in std::mem::take(&mut result.rows) {
        let mut doc = HashMap::with_capacity(columns.len());
        for (col, val) in columns.iter().zip(&row) {
            match (col.as_str(), val) {
                ("data" | crate::query::document_rows::DOCUMENT_COLUMN, Value::Bytes(bytes))
                    if schemaless =>
                {
                    doc.extend(crate::nodedb::convert::decode_document_fields(bytes)?);
                }
                _ if schemaless => {
                    doc.entry(col.clone()).or_insert_with(|| val.clone());
                }
                _ => {
                    doc.insert(col.clone(), val.clone());
                }
            }
        }
        if ScanFilter::rls_admits_value(rls, &Value::Object(doc), crs) {
            kept.push(row);
        }
    }
    result.rows = kept;
    Ok(())
}
