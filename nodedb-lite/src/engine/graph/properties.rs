// SPDX-License-Identifier: Apache-2.0

//! Edge identity and property types of a graph walk, and its byte budget.

use std::collections::HashMap;

use nodedb_types::value::Value;

/// An edge's `(src, label, dst, edge_id)`.
pub(crate) type EdgeKey = (String, String, String, String);

/// An edge's properties, without its `src`, `dst` and `label`.
pub(crate) type Properties = HashMap<String, Value>;

/// The most identity and property bytes one graph walk holds: 64 MiB.
pub(crate) const MAX_PROPERTY_BYTES: usize = 64 * 1024 * 1024;
