// SPDX-License-Identifier: Apache-2.0

//! The user-defined coordinate reference systems of one database.

mod catalog;
mod definition;
mod named;
mod referrers;
mod store;

pub use catalog::CrsCatalog;
#[cfg(feature = "sql")]
pub(crate) use definition::parse_definition;
pub(crate) use definition::user_srid;
pub(crate) use named::NamedSrids;
pub(crate) use referrers::{SridReferrers, dependents_message};
