// SPDX-License-Identifier: Apache-2.0

//! The user-defined coordinate reference systems of one database.

mod catalog;
mod definition;
mod named;
mod referrers;
mod store;

pub use catalog::CrsCatalog;
pub(crate) use definition::{parse_definition, user_srid};
pub(crate) use named::NamedSrids;
pub(crate) use referrers::{SridReferrers, dependents_message};
