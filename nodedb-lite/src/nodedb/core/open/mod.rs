// SPDX-License-Identifier: Apache-2.0

//! `NodeDbLite` constructors and cold-start restore helpers.

mod constructors;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod csr_checkpoint_tests;
mod engine_gate;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod fts_keys_tests;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod history_keys_tests;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod outbound_keys_tests;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod overlay_keys_support;
mod post_open;
mod read_only;
// Sync outbound queue wiring is native-only — Lite's sync path is compiled
// out entirely on wasm32, so this whole module would otherwise be dead code.
#[cfg(not(target_arch = "wasm32"))]
mod outbound;
// The post-open store-recovery driver is native-only: it renames the corrupt
// on-disk store aside and recreates it, which OPFS (wasm32) cannot do.
#[cfg(not(target_arch = "wasm32"))]
mod recovery;
mod restore;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod sparse_keys_tests;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod spatial_keys_tests;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod vector_keys_tests;
