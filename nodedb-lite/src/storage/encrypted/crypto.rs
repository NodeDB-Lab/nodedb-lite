// SPDX-License-Identifier: Apache-2.0

//! Encryption-at-rest wrapper for `StorageEngine`.
//!
//! Wraps any `StorageEngine` with AES-256-GCM encryption. All values are
//! encrypted before writing and decrypted after reading. Keys (namespace + key)
//! are NOT encrypted — they are needed for range scans and prefix lookups.
//!
//! Key derivation: Argon2id KDF from a user-provided passphrase + random salt.
//! The salt is stored in plaintext in the Meta namespace (it's not secret —
//! only the passphrase is). The derived key is zeroized on drop.
//!
//! Nonce: every write draws a fresh random 96-bit nonce and stores it in front
//! of the ciphertext (`nonce(12) || ciphertext || tag(16)`). AES-GCM must never
//! see one nonce twice under one key, and an update to the same storage key is
//! a new message. The namespace and storage key are the associated data, so a
//! stored value moved to another key fails to decrypt.

use aes_gcm::{
    Aes256Gcm, KeyInit, Nonce,
    aead::{Aead, Payload},
};
use zeroize::Zeroizing;

use crate::error::LiteError;
use crate::storage::engine::StorageEngine;
use nodedb_types::Namespace;

/// Salt size for Argon2id key derivation.
pub(super) const SALT_SIZE: usize = 16;

/// AES-GCM nonce size in bytes, stored in front of every ciphertext.
pub(super) const NONCE_SIZE: usize = 12;

/// AES-GCM authentication tag size in bytes, stored after every ciphertext.
const TAG_SIZE: usize = 16;

/// Bytes a stored value carries beyond its plaintext: nonce plus tag.
pub(super) const VALUE_OVERHEAD: usize = NONCE_SIZE + TAG_SIZE;

/// Meta key for the stored salt.
pub(super) const SALT_KEY: &[u8] = b"encryption:salt";

/// Encrypted storage wrapper.
///
/// Encrypts all values with AES-256-GCM. Keys are plaintext (needed for scans).
/// The encryption key is derived from a passphrase via Argon2id. The derived
/// bytes are wiped once the cipher is built, and the cipher wipes its key
/// schedule when the `EncryptedStorage` is dropped.
pub struct EncryptedStorage<S: StorageEngine> {
    pub(super) inner: S,
    cipher: Aes256Gcm,
}

impl<S: StorageEngine> EncryptedStorage<S> {
    /// Create an encrypted storage wrapper.
    ///
    /// On first use (no salt stored), generates a random salt and stores it.
    /// On subsequent opens, reads the existing salt for key derivation.
    ///
    /// `m_cost`, `t_cost`, and `p_cost` are the Argon2id parameters (memory in
    /// KiB, iteration count, and parallelism lanes respectively). Callers should
    /// obtain these from [`crate::config::LiteConfig`].
    ///
    /// # Errors
    /// Returns `LiteError` if salt generation fails or the storage is inaccessible.
    pub async fn open(
        inner: S,
        passphrase: &str,
        m_cost: u32,
        t_cost: u32,
        p_cost: u32,
    ) -> Result<Self, LiteError> {
        // Read or generate salt.
        let salt = match inner.get(Namespace::Meta, SALT_KEY).await? {
            Some(existing_salt) => {
                if existing_salt.len() != SALT_SIZE {
                    return Err(LiteError::Storage {
                        detail: format!(
                            "encryption salt has wrong size: expected {SALT_SIZE}, got {}",
                            existing_salt.len()
                        ),
                    });
                }
                let mut salt = [0u8; SALT_SIZE];
                salt.copy_from_slice(&existing_salt);
                salt
            }
            None => {
                // First use — generate random salt.
                let mut salt = [0u8; SALT_SIZE];
                getrandom::fill(&mut salt).map_err(|e| LiteError::Storage {
                    detail: format!("getrandom failed for encryption salt: {e}"),
                })?;
                inner.put(Namespace::Meta, SALT_KEY, &salt).await?;
                salt
            }
        };

        // Derive key via Argon2id.
        let mut key_bytes = Zeroizing::new([0u8; 32]);
        let argon2 = argon2::Argon2::new(
            argon2::Algorithm::Argon2id,
            argon2::Version::V0x13,
            argon2::Params::new(m_cost, t_cost, p_cost, Some(32)).map_err(|e| {
                LiteError::Storage {
                    detail: format!("argon2 params: {e}"),
                }
            })?,
        );
        argon2
            .hash_password_into(passphrase.as_bytes(), &salt, key_bytes.as_mut())
            .map_err(|e| LiteError::Storage {
                detail: format!("argon2 key derivation failed: {e}"),
            })?;

        let cipher =
            Aes256Gcm::new_from_slice(key_bytes.as_ref()).map_err(|e| LiteError::Storage {
                detail: format!("AES-256-GCM init failed: {e}"),
            })?;

        Ok(Self { inner, cipher })
    }

    /// Associated data binding a value to its slot: `namespace || key`.
    fn associated_data(ns: Namespace, key: &[u8]) -> Vec<u8> {
        let mut aad = Vec::with_capacity(1 + key.len());
        aad.push(ns as u8);
        aad.extend_from_slice(key);
        aad
    }

    pub(super) fn encrypt(
        &self,
        ns: Namespace,
        key: &[u8],
        plaintext: &[u8],
    ) -> Result<Vec<u8>, LiteError> {
        let mut nonce = [0u8; NONCE_SIZE];
        getrandom::fill(&mut nonce).map_err(|e| LiteError::Storage {
            detail: format!("getrandom failed for an AES-GCM nonce: {e}"),
        })?;
        let aad = Self::associated_data(ns, key);
        let sealed = self
            .cipher
            .encrypt(
                &Nonce::from(nonce),
                Payload {
                    msg: plaintext,
                    aad: &aad,
                },
            )
            .map_err(|e| LiteError::Storage {
                detail: format!("AES-GCM encrypt failed: {e}"),
            })?;
        let mut out = Vec::with_capacity(NONCE_SIZE + sealed.len());
        out.extend_from_slice(&nonce);
        out.extend_from_slice(&sealed);
        Ok(out)
    }

    pub(super) fn decrypt(
        &self,
        ns: Namespace,
        key: &[u8],
        stored: &[u8],
    ) -> Result<Vec<u8>, LiteError> {
        let Some((nonce, sealed)) = stored.split_first_chunk::<NONCE_SIZE>() else {
            return Err(LiteError::Storage {
                detail: format!(
                    "encrypted value is {} bytes, shorter than its {NONCE_SIZE}-byte nonce",
                    stored.len()
                ),
            });
        };
        let aad = Self::associated_data(ns, key);
        self.cipher
            .decrypt(
                &Nonce::from(*nonce),
                Payload {
                    msg: sealed,
                    aad: &aad,
                },
            )
            .map_err(|e| LiteError::Storage {
                detail: format!("AES-GCM decrypt failed (wrong passphrase or corrupted data): {e}"),
            })
    }
}
