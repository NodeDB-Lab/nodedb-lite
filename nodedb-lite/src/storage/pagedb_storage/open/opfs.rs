// SPDX-License-Identifier: Apache-2.0

//! Browser OPFS constructor (wasm32 only).

use pagedb::{Db, PagedbError, RealmId};

use crate::config::OpenMode;
use crate::error::LiteError;
use crate::storage::encryption::{Encryption, SaltSource};
use crate::storage::pagedb_storage::types::{PagedbOpenConfig, PagedbStorage, lite_open_options};

/// Validate an OPFS database name before it is used as the VFS root directory.
///
/// The name becomes a single OPFS directory segment, so it must be non-empty,
/// free of path separators and NUL, and must not be a relative-traversal
/// segment. Rejecting here yields a clear error instead of an opaque worker
/// failure (OPFS `getDirectoryHandle` rejects `.`/`..` with a `TypeError`).
fn validate_opfs_db_name(name: &str) -> Result<(), LiteError> {
    if name.is_empty()
        || name == "."
        || name == ".."
        || name.contains('/')
        || name.contains('\\')
        || name.contains('\0')
    {
        return Err(LiteError::BadRequest {
            detail: format!(
                "invalid OPFS database name {name:?}: must be a non-empty single path \
                 segment without '/', '\\', or NUL and not '.' or '..'"
            ),
        });
    }
    Ok(())
}

impl PagedbStorage<pagedb::vfs::opfs::OpfsVfs> {
    /// Open or create a persistent database backed by the browser's Origin
    /// Private File System (OPFS).
    ///
    /// `db_name` selects an OPFS sub-directory that scopes every file this
    /// database touches (`main.db`, segments, locks, the salt sidecar). Distinct
    /// names are fully isolated databases in the shared OPFS origin; reopening
    /// with the same name reattaches the same database. It must be a single path
    /// segment — non-empty, no `/`, `\`, or NUL, and not `.`/`..`.
    ///
    /// `worker_url` is the URL of the JS bootstrap script that calls
    /// `run_opfs_worker()` inside a dedicated Web Worker. The embedder
    /// (nodedb-lite-wasm) must export that function and serve the bootstrap
    /// script at a URL the browser can load.
    ///
    /// `encryption` controls how the 32-byte pagedb page-encryption key is
    /// obtained:
    ///
    /// - [`Encryption::Plaintext`] — no encryption; the all-zero key is used.
    ///   Must be chosen consciously; OPFS storage is not encrypted by the
    ///   browser itself, so a passphrase is strongly recommended.
    /// - [`Encryption::Passphrase`] — derives the key via Argon2id. A random
    ///   16-byte salt is persisted in an OPFS sidecar file at
    ///   `__nodedb_salt` (in the same OPFS origin sandbox as the database)
    ///   so the same passphrase reproduces the same key on every reopen.
    /// - [`Encryption::RawKey`] — uses the supplied 32-byte key directly;
    ///   the caller is responsible for key management and no sidecar is
    ///   written.
    ///
    /// # Corruption
    ///
    /// A damaged store is reported and left alone, the same guarantee the
    /// native open gives under [`CorruptionPolicy::FailClosed`]. There is no
    /// discard-and-recreate variant here: OPFS has no `rename`, so the
    /// "renamed aside, never deleted" property that makes discarding survivable
    /// cannot be provided, and discarding without it would be unrecoverable.
    ///
    /// [`CorruptionPolicy::FailClosed`]: crate::storage::corruption::CorruptionPolicy::FailClosed
    pub async fn open_opfs(
        db_name: &str,
        worker_url: &str,
        encryption: Encryption,
    ) -> Result<Self, LiteError> {
        Self::open_opfs_configured(db_name, worker_url, encryption, false).await
    }

    /// [`Self::open_opfs`] with pagedb's `secure_delete` set to
    /// `secure_delete`, as `LiteConfig::secure_delete` names it.
    ///
    /// OPFS has no hard links, so a replaced `main.db` image is not wiped.
    /// Compaction still blanks the free pages nothing reads before the rename.
    pub async fn open_opfs_configured(
        db_name: &str,
        worker_url: &str,
        encryption: Encryption,
        secure_delete: bool,
    ) -> Result<Self, LiteError> {
        Self::open_opfs_with_mode(
            db_name,
            worker_url,
            encryption,
            secure_delete,
            OpenMode::Create,
        )
        .await
    }

    /// Open the OPFS database `db_name` as `mode` says.
    ///
    /// - [`OpenMode::Create`] creates a missing database.
    /// - [`OpenMode::OpenExisting`] and [`OpenMode::ReadOnly`] return
    ///   [`LiteError::StoreNotFound`] for a missing database, and write no
    ///   file and no salt sidecar.
    /// - [`OpenMode::ReadOnly`] opens a pagedb observer. It writes nothing to
    ///   the database, and every write returns [`LiteError::ReadOnly`]. The
    ///   view is fixed at open.
    pub async fn open_opfs_with_mode(
        db_name: &str,
        worker_url: &str,
        encryption: Encryption,
        secure_delete: bool,
        mode: OpenMode,
    ) -> Result<Self, LiteError> {
        Self::open_opfs_with_mode_config(
            db_name,
            worker_url,
            encryption,
            mode,
            PagedbOpenConfig {
                secure_delete,
                ..PagedbOpenConfig::default()
            },
        )
        .await
    }

    /// Open the OPFS database `db_name` as `mode` says with explicit [`PagedbOpenConfig`].
    pub async fn open_opfs_with_mode_config(
        db_name: &str,
        worker_url: &str,
        encryption: Encryption,
        mode: OpenMode,
        open_config: PagedbOpenConfig,
    ) -> Result<Self, LiteError> {
        validate_opfs_db_name(db_name)?;

        let realm = RealmId::new([0u8; 16]);

        let vfs = pagedb::vfs::opfs::OpfsVfs::with_root(worker_url, db_name).map_err(|e| {
            LiteError::WorkerFailed {
                detail: format!("failed to spawn OPFS worker at '{worker_url}': {e}"),
            }
        })?;

        let salt_source = if mode.creates() {
            SaltSource::CreateIfMissing
        } else {
            // The probe reads only, so a missing database is refused before
            // any salt or database file exists.
            if !Db::exists(&vfs).await.map_err(LiteError::from)? {
                return Err(LiteError::StoreNotFound {
                    path: format!("opfs:{db_name}"),
                });
            }
            SaltSource::Existing
        };

        // Resolve the KEK using a clone of the VFS so the original can be
        // forwarded into Db::open below. OpfsVfs::clone is cheap (Arc clone).
        let kek =
            crate::storage::encryption::resolve_kek_opfs(&encryption, &vfs.clone(), salt_source)
                .await?;

        let options = lite_open_options(open_config).with_create_if_missing(mode.creates());
        let opened = if mode.writes() {
            Db::open(vfs, *kek, 4096, realm, options).await
        } else {
            Db::open_observer(vfs, *kek, 4096, realm, options).await
        };
        let db = opened.map_err(|e| match e {
            PagedbError::NotFound => LiteError::StoreNotFound {
                path: format!("opfs:{db_name}"),
            },
            // Typed as corruption rather than a worker failure so the
            // caller matches the same way it would on native.
            PagedbError::Corruption(_) | PagedbError::ChecksumFailure => LiteError::Corrupted {
                detail: format!(
                    "OPFS database is corrupted and has been left untouched. Recovery \
                         is the caller's decision: re-sync from Origin into a new database \
                         name, or delete the OPFS directory to start empty. Original \
                         error: {e}"
                ),
            },
            other => LiteError::from(other),
        })?;

        Ok(Self::from_db(db))
    }
}
