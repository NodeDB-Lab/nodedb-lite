// SPDX-License-Identifier: Apache-2.0

//! Native constructors: open an on-disk store, and the opt-in discard path.

use std::path::Path;

use pagedb::vfs::DefaultVfs;
use pagedb::{Db, PagedbError, RealmId};

use crate::config::OpenMode;
use crate::error::LiteError;
use crate::storage::corruption::CorruptionPolicy;
use crate::storage::encryption::{Encryption, SaltSource};
use crate::storage::pagedb_storage::errors::is_corruption;
use crate::storage::pagedb_storage::types::{PagedbOpenConfig, PagedbStorage, lite_open_options};

impl PagedbStorage<DefaultVfs> {
    /// Open or create a database at `path` using the platform-native async VFS.
    ///
    /// A store that cannot be read is reported, not repaired: this is
    /// [`CorruptionPolicy::FailClosed`]. Use
    /// [`open_with_policy`](Self::open_with_policy) to choose otherwise.
    ///
    /// `encryption` controls how the 32-byte pagedb page-encryption key is
    /// obtained:
    ///
    /// - [`Encryption::Plaintext`] — no encryption; the all-zero key is used.
    ///   Must be chosen consciously.
    /// - [`Encryption::Passphrase`] — derives the key via Argon2id using a
    ///   random 16-byte salt. The salt is persisted in a plaintext sidecar file
    ///   at `<path>.salt` (created on first open, mode 0o600 on Unix) so that
    ///   the same passphrase reproduces the same key on every reopen.
    /// - [`Encryption::RawKey`] — uses the supplied 32-byte key directly; the
    ///   caller is responsible for key management and no sidecar is written.
    pub async fn open(path: impl AsRef<Path>, encryption: Encryption) -> Result<Self, LiteError> {
        Self::open_with_policy(path, encryption, CorruptionPolicy::FailClosed).await
    }

    /// Open or create a database at `path`, choosing what happens if the store
    /// on disk cannot be read.
    ///
    /// Under [`CorruptionPolicy::FailClosed`] the corruption is returned and
    /// the store is left untouched. Under
    /// [`CorruptionPolicy::DiscardStoreAndRecreate`] the damaged store is
    /// renamed aside and a fresh, empty database takes its place — see that
    /// variant's documentation for what the caller is agreeing to.
    pub async fn open_with_policy(
        path: impl AsRef<Path>,
        encryption: Encryption,
        policy: CorruptionPolicy,
    ) -> Result<Self, LiteError> {
        Self::open_configured(path, encryption, policy, false).await
    }

    /// [`Self::open_with_policy`] with pagedb's `secure_delete` set to
    /// `secure_delete`, as `LiteConfig::secure_delete` names it.
    ///
    /// A store this call recreates after corruption takes the same flag.
    pub async fn open_configured(
        path: impl AsRef<Path>,
        encryption: Encryption,
        policy: CorruptionPolicy,
        secure_delete: bool,
    ) -> Result<Self, LiteError> {
        Self::open_with_mode_config(
            path,
            encryption,
            policy,
            OpenMode::Create,
            PagedbOpenConfig {
                secure_delete,
                ..PagedbOpenConfig::default()
            },
        )
        .await
    }

    /// Open or create the store at `path` with explicit [`PagedbOpenConfig`].
    pub async fn open_with_config(
        path: impl AsRef<Path>,
        encryption: Encryption,
        policy: CorruptionPolicy,
        open_config: PagedbOpenConfig,
    ) -> Result<Self, LiteError> {
        Self::open_with_mode_config(path, encryption, policy, OpenMode::Create, open_config).await
    }

    /// Open the store at `path` for reads only.
    ///
    /// The handle is a pagedb observer. The open writes nothing: no salt
    /// sidecar, no lock file, no header. A writer in this process or another
    /// keeps its store open beside it. Every write returns
    /// [`LiteError::ReadOnly`]. The view is fixed at open, so a later commit
    /// by a writer stays invisible until the store is reopened.
    ///
    /// A missing store returns [`LiteError::StoreNotFound`]. A damaged store
    /// is reported and left alone, whatever the corruption policy.
    pub async fn open_read_only(
        path: impl AsRef<Path>,
        encryption: Encryption,
    ) -> Result<Self, LiteError> {
        Self::open_with_mode(
            path,
            encryption,
            CorruptionPolicy::FailClosed,
            false,
            OpenMode::ReadOnly,
        )
        .await
    }

    /// Open the store at `path` as `mode` says.
    ///
    /// - [`OpenMode::Create`] creates a missing store.
    /// - [`OpenMode::OpenExisting`] and [`OpenMode::ReadOnly`] return
    ///   [`LiteError::StoreNotFound`] for a missing store. That open creates
    ///   nothing: no directory, no file, no salt sidecar.
    /// - [`OpenMode::ReadOnly`] opens a pagedb observer, as
    ///   [`Self::open_read_only`] describes. It never discards a damaged store.
    pub async fn open_with_mode(
        path: impl AsRef<Path>,
        encryption: Encryption,
        policy: CorruptionPolicy,
        secure_delete: bool,
        mode: OpenMode,
    ) -> Result<Self, LiteError> {
        Self::open_with_mode_config(
            path,
            encryption,
            policy,
            mode,
            PagedbOpenConfig {
                secure_delete,
                ..PagedbOpenConfig::default()
            },
        )
        .await
    }

    /// Open the store at `path` as `mode` says with explicit [`PagedbOpenConfig`].
    pub async fn open_with_mode_config(
        path: impl AsRef<Path>,
        encryption: Encryption,
        policy: CorruptionPolicy,
        mode: OpenMode,
        open_config: PagedbOpenConfig,
    ) -> Result<Self, LiteError> {
        let path = path.as_ref();
        let vfs = pagedb::vfs::open_default(path).map_err(LiteError::from)?;
        let salt_source = if mode.creates() {
            SaltSource::CreateIfMissing
        } else {
            // The probe reads only, so a missing store is refused before any
            // salt, lock, or directory exists.
            if !Db::exists(&vfs).await.map_err(LiteError::from)? {
                return Err(store_not_found(path));
            }
            SaltSource::Existing
        };
        let kek = crate::storage::encryption::resolve_kek_native(&encryption, path, salt_source)?;
        let snapshot_descriptor = Some(
            super::super::snapshot::metadata::SnapshotDescriptor::from_native(
                &encryption,
                path,
                salt_source,
            )?,
        );
        let realm = RealmId::new([0u8; 16]);
        let options = lite_open_options(open_config).with_create_if_missing(mode.creates());

        let opened = if mode.writes() {
            Db::open(vfs, *kek, 4096, realm, options).await
        } else {
            Db::open_observer(vfs, *kek, 4096, realm, options).await
        };
        match opened {
            Ok(db) => Ok(Self::from_db(db, snapshot_descriptor)),
            Err(PagedbError::NotFound) => Err(store_not_found(path)),
            Err(e) if is_corruption(&e) && path.exists() => {
                if !policy.may_discard() || !mode.writes() {
                    tracing::error!(
                        path = %path.display(),
                        error = %e,
                        "pagedb open detected corruption — refusing to open. The store has \
                         been left exactly as it was found."
                    );
                    return Err(LiteError::from(e));
                }
                tracing::error!(
                    path = %path.display(),
                    error = %e,
                    "pagedb open detected corruption — the caller opted into discarding the \
                     store (rename aside, recreate fresh). The new database is empty."
                );
                Self::discard_and_recreate(path, &encryption, open_config).await
            }
            Err(e) => Err(LiteError::from(e)),
        }
    }

    /// Rename a damaged database aside and recreate a fresh one at `path`.
    ///
    /// The damaged store is renamed to `{path}.corrupt.{unix_secs}` (never
    /// deleted, so the bytes remain available for offline forensics) and a
    /// fresh database is created at `path` using the same `encryption`.
    ///
    /// Only reachable when the caller selected
    /// [`CorruptionPolicy::DiscardStoreAndRecreate`]; the open paths call it
    /// after checking, so the destructive step has exactly one gate in front of
    /// it and exactly one implementation behind it.
    pub(crate) async fn discard_and_recreate(
        path: &Path,
        encryption: &Encryption,
        open_config: PagedbOpenConfig,
    ) -> Result<Self, LiteError> {
        let kek = crate::storage::encryption::resolve_kek_native(
            encryption,
            path,
            SaltSource::CreateIfMissing,
        )?;
        let snapshot_descriptor = Some(
            super::super::snapshot::metadata::SnapshotDescriptor::from_native(
                encryption,
                path,
                SaltSource::CreateIfMissing,
            )?,
        );
        let realm = RealmId::new([0u8; 16]);

        let timestamp = crate::runtime::now_secs();
        let corrupt_path = path.with_extension(format!("corrupt.{timestamp}"));

        tracing::error!(
            path = %path.display(),
            corrupt_backup = %corrupt_path.display(),
            "renaming corrupted pagedb store to backup and creating a fresh database"
        );

        if let Err(rename_err) = std::fs::rename(path, &corrupt_path) {
            tracing::error!(error = %rename_err, "failed to rename corrupted pagedb directory");
            return Err(LiteError::Storage {
                detail: format!("pagedb corrupted and rename failed: rename={rename_err}"),
            });
        }

        let vfs = pagedb::vfs::open_default(path).map_err(LiteError::from)?;
        let db = Db::open(vfs, *kek, 4096, realm, lite_open_options(open_config))
            .await
            .map_err(|e2| LiteError::Storage {
                detail: format!(
                    "pagedb corrupted, backup saved to {}, fresh create failed: {e2}",
                    corrupt_path.display()
                ),
            })?;
        Ok(Self::from_db(db, snapshot_descriptor))
    }
}

/// The refusal of an open that must find a store at `path`.
fn store_not_found(path: &Path) -> LiteError {
    LiteError::StoreNotFound {
        path: path.display().to_string(),
    }
}
