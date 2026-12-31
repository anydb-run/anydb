//! Request, response, and cross-core channel types for `/api/v1/worker/secret` (`SO1_05`).

use core::fmt;

use anydb_base::crypto::wipe_bytes;
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use serde::{Deserialize, Serialize};

/// Secret byte wrapper wiped deterministically when dropped.
pub struct SecretText(Vec<u8>);

impl SecretText {
  /// Wraps owned secret string bytes for automatic wipe on drop.
  #[must_use]
  pub fn from_string(text: String) -> Self {
    Self(text.into_bytes())
  }

  /// Borrows raw secret bytes without exposing them via [`fmt::Debug`].
  #[must_use]
  pub fn as_bytes(&self) -> &[u8] {
    &self.0
  }
}

impl Drop for SecretText {
  fn drop(&mut self) {
    wipe_bytes(&mut self.0);
  }
}

impl fmt::Debug for SecretText {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("[REDACTED]")
  }
}

/// JSON request payload for `POST /api/v1/worker/secret`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerSecretUpsertReq {
  /// Owning non-zero tenant identifier.
  pub tenant_id: u64,
  /// Target worker bundle name.
  pub worker_name: String,
  /// Environment secret key name (`[A-Za-z_][A-Za-z0-9_]*`).
  pub secret_key: String,
  /// Plaintext secret value (encrypted at rest; never logged or echoed back).
  pub secret_value: String,
}

/// JSON success payload returned by `POST /api/v1/worker/secret` (metadata only).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkerSecretUpsertResp {
  /// Always `true` on success.
  pub ok: bool,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Target worker bundle name.
  pub worker_name: String,
  /// Secret key name.
  pub secret_key: String,
  /// Master key version used to seal the ciphertext.
  pub key_ver: u32,
  /// Last update timestamp in Unix milliseconds.
  pub updated_ms: u64,
}

/// JSON request payload for `DELETE /api/v1/worker/secret`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerSecretDeleteReq {
  /// Owning non-zero tenant identifier.
  pub tenant_id: u64,
  /// Target worker bundle name.
  pub worker_name: String,
  /// Secret key name to delete.
  pub secret_key: String,
}

/// JSON success payload returned by `DELETE /api/v1/worker/secret`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkerSecretDeleteResp {
  /// Always `true` on success.
  pub ok: bool,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Target worker bundle name.
  pub worker_name: String,
  /// Deleted secret key name.
  pub secret_key: String,
  /// Whether an existing secret row was deleted.
  pub deleted: bool,
}

/// Metadata-only entry returned by `GET /api/v1/worker/secret` (never plaintext or ciphertext).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkerSecretEntryResp {
  /// Secret key name.
  pub secret_key: String,
  /// Last update timestamp in Unix milliseconds.
  pub updated_ms: u64,
}

/// JSON success payload returned by `GET /api/v1/worker/secret`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkerSecretListResp {
  /// Always `true` on success.
  pub ok: bool,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Target worker bundle name.
  pub worker_name: String,
  /// Metadata entries sorted by `secret_key`.
  pub secret_li: Vec<WorkerSecretEntryResp>,
}

/// Safe diagnostic error returned by cross-core `worker_secret` operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerSecretErr {
  /// HTTP status code (`400`, `401`, `403`, `404`, `500`, or `503`).
  pub status: u16,
  /// Secret-free diagnostic message.
  pub message: String,
}

/// Cross-core command processed by KV-owning `serve_worker_secrets`.
pub enum WorkerSecretCmd {
  /// Envelope-encrypts and writes or rotates one `worker_secret` row.
  Upsert {
    tenant_id: u64,
    worker_name: String,
    secret_key: String,
    secret_value: SecretText,
    now_ms: u64,
    reply: MAsyncTx<mpmc::Ring<Result<WorkerSecretUpsertResp, WorkerSecretErr>>>,
  },
  /// Deletes one `worker_secret` row.
  Delete {
    tenant_id: u64,
    worker_name: String,
    secret_key: String,
    reply: MAsyncTx<mpmc::Ring<Result<WorkerSecretDeleteResp, WorkerSecretErr>>>,
  },
  /// Lists secret key names and `updated_ms` for `(tenant_id, worker_name)`.
  List {
    tenant_id: u64,
    worker_name: String,
    reply: MAsyncTx<mpmc::Ring<Result<WorkerSecretListResp, WorkerSecretErr>>>,
  },
}

impl fmt::Debug for WorkerSecretCmd {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Upsert {
        tenant_id,
        worker_name,
        secret_key,
        ..
      } => f
        .debug_struct("Upsert")
        .field("tenant_id", tenant_id)
        .field("worker_name", worker_name)
        .field("secret_key", secret_key)
        .finish_non_exhaustive(),
      Self::Delete {
        tenant_id,
        worker_name,
        secret_key,
        ..
      } => f
        .debug_struct("Delete")
        .field("tenant_id", tenant_id)
        .field("worker_name", worker_name)
        .field("secret_key", secret_key)
        .finish_non_exhaustive(),
      Self::List {
        tenant_id,
        worker_name,
        ..
      } => f
        .debug_struct("List")
        .field("tenant_id", tenant_id)
        .field("worker_name", worker_name)
        .finish_non_exhaustive(),
    }
  }
}

/// Sender handle held by [`super::http::AdminState`] to forward secret CRUD commands.
pub type WorkerSecretTx = MAsyncTx<mpmc::Ring<WorkerSecretCmd>>;
/// Receiver handle serviced by a KV-owning core holding `TenantPlane` and `WorkerSecretKeyring`.
pub type WorkerSecretRx = MAsyncRx<mpmc::Ring<WorkerSecretCmd>>;

/// Builds the bounded cross-core channel for `/api/v1/worker/secret`.
#[must_use]
pub fn worker_secret_channel() -> (WorkerSecretTx, WorkerSecretRx) {
  mpmc::bounded_async(32)
}
