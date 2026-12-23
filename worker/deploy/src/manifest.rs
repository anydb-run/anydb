//! Versioned worker bundle manifest types, validation, and deterministic ETag calculation.

use anydb_spi_worker::WorkerChunkKind;
use crc32fast::Hasher;
use cron_tick::CronExpr;
use ihash::{HashSet, HashSetExt};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Current on-wire / on-storage bundle manifest schema version.
pub const BUNDLE_SCHEMA_VER: u32 = 1;
/// Default compatibility date when the caller leaves it blank.
pub const DEFAULT_COMPAT_DATE: &str = "2026-01-01";
/// Stored payload marker for uncompressed bytes.
pub const ENCODING_IDENTITY: &str = "identity";
/// Stored payload marker for `lz4_frame` compressed bytes.
pub const ENCODING_LZ4: &str = "lz4";

/// Compact deployment error (`<= 96` bytes).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum DeployErr {
  /// Invalid manifest field, duplicate path/binding, or path traversal.
  #[error("invalid manifest: {0}")]
  InvalidManifest(Box<str>),
  /// Missing chunk payload bytes or size/hash mismatch.
  #[error("chunk mismatch: {0}")]
  ChunkMismatch(Box<str>),
  /// Underlying object store error.
  #[error("object store error: {0}")]
  Obj(Box<str>),
  /// Underlying cron store error.
  #[error("cron store error: {0}")]
  Cron(Box<str>),
  /// JSON serialization, frame decoding, or payload codec error.
  #[error("codec error: {0}")]
  Codec(Box<str>),
}

/// Convenience result alias for worker deployment calls.
pub type DeployResult<T> = Result<T, DeployErr>;

/// Returns the stable manifest string for a chunk media kind.
pub fn chunk_kind_name(kind: WorkerChunkKind) -> &'static str {
  match kind {
    WorkerChunkKind::Esm => "esm",
    WorkerChunkKind::Wasm => "wasm",
    WorkerChunkKind::Text => "text",
    WorkerChunkKind::Data => "data",
    WorkerChunkKind::Json => "json",
  }
}

/// Parses a manifest chunk kind string without guessing from payload bytes.
pub fn parse_chunk_kind(raw: &str) -> Option<WorkerChunkKind> {
  match raw.to_ascii_lowercase().as_str() {
    "esm" => Some(WorkerChunkKind::Esm),
    "wasm" => Some(WorkerChunkKind::Wasm),
    "text" => Some(WorkerChunkKind::Text),
    "data" => Some(WorkerChunkKind::Data),
    "json" => Some(WorkerChunkKind::Json),
    _ => None,
  }
}

/// Returns `true` when a chunk kind is textual and eligible for adaptive compression.
pub fn is_text_chunk(kind: WorkerChunkKind) -> bool {
  matches!(
    kind,
    WorkerChunkKind::Esm | WorkerChunkKind::Text | WorkerChunkKind::Json
  )
}

mod chunk_kind_serde {
  use anydb_spi_worker::WorkerChunkKind;
  use serde::{Deserialize, Deserializer, Serializer, de::Error as _};

  use super::{chunk_kind_name, parse_chunk_kind};

  pub fn serialize<S>(kind: &WorkerChunkKind, serializer: S) -> Result<S::Ok, S::Error>
  where
    S: Serializer,
  {
    serializer.serialize_str(chunk_kind_name(*kind))
  }

  pub fn deserialize<'de, D>(deserializer: D) -> Result<WorkerChunkKind, D::Error>
  where
    D: Deserializer<'de>,
  {
    let raw = String::deserialize(deserializer)?;
    parse_chunk_kind(&raw).ok_or_else(|| {
      D::Error::custom(format!("unknown chunk kind `{raw}`"))
    })
  }
}

fn default_chunk_kind() -> WorkerChunkKind {
  WorkerChunkKind::Data
}

fn default_encoding() -> String {
  String::from(ENCODING_IDENTITY)
}

fn default_compat_date() -> String {
  String::from(DEFAULT_COMPAT_DATE)
}

/// One ESM, Wasm, text, data, or JSON chunk belonging to a deployed bundle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BundleChunk {
  /// Relative path inside the bundle (e.g. `index.js`, `chunks/cert-abc.js`).
  pub path: String,
  /// Explicit media kind declared by the deployer, never guessed from bytes.
  #[serde(default = "default_chunk_kind", with = "chunk_kind_serde")]
  pub kind: WorkerChunkKind,
  /// Logical (decompressed) byte length of the chunk payload.
  pub size: usize,
  /// Lowercase CRC32 hex digest of the logical chunk bytes.
  pub crc32: String,
  /// Storage encoding marker (`identity` or `lz4`).
  #[serde(default = "default_encoding")]
  pub encoding: String,
}

/// In-process D1-style database binding declared by a worker bundle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BundleBinding {
  /// Environment variable name (e.g. `OPS`).
  pub binding: String,
  /// Logical database name inside the tenant namespace.
  pub db_name: String,
  /// Whether this binding is read-only.
  #[serde(default)]
  pub read_only: bool,
}

/// In-process Cloudflare R2-style object storage binding declared by a worker bundle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BucketBundleBinding {
  /// Environment variable name (e.g. `ASSETS` or `CERTS`).
  pub binding: String,
  /// Isolated key prefix inside the tenant object store namespace.
  pub prefix: String,
  /// Whether this binding forbids writes and deletes.
  #[serde(default)]
  pub read_only: bool,
}

/// Immutable bundle manifest written alongside chunks in object storage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BundleManifest {
  /// Schema version (must equal [`BUNDLE_SCHEMA_VER`]).
  pub schema_ver: u32,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Worker bundle name (e.g. `ops`).
  pub name: String,
  /// Entry ESM module path relative to the bundle root (e.g. `index.js`).
  pub entry: String,
  /// All chunks contained in this bundle.
  pub chunk_li: Vec<BundleChunk>,
  /// In-process database bindings injected into `env.<BINDING>`.
  #[serde(default)]
  pub binding_li: Vec<BundleBinding>,
  /// In-process R2-style object storage bindings injected into `env.<BUCKET>`.
  #[serde(default)]
  pub bucket_li: Vec<BucketBundleBinding>,
  /// Cron schedules reconciled on deploy targeting `worker:///{name}/__scheduled`.
  #[serde(default)]
  pub cron_li: Vec<String>,
  /// Cloudflare compatibility date forwarded into [`anydb_spi_worker::WorkerBundle`].
  #[serde(default = "default_compat_date")]
  pub compat_date: String,
  /// Enabled Cloudflare compatibility flags forwarded into [`anydb_spi_worker::WorkerBundle`].
  #[serde(default)]
  pub compat_flag_li: Vec<String>,
  /// Deterministic content-addressed ETag computed over sorted chunks and metadata.
  #[serde(default)]
  pub etag: String,
}

impl BundleManifest {
  /// Validates manifest invariants and rejects traversal, duplicates, and invalid cron expressions.
  pub fn validate(&self) -> DeployResult<()> {
    if self.schema_ver != BUNDLE_SCHEMA_VER {
      return Err(DeployErr::InvalidManifest(
        format!("unsupported schema_ver {}", self.schema_ver).into(),
      ));
    }
    validate_rel_path(&self.name, "name")?;
    validate_rel_path(&self.entry, "entry")?;
    if self.chunk_li.is_empty() {
      return Err(DeployErr::InvalidManifest(Box::from("chunk_li is empty")));
    }

    let mut seen_chunk = HashSet::new();
    let mut has_entry = false;
    for chunk in &self.chunk_li {
      validate_rel_path(&chunk.path, "chunk path")?;
      if !seen_chunk.insert(chunk.path.as_str()) {
        return Err(DeployErr::InvalidManifest(
          format!("duplicate chunk `{}`", chunk.path).into(),
        ));
      }
      if !matches!(
        chunk.encoding.as_str(),
        "" | ENCODING_IDENTITY | ENCODING_LZ4
      ) {
        return Err(DeployErr::InvalidManifest(
          format!("unknown encoding `{}`", chunk.encoding).into(),
        ));
      }
      if chunk.encoding == ENCODING_LZ4 && !is_text_chunk(chunk.kind) {
        return Err(DeployErr::InvalidManifest(
          format!("binary chunk `{}` cannot use lz4 encoding", chunk.path).into(),
        ));
      }
      if chunk.path == self.entry {
        has_entry = true;
      }
    }
    if !has_entry {
      return Err(DeployErr::InvalidManifest(
        format!("entry `{}` missing from chunk_li", self.entry).into(),
      ));
    }

    let mut seen_bind = HashSet::new();
    for bind in &self.binding_li {
      if bind.binding.trim().is_empty() || bind.db_name.trim().is_empty() {
        return Err(DeployErr::InvalidManifest(Box::from(
          "empty binding or db_name",
        )));
      }
      if !seen_bind.insert(bind.binding.as_str()) {
        return Err(DeployErr::InvalidManifest(
          format!("duplicate binding `{}`", bind.binding).into(),
        ));
      }
    }

    for bucket in &self.bucket_li {
      if bucket.binding.trim().is_empty() {
        return Err(DeployErr::InvalidManifest(Box::from(
          "empty bucket binding name",
        )));
      }
      validate_rel_path(&bucket.prefix, "bucket prefix")?;
      if !seen_bind.insert(bucket.binding.as_str()) {
        return Err(DeployErr::InvalidManifest(
          format!("duplicate binding `{}`", bucket.binding).into(),
        ));
      }
    }

    for expr in &self.cron_li {
      CronExpr::parse(expr)
        .map_err(|e| DeployErr::InvalidManifest(format!("bad cron `{expr}`: {e}").into()))?;
    }
    Ok(())
  }

  /// Computes a deterministic hex ETag over sorted chunks, bindings, compat metadata, and crons.
  pub fn compute_etag(&self) -> String {
    let mut h = Hasher::new();
    h.update(&self.schema_ver.to_le_bytes());
    h.update(self.name.as_bytes());
    h.update(&[0]);
    h.update(self.entry.as_bytes());
    h.update(&[0]);
    h.update(self.compat_date.as_bytes());
    h.update(&[0]);
    let mut flags: Vec<&str> = self.compat_flag_li.iter().map(String::as_str).collect();
    flags.sort_unstable();
    for flag in flags {
      h.update(flag.as_bytes());
      h.update(&[0]);
    }

    let mut chunks: Vec<&BundleChunk> = self.chunk_li.iter().collect();
    chunks.sort_by(|a, b| a.path.cmp(&b.path));
    for c in chunks {
      h.update(c.path.as_bytes());
      h.update(&[0]);
      h.update(chunk_kind_name(c.kind).as_bytes());
      h.update(&[0]);
      h.update(&(c.size as u64).to_le_bytes());
      h.update(c.crc32.as_bytes());
      h.update(&[0]);
      h.update(c.encoding.as_bytes());
      h.update(&[0]);
    }

    let mut binds: Vec<&BundleBinding> = self.binding_li.iter().collect();
    binds.sort_by(|a, b| a.binding.cmp(&b.binding));
    for b in binds {
      h.update(b.binding.as_bytes());
      h.update(&[0]);
      h.update(b.db_name.as_bytes());
      h.update(&[u8::from(b.read_only)]);
    }

    let mut buckets: Vec<&BucketBundleBinding> = self.bucket_li.iter().collect();
    buckets.sort_by(|a, b| a.binding.cmp(&b.binding));
    for bk in buckets {
      h.update(bk.binding.as_bytes());
      h.update(&[0]);
      h.update(bk.prefix.as_bytes());
      h.update(&[u8::from(bk.read_only)]);
    }

    let mut crons: Vec<&str> = self.cron_li.iter().map(String::as_str).collect();
    crons.sort_unstable();
    for cr in crons {
      h.update(cr.as_bytes());
      h.update(&[0]);
    }

    format!("{:08x}", h.finalize())
  }
}

/// Computes lowercase hex CRC32 checksum for chunk verification.
pub fn chunk_crc32_hex(data: &[u8]) -> String {
  let mut h = Hasher::new();
  h.update(data);
  format!("{:08x}", h.finalize())
}

fn validate_rel_path(raw: &str, label: &str) -> DeployResult<()> {
  if raw.is_empty() || raw.starts_with('/') || raw.ends_with('/') {
    return Err(DeployErr::InvalidManifest(
      format!("invalid {label} `{raw}`").into(),
    ));
  }
  for seg in raw.split('/') {
    if seg.is_empty()
      || seg == "."
      || seg == ".."
      || seg.bytes().any(|b| b < 0x20 || b == 0x7f || b == b'\\')
    {
      return Err(DeployErr::InvalidManifest(
        format!("invalid segment in {label} `{raw}`").into(),
      ));
    }
  }
  Ok(())
}

/// Validates a manifest version pin and rejects `latest`.
pub fn validate_version(version: &str) -> DeployResult<()> {
  if version.is_empty()
    || version.eq_ignore_ascii_case("latest")
    || version.contains('/')
    || version == "."
    || version == ".."
    || version.bytes().any(|b| b < 0x20 || b == 0x7f || b == b'\\')
  {
    return Err(DeployErr::InvalidManifest(
      format!("invalid immutable version `{version}`").into(),
    ));
  }
  Ok(())
}
