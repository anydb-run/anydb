//! Binary versioned worker bundle manifest types, validation, and SHA-256 ETag calculation.

use anydb_spi_worker::WorkerChunkKind;
use crc32c_simd::crc32c;
use cron_tick::CronExpr;
use ihash::{HashSet, HashSetExt};
use sha2::{Digest as _, Sha256};
use thiserror::Error;

/// Default compatibility date when the caller leaves it blank.
pub const DEFAULT_COMPAT_DATE: &str = "2026-01-01";
/// Fixed 4-byte magic + format version header for persisted manifests.
pub const MANIFEST_MAGIC_VER: [u8; 4] = *b"AWM\x01";
/// Fixed 4-byte magic + format version header for persisted current pointers.
pub const POINTER_MAGIC_VER: [u8; 4] = *b"AWP\x01";
/// Fixed 4-byte magic + format version header for persisted deploy jobs.
pub const JOB_MAGIC_VER: [u8; 4] = *b"AWJ\x01";

const BUNDLE_ETAG_DOMAIN: &[u8] = b"anydb.worker.bundle.manifest.v1";
const URL_B64_ALPHABET: &[u8; 64] =
  b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
const ETAG_STR_LEN: usize = 43;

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
  /// Binary frame decoding or payload codec error.
  #[error("codec error: {0}")]
  Codec(Box<str>),
}

/// Convenience result alias for worker deployment calls.
pub type DeployResult<T> = Result<T, DeployErr>;

/// Explicit media kind for one module chunk stored as a single byte.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub enum ChunkKind {
  /// ES module JavaScript source.
  Esm = 0,
  /// Compiled WebAssembly binary module.
  Wasm = 1,
  /// Raw UTF-8 text asset imported as a module.
  Text = 2,
  /// Raw binary asset imported as a module.
  #[default]
  Data = 3,
  /// JSON data module.
  Json = 4,
}

impl From<WorkerChunkKind> for ChunkKind {
  fn from(kind: WorkerChunkKind) -> Self {
    match kind {
      WorkerChunkKind::Esm => Self::Esm,
      WorkerChunkKind::Wasm => Self::Wasm,
      WorkerChunkKind::Text => Self::Text,
      WorkerChunkKind::Data => Self::Data,
      WorkerChunkKind::Json => Self::Json,
    }
  }
}

impl From<ChunkKind> for WorkerChunkKind {
  fn from(kind: ChunkKind) -> Self {
    match kind {
      ChunkKind::Esm => Self::Esm,
      ChunkKind::Wasm => Self::Wasm,
      ChunkKind::Text => Self::Text,
      ChunkKind::Data => Self::Data,
      ChunkKind::Json => Self::Json,
    }
  }
}

/// Single-byte storage encoding marker for a chunk payload.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub enum ChunkEncoding {
  /// Raw uncompressed bytes.
  #[default]
  Identity = 0,
  /// Compressed `tier_codec` CRC32C LZ4 frame.
  Lz4 = 1,
}

/// Returns the stable label for a chunk media kind.
pub fn chunk_kind_name(kind: impl Into<ChunkKind>) -> &'static str {
  match kind.into() {
    ChunkKind::Esm => "esm",
    ChunkKind::Wasm => "wasm",
    ChunkKind::Text => "text",
    ChunkKind::Data => "data",
    ChunkKind::Json => "json",
  }
}

/// Parses a chunk media kind name without guessing from payload bytes.
pub fn parse_chunk_kind(raw: &str) -> Option<ChunkKind> {
  match raw.to_ascii_lowercase().as_str() {
    "esm" => Some(ChunkKind::Esm),
    "wasm" => Some(ChunkKind::Wasm),
    "text" => Some(ChunkKind::Text),
    "data" => Some(ChunkKind::Data),
    "json" => Some(ChunkKind::Json),
    _ => None,
  }
}

/// Parses a chunk encoding marker name.
pub fn parse_chunk_encoding(raw: &str) -> Option<ChunkEncoding> {
  match raw.to_ascii_lowercase().as_str() {
    "" | "identity" => Some(ChunkEncoding::Identity),
    "lz4" => Some(ChunkEncoding::Lz4),
    _ => None,
  }
}

/// Returns `true` when a chunk kind is textual and eligible for adaptive compression.
pub fn is_text_chunk(kind: impl Into<ChunkKind>) -> bool {
  matches!(
    kind.into(),
    ChunkKind::Esm | ChunkKind::Text | ChunkKind::Json
  )
}

/// One ESM, Wasm, text, data, or JSON chunk belonging to a deployed bundle.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct BundleChunk {
  /// Relative path inside the bundle (e.g. `index.js`, `chunks/cert-abc.js`).
  pub path: String,
  /// Explicit media kind declared by the deployer, never guessed from bytes.
  pub kind: ChunkKind,
  /// Logical (decompressed) byte length of the chunk payload.
  pub size: u64,
  /// CRC32C checksum of the logical chunk bytes.
  pub crc32: u32,
  /// Single-byte storage encoding (`Identity` or `Lz4`).
  pub encoding: ChunkEncoding,
}

/// In-process D1-style database binding declared by a worker bundle.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct BundleBinding {
  /// Environment variable name (e.g. `OPS`).
  pub binding: String,
  /// Logical database name inside the tenant namespace.
  pub db_name: String,
  /// Whether this binding is read-only.
  pub read_only: bool,
}

/// In-process Cloudflare R2-style object storage binding declared by a worker bundle.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct BucketBundleBinding {
  /// Environment variable name (e.g. `ASSETS` or `CERTS`).
  pub binding: String,
  /// Isolated key prefix inside the tenant object store namespace.
  pub prefix: String,
  /// Whether this binding forbids writes and deletes.
  pub read_only: bool,
}

/// Immutable bundle manifest persisted as a versioned binary frame in object storage.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct BundleManifest {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Worker bundle name (e.g. `ops`).
  pub name: String,
  /// Entry ESM module path relative to the bundle root (e.g. `index.js`).
  pub entry: String,
  /// All chunks contained in this bundle.
  pub chunk_li: Vec<BundleChunk>,
  /// In-process database bindings injected into `env.<BINDING>`.
  pub binding_li: Vec<BundleBinding>,
  /// In-process R2-style object storage bindings injected into `env.<BUCKET>`.
  pub bucket_li: Vec<BucketBundleBinding>,
  /// Cron schedules reconciled on deploy targeting `worker:///{name}/__scheduled`.
  pub cron_li: Vec<String>,
  /// Cloudflare compatibility date forwarded into [`anydb_spi_worker::WorkerBundle`].
  pub compat_date: String,
  /// Enabled Cloudflare compatibility flags forwarded into [`anydb_spi_worker::WorkerBundle`].
  pub compat_flag_li: Vec<String>,
  /// Deterministic 256-bit SHA-256 content-addressed digest over tenant, chunks, and metadata.
  pub etag: [u8; 32],
}

impl BundleManifest {
  /// Encodes this manifest with its fixed magic and version frame prefix.
  pub fn encode_frame(&self) -> Vec<u8> {
    encode_frame(MANIFEST_MAGIC_VER, self)
  }

  /// Decodes a framed binary manifest, rejecting missing or mismatched magic/version headers.
  pub fn decode_frame(raw: &[u8]) -> DeployResult<Self> {
    decode_frame(MANIFEST_MAGIC_VER, "manifest", raw)
  }

  /// Encodes `self.etag` as a canonical 43-character URL-safe Base64 path token.
  pub fn etag_str(&self) -> String {
    encode_etag(&self.etag)
  }

  /// Validates manifest invariants and rejects traversal, duplicates, and invalid cron expressions.
  pub fn validate(&self) -> DeployResult<()> {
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
      if chunk.encoding == ChunkEncoding::Lz4 && !is_text_chunk(chunk.kind) {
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

  /// Computes a deterministic 256-bit SHA-256 ETag over tenant, sorted chunks, bindings, compat metadata, and crons.
  pub fn compute_etag(&self) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(BUNDLE_ETAG_DOMAIN);
    h.update(self.tenant_id.to_le_bytes());
    hash_len_bytes(&mut h, self.name.as_bytes());
    hash_len_bytes(&mut h, self.entry.as_bytes());
    hash_len_bytes(&mut h, self.compat_date.as_bytes());

    let mut flags: Vec<&str> = self.compat_flag_li.iter().map(String::as_str).collect();
    flags.sort_unstable();
    hash_len(&mut h, flags.len());
    for flag in flags {
      hash_len_bytes(&mut h, flag.as_bytes());
    }

    let mut chunks: Vec<&BundleChunk> = self.chunk_li.iter().collect();
    chunks.sort_by(|a, b| a.path.cmp(&b.path));
    hash_len(&mut h, chunks.len());
    for c in chunks {
      hash_len_bytes(&mut h, c.path.as_bytes());
      h.update([c.kind as u8]);
      h.update(c.size.to_le_bytes());
      h.update(c.crc32.to_le_bytes());
      h.update([c.encoding as u8]);
    }

    let mut binds: Vec<&BundleBinding> = self.binding_li.iter().collect();
    binds.sort_by(|a, b| a.binding.cmp(&b.binding));
    hash_len(&mut h, binds.len());
    for b in binds {
      hash_len_bytes(&mut h, b.binding.as_bytes());
      hash_len_bytes(&mut h, b.db_name.as_bytes());
      h.update([u8::from(b.read_only)]);
    }

    let mut buckets: Vec<&BucketBundleBinding> = self.bucket_li.iter().collect();
    buckets.sort_by(|a, b| a.binding.cmp(&b.binding));
    hash_len(&mut h, buckets.len());
    for bk in buckets {
      hash_len_bytes(&mut h, bk.binding.as_bytes());
      hash_len_bytes(&mut h, bk.prefix.as_bytes());
      h.update([u8::from(bk.read_only)]);
    }

    let mut crons: Vec<&str> = self.cron_li.iter().map(String::as_str).collect();
    crons.sort_unstable();
    hash_len(&mut h, crons.len());
    for cr in crons {
      hash_len_bytes(&mut h, cr.as_bytes());
    }

    h.finalize().into()
  }
}

fn hash_len(h: &mut Sha256, len: usize) {
  h.update((len as u64).to_le_bytes());
}

fn hash_len_bytes(h: &mut Sha256, bytes: &[u8]) {
  hash_len(h, bytes.len());
  h.update(bytes);
}

/// Computes the SIMD CRC32C checksum for chunk verification.
pub fn chunk_crc32(data: &[u8]) -> u32 {
  crc32c(data)
}

/// Encodes a 32-byte digest into a canonical 43-character URL-safe Base64 path token without padding.
pub fn encode_etag(etag: &[u8; 32]) -> String {
  let mut out = String::with_capacity(ETAG_STR_LEN);
  let mut idx = 0;
  while idx + 3 <= etag.len() {
    let n =
      (u32::from(etag[idx]) << 16) | (u32::from(etag[idx + 1]) << 8) | u32::from(etag[idx + 2]);
    out.push(URL_B64_ALPHABET[((n >> 18) & 0x3f) as usize] as char);
    out.push(URL_B64_ALPHABET[((n >> 12) & 0x3f) as usize] as char);
    out.push(URL_B64_ALPHABET[((n >> 6) & 0x3f) as usize] as char);
    out.push(URL_B64_ALPHABET[(n & 0x3f) as usize] as char);
    idx += 3;
  }
  let n = (u32::from(etag[30]) << 8) | u32::from(etag[31]);
  out.push(URL_B64_ALPHABET[((n >> 10) & 0x3f) as usize] as char);
  out.push(URL_B64_ALPHABET[((n >> 4) & 0x3f) as usize] as char);
  out.push(URL_B64_ALPHABET[((n << 2) & 0x3f) as usize] as char);
  out
}

/// Decodes a canonical 43-character URL-safe Base64 path token into a 32-byte digest.
pub fn decode_etag(raw: &str) -> DeployResult<[u8; 32]> {
  let bytes = raw.as_bytes();
  if bytes.len() != ETAG_STR_LEN {
    return Err(DeployErr::InvalidManifest(
      format!("invalid immutable version `{raw}`").into(),
    ));
  }
  let mut out = [0_u8; 32];
  let mut in_idx = 0;
  let mut out_idx = 0;
  while out_idx + 3 <= 32 {
    let a = decode_url_b64_char(bytes[in_idx], raw)?;
    let b = decode_url_b64_char(bytes[in_idx + 1], raw)?;
    let c = decode_url_b64_char(bytes[in_idx + 2], raw)?;
    let d = decode_url_b64_char(bytes[in_idx + 3], raw)?;
    let n = (u32::from(a) << 18) | (u32::from(b) << 12) | (u32::from(c) << 6) | u32::from(d);
    out[out_idx] = (n >> 16) as u8;
    out[out_idx + 1] = (n >> 8) as u8;
    out[out_idx + 2] = n as u8;
    in_idx += 4;
    out_idx += 3;
  }
  let a = decode_url_b64_char(bytes[in_idx], raw)?;
  let b = decode_url_b64_char(bytes[in_idx + 1], raw)?;
  let c = decode_url_b64_char(bytes[in_idx + 2], raw)?;
  if (c & 0x03) != 0 {
    return Err(DeployErr::InvalidManifest(
      format!("non-canonical version padding in `{raw}`").into(),
    ));
  }
  let tail = (u32::from(a) << 10) | (u32::from(b) << 4) | (u32::from(c) >> 2);
  out[30] = (tail >> 8) as u8;
  out[31] = tail as u8;
  Ok(out)
}

fn decode_url_b64_char(byte: u8, raw: &str) -> DeployResult<u8> {
  match byte {
    b'A'..=b'Z' => Ok(byte - b'A'),
    b'a'..=b'z' => Ok(byte - b'a' + 26),
    b'0'..=b'9' => Ok(byte - b'0' + 52),
    b'-' => Ok(62),
    b'_' => Ok(63),
    _ => Err(DeployErr::InvalidManifest(
      format!("invalid immutable version `{raw}`").into(),
    )),
  }
}

/// Validates a manifest version pin as a canonical URL-safe SHA-256 token.
pub fn validate_version(version: &str) -> DeployResult<()> {
  let _ = decode_etag(version)?;
  Ok(())
}

pub(crate) fn encode_frame<T: icode::Encode>(magic_ver: [u8; 4], value: &T) -> Vec<u8> {
  let body = icode::encode(value);
  let mut buf = Vec::with_capacity(magic_ver.len().saturating_add(body.len()));
  buf.extend_from_slice(&magic_ver);
  buf.extend_from_slice(&body);
  buf
}

pub(crate) fn decode_frame<'a, T: icode::Decode<'a>>(
  magic_ver: [u8; 4],
  label: &str,
  raw: &'a [u8],
) -> DeployResult<T> {
  let Some(body) = raw.strip_prefix(&magic_ver) else {
    return Err(DeployErr::Codec(
      format!("invalid {label} magic or version header").into(),
    ));
  };
  icode::decode(body)
    .map_err(|err| DeployErr::Codec(format!("{label} decode failed: {err}").into()))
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
