//! Binary versioned worker bundle manifest types, validation, and SHA-256 ETag calculation.

use anydb_spi_type::TenantId;
use anydb_spi_worker::{
  BucketBindingSpec, DbBindingSpec, EmailBindingSpec, MagicFrameErr, ValkeyBindingSpec,
  WorkerBindingSpec, WorkerChunkKind, WorkerErr, decode_magic_frame, encode_magic_frame,
  validate_binding_specs, validate_rel_key,
};
use byte_b64::Error as B64Err;
use crc32c_simd::crc32c;
use cron_tick::CronExpr;
use crypto_base::Sha256Hasher;
use ihash::{HashSet, HashSetExt};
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
pub struct BucketBundleBinding {
  /// Environment variable name (e.g. `ASSETS` or `CERTS`).
  pub binding: String,
  /// Isolated key prefix inside the tenant object store namespace.
  pub prefix: String,
  /// Whether this binding forbids writes and deletes.
  pub read_only: bool,
}

/// Environment variable entry declared by a worker bundle.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct BundleEnvVar {
  /// Environment variable name (e.g. `CERT_CONFIG`).
  pub key: String,
  /// Environment variable value persisted in the bundle manifest.
  pub value: String,
}

/// In-process outbound email binding declared by a worker bundle.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct EmailBundleBinding {
  /// Environment variable name (e.g. `EMAIL` or `SEND_EMAIL`).
  pub binding: String,
  /// Allowed sender domains; empty denies every sender.
  pub allow_domain_li: Vec<String>,
  /// Maximum outbound messages accepted per invocation.
  pub max_send_per_call: u32,
}

/// In-process Valkey binding declared by a worker bundle.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct ValkeyBundleBinding {
  /// Environment variable name (e.g. `VALKEY` or `CACHE`).
  pub binding: String,
  /// Logical database index (`0..16`).
  pub db: u64,
  /// Mandatory key prefix enforced on every command (empty allows all keys).
  pub prefix: String,
  /// Whether mutations are rejected.
  pub read_only: bool,
  /// Whether Lua scripting (`EVAL`, `EVALSHA`, `SCRIPT`) is permitted.
  pub allow_script: bool,
}

const MAX_SECRET_KEY_LEN: usize = 128;

/// Returns `true` when `raw` is a valid worker secret environment key (`[A-Za-z_][A-Za-z0-9_]*`, `<= 128` bytes).
pub fn is_valid_secret_key(raw: &str) -> bool {
  if raw.is_empty() || raw.len() > MAX_SECRET_KEY_LEN {
    return false;
  }
  let mut bytes = raw.bytes();
  let Some(first) = bytes.next() else {
    return false;
  };
  if !(first.is_ascii_alphabetic() || first == b'_') {
    return false;
  }
  bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Immutable bundle manifest persisted as a versioned binary frame in object storage.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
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
  /// Environment variables injected into `env.<KEY>`.
  pub env_var_li: Vec<BundleEnvVar>,
  /// Email bindings injected into `env.<EMAIL>`.
  pub email_li: Vec<EmailBundleBinding>,
  /// Secret variable key names resolved from encrypted `worker_secret` rows at runtime
  /// (key names only; values and ciphertexts are never persisted in manifests).
  pub secret_key_li: Vec<String>,
  /// In-process Valkey bindings injected into `env.<VALKEY>`.
  pub valkey_binding_li: Vec<ValkeyBundleBinding>,
}

impl BundleManifest {
  /// Encodes this manifest with its fixed magic and version frame prefix.
  pub fn encode_frame(&self) -> Vec<u8> {
    encode_frame(MANIFEST_MAGIC_VER, self)
  }

  /// Decodes a framed binary manifest, rejecting missing headers, truncated payloads, zero ETags,
  /// and tampered content digests.
  pub fn decode_frame(raw: &[u8]) -> DeployResult<Self> {
    let manifest: Self = decode_frame(MANIFEST_MAGIC_VER, "manifest", raw)?;
    if manifest.etag == [0_u8; 32] {
      return Err(DeployErr::InvalidManifest(Box::from("empty manifest etag")));
    }
    if manifest.etag != manifest.compute_etag() {
      return Err(DeployErr::InvalidManifest(Box::from(
        "manifest etag digest mismatch",
      )));
    }
    Ok(manifest)
  }

  /// Encodes `self.etag` as a canonical 43-character URL-safe Base64 path token.
  pub fn etag_str(&self) -> String {
    encode_etag(&self.etag)
  }

  /// Projects all protocol-specific manifest bindings into unified [`WorkerBindingSpec`] values.
  pub fn to_worker_bindings(&self, tenant_id: TenantId) -> DeployResult<Vec<WorkerBindingSpec>> {
    for bucket in &self.bucket_li {
      validate_rel_path(&bucket.prefix, "bucket prefix")?;
    }
    let db_iter = self.binding_li.iter().map(|bind| {
      WorkerBindingSpec::Sql(DbBindingSpec {
        binding: Box::from(bind.binding.as_str()),
        tenant_id,
        db_name: Box::from(bind.db_name.as_str()),
        read_only: bind.read_only,
      })
    });
    let bucket_iter = self.bucket_li.iter().map(|bucket| {
      WorkerBindingSpec::Bucket(BucketBindingSpec {
        binding: Box::from(bucket.binding.as_str()),
        tenant_id,
        prefix: Box::from(bucket.prefix.as_str()),
        read_only: bucket.read_only,
        jurisdiction: Default::default(),
        location_hint: Default::default(),
        default_consistency: Default::default(),
      })
    });
    let email_iter = self.email_li.iter().map(|email| WorkerBindingSpec::Email {
      tenant_id,
      spec: EmailBindingSpec {
        binding: Box::from(email.binding.as_str()),
        allow_domain_li: email
          .allow_domain_li
          .iter()
          .map(|dom| Box::from(dom.as_str()))
          .collect(),
        max_send_per_call: email.max_send_per_call,
      },
    });
    let valkey_iter = self.valkey_binding_li.iter().map(|vk| {
      WorkerBindingSpec::Valkey(ValkeyBindingSpec {
        binding: Box::from(vk.binding.as_str()),
        tenant_id,
        db: vk.db,
        prefix: Box::from(vk.prefix.as_str()),
        read_only: vk.read_only,
        allow_script: vk.allow_script,
      })
    });
    Ok(
      db_iter
        .chain(bucket_iter)
        .chain(email_iter)
        .chain(valkey_iter)
        .collect(),
    )
  }

  /// Validates manifest invariants and rejects traversal, duplicates, and invalid cron expressions.
  pub fn validate(&self) -> DeployResult<()> {
    let tenant_id = TenantId::new(self.tenant_id)
      .ok_or_else(|| DeployErr::InvalidManifest(Box::from("zero tenant_id")))?;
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

    let binding_specs = self.to_worker_bindings(tenant_id)?;
    for spec in &binding_specs {
      match spec {
        WorkerBindingSpec::Sql(s) => {
          reject_nul(&s.binding, "invalid binding name")?;
          reject_nul(&s.db_name, "invalid db_name")?;
        }
        WorkerBindingSpec::Bucket(b) => {
          reject_nul(&b.binding, "invalid binding name")?;
          reject_nul(&b.prefix, "invalid bucket prefix")?;
        }
        WorkerBindingSpec::Email { spec: e, .. } => {
          reject_nul(&e.binding, "invalid binding name")?;
          for dom in &e.allow_domain_li {
            reject_nul(dom, "invalid email domain")?;
          }
        }
        WorkerBindingSpec::Valkey(v) => {
          reject_nul(&v.binding, "invalid binding name")?;
          reject_nul(&v.prefix, "invalid valkey prefix")?;
        }
      }
    }
    validate_binding_specs(tenant_id, &binding_specs).map_err(|err| match err {
      WorkerErr::Bundle(msg) => DeployErr::InvalidManifest(msg),
      other => DeployErr::InvalidManifest(other.to_string().into()),
    })?;
    let seen_bind: HashSet<&str> = binding_specs
      .iter()
      .map(WorkerBindingSpec::binding)
      .collect();

    reject_nul(&self.compat_date, "invalid compat_date")?;
    for flag in &self.compat_flag_li {
      reject_nul(flag, "invalid compat_flag")?;
    }

    let mut seen_env = HashSet::new();
    for env in &self.env_var_li {
      let key = env.key.trim();
      if key.is_empty() || key != env.key || key.contains('\0') {
        return Err(DeployErr::InvalidManifest(Box::from("empty env_var key")));
      }
      if env.value.contains('\0') {
        // Never echo env values in diagnostics.
        return Err(DeployErr::InvalidManifest(Box::from(
          "invalid NUL byte in env_var value",
        )));
      }
      if !seen_env.insert(key) {
        return Err(DeployErr::InvalidManifest(
          format!("duplicate env_var `{key}`").into(),
        ));
      }
    }

    let mut seen_secret = HashSet::new();
    for raw_key in &self.secret_key_li {
      if !is_valid_secret_key(raw_key) {
        // Never echo invalid entries that may contain `KEY=plaintext` secret material.
        return Err(DeployErr::InvalidManifest(Box::from(
          "invalid secret_key_li entry",
        )));
      }
      let key = raw_key.as_str();
      if !seen_secret.insert(key) {
        return Err(DeployErr::InvalidManifest(
          format!("duplicate secret_key `{key}`").into(),
        ));
      }
      if seen_env.contains(key) {
        return Err(DeployErr::InvalidManifest(
          format!("secret_key `{key}` cannot be declared in env_var_li").into(),
        ));
      }
      if seen_bind.contains(key) {
        return Err(DeployErr::InvalidManifest(
          format!("duplicate binding `{key}`").into(),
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
    let mut h = Sha256Hasher::new();
    h.update(BUNDLE_ETAG_DOMAIN);
    h.update(&self.tenant_id.to_le_bytes());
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
      h.update(&[c.kind as u8]);
      h.update(&c.size.to_le_bytes());
      h.update(&c.crc32.to_le_bytes());
      h.update(&[c.encoding as u8]);
    }

    let mut binds: Vec<&BundleBinding> = self.binding_li.iter().collect();
    binds.sort_by(|a, b| a.binding.cmp(&b.binding));
    hash_len(&mut h, binds.len());
    for b in binds {
      hash_len_bytes(&mut h, b.binding.as_bytes());
      hash_len_bytes(&mut h, b.db_name.as_bytes());
      h.update(&[u8::from(b.read_only)]);
    }

    let mut buckets: Vec<&BucketBundleBinding> = self.bucket_li.iter().collect();
    buckets.sort_by(|a, b| a.binding.cmp(&b.binding));
    hash_len(&mut h, buckets.len());
    for bk in buckets {
      hash_len_bytes(&mut h, bk.binding.as_bytes());
      hash_len_bytes(&mut h, bk.prefix.as_bytes());
      h.update(&[u8::from(bk.read_only)]);
    }

    let mut crons: Vec<&str> = self.cron_li.iter().map(String::as_str).collect();
    crons.sort_unstable();
    hash_len(&mut h, crons.len());
    for cr in crons {
      hash_len_bytes(&mut h, cr.as_bytes());
    }

    let mut envs: Vec<&BundleEnvVar> = self.env_var_li.iter().collect();
    envs.sort_by(|a, b| a.key.cmp(&b.key).then_with(|| a.value.cmp(&b.value)));
    hash_len(&mut h, envs.len());
    for ev in envs {
      hash_len_bytes(&mut h, ev.key.as_bytes());
      hash_len_bytes(&mut h, ev.value.as_bytes());
    }

    let mut emails: Vec<&EmailBundleBinding> = self.email_li.iter().collect();
    emails.sort_by(|a, b| a.binding.cmp(&b.binding));
    hash_len(&mut h, emails.len());
    for em in emails {
      hash_len_bytes(&mut h, em.binding.as_bytes());
      let mut domains: Vec<&str> = em.allow_domain_li.iter().map(String::as_str).collect();
      domains.sort_unstable();
      hash_len(&mut h, domains.len());
      for dom in domains {
        hash_len_bytes(&mut h, dom.as_bytes());
      }
      h.update(&em.max_send_per_call.to_le_bytes());
    }

    let mut secrets: Vec<&str> = self.secret_key_li.iter().map(String::as_str).collect();
    secrets.sort_unstable();
    hash_len(&mut h, secrets.len());
    for key in secrets {
      hash_len_bytes(&mut h, key.as_bytes());
    }

    let mut vks: Vec<&ValkeyBundleBinding> = self.valkey_binding_li.iter().collect();
    vks.sort_by(|a, b| a.binding.cmp(&b.binding));
    hash_len(&mut h, vks.len());
    for vk in vks {
      hash_len_bytes(&mut h, vk.binding.as_bytes());
      h.update(&vk.db.to_le_bytes());
      hash_len_bytes(&mut h, vk.prefix.as_bytes());
      h.update(&[u8::from(vk.read_only), u8::from(vk.allow_script)]);
    }

    h.finalize()
  }
}

fn hash_len(h: &mut Sha256Hasher, len: usize) {
  let mut len_u64 = u64::MAX;
  if let Ok(v) = u64::try_from(len) {
    len_u64 = v;
  }
  h.update(&len_u64.to_le_bytes());
}

fn hash_len_bytes(h: &mut Sha256Hasher, bytes: &[u8]) {
  hash_len(h, bytes.len());
  h.update(bytes);
}

/// Computes the SIMD CRC32C checksum for chunk verification.
pub fn chunk_crc32(data: &[u8]) -> u32 {
  crc32c(data)
}

/// Encodes a 32-byte digest into a canonical 43-character URL-safe Base64 path token without padding.
pub fn encode_etag(etag: &[u8; 32]) -> String {
  byte_b64::encode_url(etag)
}

/// Decodes a canonical 43-character URL-safe Base64 path token into a 32-byte digest.
pub fn decode_etag(raw: &str) -> DeployResult<[u8; 32]> {
  byte_b64::decode_url_array::<32>(raw.as_bytes()).map_err(|err| match err {
    B64Err::NonZeroTrailingBits => {
      DeployErr::InvalidManifest(format!("non-canonical version padding in `{raw}`").into())
    }
    _ => DeployErr::InvalidManifest(format!("invalid immutable version `{raw}`").into()),
  })
}

/// Validates a manifest version pin as a canonical URL-safe SHA-256 token.
pub fn validate_version(version: &str) -> DeployResult<()> {
  let _ = decode_etag(version)?;
  Ok(())
}

pub(crate) fn encode_frame<T: icode::Encode>(magic_ver: [u8; 4], value: &T) -> Vec<u8> {
  encode_magic_frame(magic_ver, value)
}

pub(crate) fn decode_frame<'a, T: icode::Decode<'a>>(
  magic_ver: [u8; 4],
  label: &str,
  raw: &'a [u8],
) -> DeployResult<T> {
  decode_magic_frame(magic_ver, raw).map_err(|err| match err {
    MagicFrameErr::BadHeader => {
      DeployErr::Codec(format!("invalid {label} magic or version header").into())
    }
    MagicFrameErr::Decode(err) => DeployErr::Codec(format!("{label} decode failed: {err}").into()),
  })
}

fn reject_nul(raw: &str, msg: &'static str) -> DeployResult<()> {
  if raw.contains('\0') {
    return Err(DeployErr::InvalidManifest(Box::from(msg)));
  }
  Ok(())
}

fn validate_rel_path(raw: &str, label: &str) -> DeployResult<()> {
  if validate_rel_key(raw).is_err() {
    return Err(DeployErr::InvalidManifest(
      format!("invalid {label} `{raw}`").into(),
    ));
  }
  Ok(())
}
