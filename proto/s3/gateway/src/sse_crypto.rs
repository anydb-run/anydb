//! SSE-C, SSE-S3, and SSE-KMS CENV v2 envelope wrapping (`AES-KWP` 40B), tenant KEK rotation,
//! version/key-bound AADv2, and chunked AEAD helpers (`FD2_44`).

mod kwp;

use std::env;

use anydb_base::crypto::hmac_sha256;
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::TenantId;
use byte_hex::decode_hex_array;
use chunk_aead::{
  AeadAlg, ChunkHeader, DEFAULT_CHUNK_PLAIN_LEN, Dek, Error as ChunkAeadError, seal_chunked_into,
};
use ihash::HashMap;
use kwp::{aes256_kwp_unwrap_dek, aes256_kwp_wrap_dek};
pub use kwp::{aes256_kwp_unwrap_slice, aes256_kwp_wrap_slice};

use crate::{
  checksum::base64_decode,
  error::{S3ErrCode, S3Error, S3Result},
  meta::{S3Store, SseAlg},
  ssec_mp::{ChunkedOpenReq, open_chunked_stored_checked},
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

/// Plaintext chunk granularity for chunked AEAD containers (`64 KiB`).
pub(crate) const SSEC_CHUNK_BYTE: usize = DEFAULT_CHUNK_PLAIN_LEN as usize;

const ENV_V2_MAGIC: [u8; 4] = *b"CENV";
const ENV_V2_VER: u8 = 2;
const ENV_V2_ALG_KWP: u8 = 1;
const ENV_V2_WRAPPED_LEN: usize = 40;
const ENV_V2_HDR_LEN: usize = 4 + 1 + 1 + 4 + 8 + 2;
const ENV_V2_TOTAL_LEN: usize = ENV_V2_HDR_LEN + ENV_V2_WRAPPED_LEN;
const AAD_V2_DOMAIN: &[u8] = b"anydb-cenv2-aad-v1";

/// Maps `chunk_aead::Error` into an S3 protocol error, failing closed on auth/integrity mismatches.
pub(crate) fn map_chunk_err(err: ChunkAeadError) -> S3Error {
  match err {
    ChunkAeadError::AuthFailed => S3Error::new(
      S3ErrCode::AccessDenied,
      "encrypted payload authentication or DEK unwrap failed",
    ),
    ChunkAeadError::UnknownKeyVersion(v) => S3Error::new(
      S3ErrCode::AccessDenied,
      format!("unknown encryption master key version: {v}"),
    ),
    other => S3Error::new(
      S3ErrCode::InternalError,
      format!("encrypted container failure: {other}"),
    ),
  }
}

/// Builds authenticated AAD for an SSE-C single-object payload.
#[must_use]
pub fn ssec_object_aad(bucket_id: u64, key: &str) -> Vec<u8> {
  let mut aad = Vec::with_capacity(9 + key.len());
  aad.extend_from_slice(&bucket_id.to_be_bytes());
  aad.push(0);
  aad.extend_from_slice(key.as_bytes());
  aad
}

/// Builds authenticated AAD for a multipart part (`SSE-C`, `SSE-S3`, or `SSE-KMS`).
#[must_use]
pub fn sse_part_aad(
  bucket_id: u64,
  key: &str,
  sse_alg: SseAlg,
  kms_key_id: &str,
  upload_id: &str,
  part_number: u32,
) -> Vec<u8> {
  let mut aad = Vec::with_capacity(23 + key.len() + kms_key_id.len() + upload_id.len());
  aad.extend_from_slice(&bucket_id.to_be_bytes());
  aad.push(1);
  aad.push(sse_alg.tag());
  aad.extend_from_slice(&(key.len() as u32).to_be_bytes());
  aad.extend_from_slice(key.as_bytes());
  aad.extend_from_slice(&(kms_key_id.len() as u32).to_be_bytes());
  aad.extend_from_slice(kms_key_id.as_bytes());
  aad.extend_from_slice(upload_id.as_bytes());
  aad.push(0);
  aad.extend_from_slice(&part_number.to_be_bytes());
  aad
}

/// Version- and context-scoped binding for `SSE-S3` / `SSE-KMS` DEK envelopes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SseEnvScope<'a> {
  /// Committed object version bound to `(key, hlc_ms, ver_seq)`.
  Object {
    /// Logical object key.
    key: &'a str,
    /// Version HLC timestamp in milliseconds.
    hlc_ms: u64,
    /// Monotonic object version sequence.
    ver_seq: u64,
  },
  /// Active multipart upload bound to `(key, upload_id)`.
  MultipartUpload {
    /// Logical object key.
    key: &'a str,
    /// Monotonic multipart upload identifier.
    upload_id: u64,
  },
}

/// Builds authenticated AAD for single-part `SSE-S3` / `SSE-KMS` chunked payloads.
#[must_use]
pub(crate) fn sse_object_aad(
  bucket_id: u64,
  key: &str,
  sse_alg: SseAlg,
  kms_key_id: &str,
) -> Vec<u8> {
  let mut aad = Vec::with_capacity(14 + key.len() + kms_key_id.len());
  aad.extend_from_slice(&bucket_id.to_be_bytes());
  aad.push(2);
  aad.push(sse_alg.tag());
  aad.extend_from_slice(&(key.len() as u32).to_be_bytes());
  aad.extend_from_slice(key.as_bytes());
  aad.extend_from_slice(kms_key_id.as_bytes());
  aad
}

fn sse_envelope_aad_v2(
  tenant_id: u64,
  kek_id: u32,
  bucket_id: u64,
  alg: SseAlg,
  kms_key_id: &str,
  scope: SseEnvScope<'_>,
) -> Vec<u8> {
  let (domain, v0, v1, key) = match scope {
    SseEnvScope::Object {
      key,
      hlc_ms,
      ver_seq,
    } => (2_u8, hlc_ms, ver_seq, key),
    SseEnvScope::MultipartUpload { key, upload_id } => (3_u8, upload_id, 0_u64, key),
  };
  let mut aad = Vec::with_capacity(AAD_V2_DOMAIN.len() + 46 + kms_key_id.len() + key.len());
  aad.extend_from_slice(AAD_V2_DOMAIN);
  aad.extend_from_slice(&tenant_id.to_be_bytes());
  aad.extend_from_slice(&bucket_id.to_be_bytes());
  aad.extend_from_slice(&kek_id.to_be_bytes());
  aad.push(domain);
  aad.push(alg.tag());
  aad.extend_from_slice(&v0.to_be_bytes());
  aad.extend_from_slice(&v1.to_be_bytes());
  aad.extend_from_slice(&(kms_key_id.len() as u32).to_be_bytes());
  aad.extend_from_slice(kms_key_id.as_bytes());
  aad.extend_from_slice(&(key.len() as u32).to_be_bytes());
  aad.extend_from_slice(key.as_bytes());
  aad
}

/// Decoded CENV v2 header fields (`kek_id`, `tenant_id`, 40-byte AES-KWP ciphertext).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CenvV2Header {
  /// Master/tenant KEK identifier used to wrap the DEK.
  pub kek_id: u32,
  /// Owning tenant namespace (`0` when unscoped).
  pub tenant_id: u64,
  /// Compact 40-byte RFC 5649 AES-256-KWP wrapped DEK.
  pub wrapped_dek: [u8; ENV_V2_WRAPPED_LEN],
}

impl CenvV2Header {
  /// Encodes CENV v2 header (`magic(4) | ver=2(1) | alg=1(1) | kek_id(4) | tenant_id(8) | len=40(2) | ct(40)`).
  #[must_use]
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(ENV_V2_TOTAL_LEN);
    out.extend_from_slice(&ENV_V2_MAGIC);
    out.push(ENV_V2_VER);
    out.push(ENV_V2_ALG_KWP);
    out.extend_from_slice(&self.kek_id.to_be_bytes());
    out.extend_from_slice(&self.tenant_id.to_be_bytes());
    out.extend_from_slice(&(ENV_V2_WRAPPED_LEN as u16).to_be_bytes());
    out.extend_from_slice(&self.wrapped_dek);
    out
  }

  /// Strictly decodes a CENV v2 envelope, rejecting legacy v1 or malformed/truncated payloads.
  pub fn decode(raw: &[u8]) -> S3Result<Self> {
    if raw.len() != ENV_V2_TOTAL_LEN
      || raw.get(..4) != Some(ENV_V2_MAGIC.as_slice())
      || raw[4] != ENV_V2_VER
      || raw[5] != ENV_V2_ALG_KWP
    {
      return Err(S3Error::new(
        S3ErrCode::AccessDenied,
        "invalid or unsupported CENV v2 encryption envelope",
      ));
    }
    let kek_id = u32::from_be_bytes([raw[6], raw[7], raw[8], raw[9]]);
    if kek_id == 0 {
      return Err(S3Error::new(
        S3ErrCode::AccessDenied,
        "CENV v2 envelope missing kek_id",
      ));
    }
    let tenant_id = u64::from_be_bytes([
      raw[10], raw[11], raw[12], raw[13], raw[14], raw[15], raw[16], raw[17],
    ]);
    let wlen = usize::from(u16::from_be_bytes([raw[18], raw[19]]));
    if wlen != ENV_V2_WRAPPED_LEN {
      return Err(S3Error::new(
        S3ErrCode::AccessDenied,
        "invalid CENV v2 wrapped DEK length",
      ));
    }
    let mut wrapped_dek = [0_u8; ENV_V2_WRAPPED_LEN];
    wrapped_dek.copy_from_slice(&raw[ENV_V2_HDR_LEN..ENV_V2_TOTAL_LEN]);
    Ok(Self {
      kek_id,
      tenant_id,
      wrapped_dek,
    })
  }
}

#[derive(Debug, Clone)]
struct KekRing {
  active_kek_id: u32,
  keys: Vec<(u32, [u8; 32])>,
}

impl KekRing {
  fn new(kek_id: u32, key: [u8; 32]) -> S3Result<Self> {
    if kek_id == 0 {
      return Err(S3Error::new(
        S3ErrCode::InvalidArgument,
        "encryption kek_id must be non-zero",
      ));
    }
    Ok(Self {
      active_kek_id: kek_id,
      keys: vec![(kek_id, key)],
    })
  }

  fn upsert(&mut self, kek_id: u32, key: [u8; 32], make_active: bool) -> S3Result<()> {
    if kek_id == 0 {
      return Err(S3Error::new(
        S3ErrCode::InvalidArgument,
        "encryption kek_id must be non-zero",
      ));
    }
    if let Some((_, slot)) = self.keys.iter_mut().find(|(id, _)| *id == kek_id) {
      *slot = key;
    } else {
      self.keys.push((kek_id, key));
    }
    if make_active {
      self.active_kek_id = kek_id;
    }
    Ok(())
  }

  fn get(&self, kek_id: u32) -> S3Result<&[u8; 32]> {
    self
      .keys
      .iter()
      .find(|(id, _)| *id == kek_id)
      .map(|(_, k)| k)
      .ok_or_else(|| {
        S3Error::new(
          S3ErrCode::AccessDenied,
          format!("unknown encryption kek_id: {kek_id}"),
        )
      })
  }
}

/// Static-dispatched CENV v2 key-wrapping provider for `SSE-S3` (`AES256`) and `SSE-KMS` (`aws:kms`),
/// supporting per-tenant KEK rings and online metadata-only KEK rotation.
#[derive(Debug, Clone, Default)]
pub struct SseKeyProvider {
  sse_s3: Option<KekRing>,
  kms_keys: Vec<(String, KekRing)>,
  default_kms_key_id: Option<String>,
  tenant_keks: HashMap<u64, KekRing>,
}

fn parse_master_key_32(raw: &str) -> S3Result<[u8; 32]> {
  let trimmed = raw.trim();
  if let Some(key) = decode_hex_array::<32>(trimmed.as_bytes()) {
    return Ok(key);
  }
  let decoded = base64_decode(trimmed)
    .filter(|b| b.len() == 32)
    .ok_or_else(|| {
      S3Error::new(
        S3ErrCode::InternalError,
        "ANYDB_SSE_S3_MASTER_KEY must decode to 32 bytes (64 hex chars or base64)",
      )
    })?;
  let mut out = [0u8; 32];
  out.copy_from_slice(&decoded);
  Ok(out)
}

impl SseKeyProvider {
  /// Builds a key provider from `ANYDB_SSE_S3_MASTER_KEY` and optional KMS key env vars.
  pub fn from_env() -> S3Result<Self> {
    let mut provider = Self::default();
    if let Ok(raw) = env::var("ANYDB_SSE_S3_MASTER_KEY")
      && !raw.trim().is_empty()
    {
      let key = parse_master_key_32(&raw)?;
      provider.register_sse_s3_key(1, key, true)?;
    }
    if let (Ok(id), Ok(raw)) = (
      env::var("ANYDB_SSE_KMS_KEY_ID"),
      env::var("ANYDB_SSE_KMS_MASTER_KEY"),
    ) && !id.trim().is_empty()
      && !raw.trim().is_empty()
    {
      let key = parse_master_key_32(&raw)?;
      provider.register_kms_key(id.trim(), 1, key, true)?;
    }
    Ok(provider)
  }

  /// Creates a provider initialized with an active `SSE-S3` master KEK version.
  pub fn with_local_master_key(key_ver: u32, key: [u8; 32]) -> S3Result<Self> {
    let mut p = Self::default();
    p.register_sse_s3_key(key_ver, key, true)?;
    Ok(p)
  }

  /// Registers an `SSE-S3` master KEK version (`make_active = true` switches new writes to `key_ver`).
  pub fn register_sse_s3_key(
    &mut self,
    key_ver: u32,
    key: [u8; 32],
    make_active: bool,
  ) -> S3Result<()> {
    match &mut self.sse_s3 {
      None => self.sse_s3 = Some(KekRing::new(key_ver, key)?),
      Some(ring) => ring.upsert(key_ver, key, make_active)?,
    }
    Ok(())
  }

  /// Registers a tenant-scoped KEK for KEK isolation and online KEK rotation (`make_active = true`).
  pub fn register_tenant_kek(
    &mut self,
    tenant_id: TenantId,
    kek_id: u32,
    key: [u8; 32],
    make_active: bool,
  ) -> S3Result<()> {
    match self.tenant_keks.get_mut(&tenant_id.get()) {
      Some(ring) => ring.upsert(kek_id, key, make_active),
      None => {
        self
          .tenant_keks
          .insert(tenant_id.get(), KekRing::new(kek_id, key)?);
        Ok(())
      }
    }
  }

  /// Registers a KMS KEK version bound to `kms_key_id`.
  pub fn register_kms_key(
    &mut self,
    kms_key_id: impl Into<String>,
    key_ver: u32,
    key: [u8; 32],
    set_default: bool,
  ) -> S3Result<()> {
    let id = kms_key_id.into();
    if id.is_empty() {
      return Err(S3Error::new(
        S3ErrCode::InvalidArgument,
        "KMS key id must not be empty",
      ));
    }
    if let Some((_, ring)) = self.kms_keys.iter_mut().find(|(k, _)| k == &id) {
      ring.upsert(key_ver, key, true)?;
    } else {
      self
        .kms_keys
        .push((id.clone(), KekRing::new(key_ver, key)?));
    }
    if set_default || self.default_kms_key_id.is_none() {
      self.default_kms_key_id = Some(id);
    }
    Ok(())
  }

  /// Fail-closed check invoked before accepting `AES256` / `aws:kms` configuration or uploads.
  pub fn ensure_supported(&self, alg: SseAlg, requested_kms_id: &str) -> S3Result<()> {
    match alg {
      SseAlg::None => Ok(()),
      SseAlg::Aes256 => {
        if self.sse_s3.is_some() || !self.tenant_keks.is_empty() {
          Ok(())
        } else {
          Err(S3Error::new(
            S3ErrCode::NotImplemented,
            "SSE-S3 AES256 rejected: no master key provider configured",
          ))
        }
      }
      SseAlg::AwsKms => {
        let _ = self.resolve_kms_entry(requested_kms_id)?;
        Ok(())
      }
    }
  }

  fn resolve_kms_entry<'a>(&'a self, requested_kms_id: &str) -> S3Result<(&'a str, &'a KekRing)> {
    if self.kms_keys.is_empty() {
      return Err(S3Error::new(
        S3ErrCode::NotImplemented,
        "SSE-KMS rejected: no KMS provider configured",
      ));
    }
    let target_id = if requested_kms_id.is_empty() {
      self.default_kms_key_id.as_deref().ok_or_else(|| {
        S3Error::new(
          S3ErrCode::InvalidArgument,
          "x-amz-server-side-encryption-aws-kms-key-id is required",
        )
      })?
    } else {
      requested_kms_id
    };
    self
      .kms_keys
      .iter()
      .find(|(id, _)| id == target_id)
      .map(|(id, ring)| (id.as_str(), ring))
      .ok_or_else(|| {
        S3Error::new(
          S3ErrCode::AccessDenied,
          format!("unknown KMS key id: {target_id}"),
        )
      })
  }

  fn resolve_ring_for_wrap(
    &self,
    tenant_id: u64,
    preferred_kek_id: u32,
    alg: SseAlg,
    requested_kms_id: &str,
  ) -> S3Result<(String, u32, &[u8; 32])> {
    let (eff_kms_id, ring) = match alg {
      SseAlg::None => {
        return Err(S3Error::new(
          S3ErrCode::InternalError,
          "cannot wrap DEK for unencrypted SSE mode",
        ));
      }
      SseAlg::Aes256 => {
        let ring = self
          .tenant_keks
          .get(&tenant_id)
          .or(self.sse_s3.as_ref())
          .ok_or_else(|| {
            S3Error::new(
              S3ErrCode::NotImplemented,
              "SSE-S3 AES256 rejected: no master key provider configured",
            )
          })?;
        (String::new(), ring)
      }
      SseAlg::AwsKms => {
        let (id, ring) = self.resolve_kms_entry(requested_kms_id)?;
        (id.to_owned(), ring)
      }
    };
    let kek_id = if preferred_kek_id != 0 {
      preferred_kek_id
    } else {
      ring.active_kek_id
    };
    let kek = ring.get(kek_id)?;
    Ok((eff_kms_id, kek_id, kek))
  }

  fn resolve_ring_for_unwrap(
    &self,
    tenant_id: u64,
    kek_id: u32,
    alg: SseAlg,
    kms_key_id: &str,
  ) -> S3Result<&[u8; 32]> {
    let ring = match alg {
      SseAlg::None => {
        return Err(S3Error::new(
          S3ErrCode::InternalError,
          "missing SSE algorithm for wrapped DEK",
        ));
      }
      SseAlg::Aes256 => self
        .tenant_keks
        .get(&tenant_id)
        .or(self.sse_s3.as_ref())
        .ok_or_else(|| {
          S3Error::new(
            S3ErrCode::NotImplemented,
            "SSE-S3 master key provider unavailable to decrypt object",
          )
        })?,
      SseAlg::AwsKms => self.resolve_kms_entry(kms_key_id)?.1,
    };
    ring.get(kek_id)
  }

  /// Generates a fresh 256-bit DEK and resolves the effective KMS key id for `tenant_id`.
  pub fn generate_dek_for_tenant(
    &self,
    tenant_id: u64,
    alg: SseAlg,
    requested_kms_id: &str,
  ) -> S3Result<(Dek, String)> {
    let (eff_kms_id, ..) = self.resolve_ring_for_wrap(tenant_id, 0, alg, requested_kms_id)?;
    let dek = Dek::generate().map_err(map_chunk_err)?;
    Ok((dek, eff_kms_id))
  }

  /// Generates a fresh 256-bit DEK and resolves the effective KMS key id.
  pub fn generate_dek(&self, alg: SseAlg, requested_kms_id: &str) -> S3Result<(Dek, String)> {
    self.generate_dek_for_tenant(0, alg, requested_kms_id)
  }

  /// Wraps `dek` into a compact 60-byte CENV v2 AES-KWP envelope bound to `tenant_id` and `kek_id`.
  pub fn wrap_dek_for_tenant(
    &self,
    tenant_id: u64,
    preferred_kek_id: u32,
    bucket_id: u64,
    alg: SseAlg,
    kms_key_id: &str,
    scope: SseEnvScope<'_>,
    dek: &[u8; 32],
  ) -> S3Result<Vec<u8>> {
    let (eff_kms_id, kek_id, kek) =
      self.resolve_ring_for_wrap(tenant_id, preferred_kek_id, alg, kms_key_id)?;
    let aad = sse_envelope_aad_v2(tenant_id, kek_id, bucket_id, alg, &eff_kms_id, scope);
    let wrap_key = hmac_sha256(kek, &aad);
    let wrapped_dek = aes256_kwp_wrap_dek(&wrap_key, dek)
      .ok_or_else(|| S3Error::new(S3ErrCode::InternalError, "CENV v2 AES-KWP wrap failed"))?;
    Ok(
      CenvV2Header {
        kek_id,
        tenant_id,
        wrapped_dek,
      }
      .encode(),
    )
  }

  /// Wraps `dek` for unscoped callers (`tenant_id = 0`, active provider `kek_id`).
  pub fn wrap_dek(
    &self,
    bucket_id: u64,
    alg: SseAlg,
    kms_key_id: &str,
    scope: SseEnvScope<'_>,
    dek: &[u8; 32],
  ) -> S3Result<Vec<u8>> {
    self.wrap_dek_for_tenant(0, 0, bucket_id, alg, kms_key_id, scope, dek)
  }

  /// Generates and wraps a fresh 256-bit DEK for `(tenant_id, preferred_kek_id)`.
  pub fn generate_and_wrap_dek_for_tenant(
    &self,
    tenant_id: u64,
    preferred_kek_id: u32,
    bucket_id: u64,
    alg: SseAlg,
    requested_kms_id: &str,
    scope: SseEnvScope<'_>,
  ) -> S3Result<(Dek, String, Vec<u8>)> {
    let (dek, eff_kms_id) = self.generate_dek_for_tenant(tenant_id, alg, requested_kms_id)?;
    let encoded = self.wrap_dek_for_tenant(
      tenant_id,
      preferred_kek_id,
      bucket_id,
      alg,
      &eff_kms_id,
      scope,
      dek.as_bytes(),
    )?;
    Ok((dek, eff_kms_id, encoded))
  }

  /// Generates and wraps a fresh 256-bit DEK for unscoped callers (`tenant_id = 0`).
  pub fn generate_and_wrap_dek(
    &self,
    bucket_id: u64,
    alg: SseAlg,
    requested_kms_id: &str,
    scope: SseEnvScope<'_>,
  ) -> S3Result<(Dek, String, Vec<u8>)> {
    self.generate_and_wrap_dek_for_tenant(0, 0, bucket_id, alg, requested_kms_id, scope)
  }

  /// Unwraps a CENV v2 AES-KWP envelope while strictly verifying `tenant_id` and `AADv2`.
  pub fn unwrap_dek_for_tenant(
    &self,
    tenant_id: u64,
    bucket_id: u64,
    alg: SseAlg,
    kms_key_id: &str,
    scope: SseEnvScope<'_>,
    env_bytes: &[u8],
  ) -> S3Result<Dek> {
    let hdr = CenvV2Header::decode(env_bytes)?;
    if hdr.tenant_id != tenant_id {
      return Err(S3Error::new(
        S3ErrCode::AccessDenied,
        "CENV v2 envelope tenant namespace mismatch",
      ));
    }
    let kek = self.resolve_ring_for_unwrap(tenant_id, hdr.kek_id, alg, kms_key_id)?;
    let aad = sse_envelope_aad_v2(tenant_id, hdr.kek_id, bucket_id, alg, kms_key_id, scope);
    let wrap_key = hmac_sha256(kek, &aad);
    let plain = aes256_kwp_unwrap_dek(&wrap_key, &hdr.wrapped_dek).ok_or_else(|| {
      S3Error::new(
        S3ErrCode::AccessDenied,
        "encrypted payload authentication or DEK unwrap failed",
      )
    })?;
    Ok(Dek::from_bytes(plain))
  }

  /// Unwraps a persisted CENV v2 envelope for unscoped callers (`tenant_id = 0`).
  pub fn unwrap_dek(
    &self,
    bucket_id: u64,
    alg: SseAlg,
    kms_key_id: &str,
    scope: SseEnvScope<'_>,
    env_bytes: &[u8],
  ) -> S3Result<Dek> {
    self.unwrap_dek_for_tenant(0, bucket_id, alg, kms_key_id, scope, env_bytes)
  }

  /// Re-wraps an existing CENV v2 DEK under `target_kek_id` without touching encrypted object data.
  pub fn rewrap_dek_for_tenant(
    &self,
    tenant_id: u64,
    target_kek_id: u32,
    bucket_id: u64,
    alg: SseAlg,
    kms_key_id: &str,
    scope: SseEnvScope<'_>,
    old_env_bytes: &[u8],
  ) -> S3Result<Vec<u8>> {
    let dek =
      self.unwrap_dek_for_tenant(tenant_id, bucket_id, alg, kms_key_id, scope, old_env_bytes)?;
    self.wrap_dek_for_tenant(
      tenant_id,
      target_kek_id,
      bucket_id,
      alg,
      kms_key_id,
      scope,
      dek.as_bytes(),
    )
  }
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  /// Resolves effective tenant KEK id from `ResourceRecord.default_kek_id` or `TenantMeta.default_kek_id`.
  pub(crate) fn effective_kek_id(&self, tenant_id: TenantId, res_kek_id: u32) -> u32 {
    if res_kek_id != 0 {
      res_kek_id
    } else {
      self
        .plane
        .cached_tenant(tenant_id)
        .map_or(0, |meta| meta.default_kek_id)
    }
  }
}

/// Computes exact stored byte length for a `chunk_aead` chunked container of `plain_len` bytes.
pub(crate) fn chunked_sealed_total_len(plain_len: u64, chunk_plain_len: u32) -> S3Result<u64> {
  ChunkHeader::with_nonce_prefix(AeadAlg::Aes256Gcm, chunk_plain_len, plain_len, [0u8; 12])
    .and_then(|h| h.total_sealed_len())
    .map_err(map_chunk_err)
}

/// Encrypts `plain` as a `CHKAEAD1` chunked AEAD container enabling O(Range) chunk decryption.
pub fn seal_sse_c_chunked(key: &[u8; 32], aad: &[u8], plain: &[u8]) -> S3Result<Vec<u8>> {
  let mut out = Vec::new();
  seal_chunked_into(
    AeadAlg::Aes256Gcm,
    DEFAULT_CHUNK_PLAIN_LEN,
    key,
    aad,
    plain,
    &mut out,
  )
  .map_err(map_chunk_err)?;
  Ok(out)
}

/// Decrypts either a `CHKAEAD1` container or a packed `CHKMP001` multipart container.
pub fn open_sse_c_stored(
  key: &[u8; 32],
  bucket_id: u64,
  obj_key: &str,
  multipart_parts: u32,
  raw: &[u8],
) -> S3Result<Vec<u8>> {
  let aad = ssec_object_aad(bucket_id, obj_key);
  open_chunked_stored_checked(
    &ChunkedOpenReq {
      key,
      bucket_id,
      obj_key,
      sse_alg: SseAlg::None,
      kms_key_id: "",
      aad: &aad,
      multipart_parts,
      expected_plain_len: None,
    },
    raw,
  )
}
