//! SSE-C, SSE-S3, and SSE-KMS CENV v2 envelope wrapping (`AES-KWP` 40B), tenant KEK rotation,
//! version/key-bound AADv2, and chunked AEAD helpers (`FD2_44`).

mod chunked;

use std::env;

use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::TenantId;
use byte_hex::decode_hex_array;
pub use chunk_aead::{
  CENV_V2_PREFIX_LEN, CenvV2Header, KWP_WRAPPED_DEK_LEN, aes_kwp_unwrap, aes_kwp_wrap,
};
use chunk_aead::{
  CenvV2Wrapper, DEFAULT_CHUNK_PLAIN_LEN, Dek, EnvelopeAadV2, Error as ChunkAeadError,
};
pub(crate) use chunked::chunked_sealed_total_len;
pub use chunked::{open_sse_c_stored, seal_sse_c_chunked};
use ihash::HashMap;

use crate::{
  checksum::base64_decode,
  error::{S3ErrCode, S3Error, S3Result},
  meta::{S3Store, SseAlg},
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

/// Plaintext chunk granularity for chunked AEAD containers (`64 KiB`).
pub(crate) const SSEC_CHUNK_BYTE: usize = DEFAULT_CHUNK_PLAIN_LEN as usize;

const SSE_KEY_VER: u32 = 1;
const S3_AAD_DOMAIN_SSEC_OBJ: u8 = 0x01;
const S3_AAD_DOMAIN_ENV_OBJ: u8 = 0x02;
const S3_AAD_DOMAIN_ENV_MP: u8 = 0x03;
const S3_AAD_DOMAIN_SSE_OBJ: u8 = 0x04;
const S3_AAD_DOMAIN_SSE_PART: u8 = 0x05;

/// Maps `chunk_aead::Error` into an S3 protocol error, failing closed on auth/integrity mismatches.
pub(crate) fn map_chunk_err(err: ChunkAeadError) -> S3Error {
  match err {
    ChunkAeadError::AuthFailed | ChunkAeadError::InvalidEnvelope => S3Error::new(
      S3ErrCode::AccessDenied,
      "encrypted payload authentication or DEK unwrap failed",
    ),
    ChunkAeadError::UnknownKeyVersion(v) => S3Error::new(
      S3ErrCode::AccessDenied,
      format!("unknown encryption master key version: {v}"),
    ),
    ChunkAeadError::ActiveKeyVersion(v) => S3Error::new(
      S3ErrCode::InvalidArgument,
      format!("cannot retire active encryption key version: {v}"),
    ),
    other => S3Error::new(
      S3ErrCode::InternalError,
      format!("encrypted container failure: {other}"),
    ),
  }
}

fn push_len_prefixed(dst: &mut Vec<u8>, bytes: &[u8], field: &str) -> S3Result<()> {
  let len = checked_aad_len(bytes.len(), field)?;
  dst.extend_from_slice(&len.to_le_bytes());
  dst.extend_from_slice(bytes);
  Ok(())
}

struct S3AadSpec<'a> {
  tenant_id: u64,
  kek_id: u32,
  bucket_id: u64,
  incarnation: u64,
  ver_seq_or_upload_id: u64,
  domain: u8,
  sse_alg: SseAlg,
  key_bytes: &'a [u8],
}

fn encode_s3_aad_v2(spec: S3AadSpec<'_>) -> S3Result<Vec<u8>> {
  EnvelopeAadV2 {
    cluster_id: [0_u8; 16],
    tenant_id: spec.tenant_id,
    bucket_or_table_id: spec.bucket_id,
    incarnation: spec.incarnation,
    ver_seq_or_upload_id: spec.ver_seq_or_upload_id,
    alg_flags: (u16::from(spec.domain) << 8) | u16::from(spec.sse_alg.tag()),
    key_bytes: spec.key_bytes,
    kek_id: spec.kek_id,
  }
  .encode()
  .map_err(map_chunk_err)
}

/// Builds canonical `AADv2` for an SSE-C single-object payload.
pub fn ssec_object_aad(bucket_id: u64, key: &str) -> S3Result<Vec<u8>> {
  let mut key_bytes = Vec::with_capacity(4 + key.len());
  push_len_prefixed(&mut key_bytes, key.as_bytes(), "object key")?;
  encode_s3_aad_v2(S3AadSpec {
    tenant_id: 0,
    kek_id: 0,
    bucket_id,
    incarnation: 0,
    ver_seq_or_upload_id: 0,
    domain: S3_AAD_DOMAIN_SSEC_OBJ,
    sse_alg: SseAlg::None,
    key_bytes: &key_bytes,
  })
}

/// Builds canonical `AADv2` for a multipart part (`SSE-C`, `SSE-S3`, or `SSE-KMS`).
pub fn sse_part_aad(
  bucket_id: u64,
  key: &str,
  sse_alg: SseAlg,
  kms_key_id: &str,
  upload_id: &str,
  part_number: u32,
) -> S3Result<Vec<u8>> {
  let mut key_bytes = Vec::with_capacity(12 + key.len() + kms_key_id.len() + upload_id.len());
  push_len_prefixed(&mut key_bytes, key.as_bytes(), "object key")?;
  push_len_prefixed(&mut key_bytes, kms_key_id.as_bytes(), "KMS key id")?;
  push_len_prefixed(&mut key_bytes, upload_id.as_bytes(), "upload id")?;
  encode_s3_aad_v2(S3AadSpec {
    tenant_id: 0,
    kek_id: 0,
    bucket_id,
    incarnation: u64::from(part_number),
    ver_seq_or_upload_id: 0,
    domain: S3_AAD_DOMAIN_SSE_PART,
    sse_alg,
    key_bytes: &key_bytes,
  })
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

/// Builds canonical `AADv2` for single-part `SSE-S3` / `SSE-KMS` chunked payloads.
pub(crate) fn sse_object_aad(
  bucket_id: u64,
  key: &str,
  sse_alg: SseAlg,
  kms_key_id: &str,
) -> S3Result<Vec<u8>> {
  let mut key_bytes = Vec::with_capacity(8 + key.len() + kms_key_id.len());
  push_len_prefixed(&mut key_bytes, key.as_bytes(), "object key")?;
  push_len_prefixed(&mut key_bytes, kms_key_id.as_bytes(), "KMS key id")?;
  encode_s3_aad_v2(S3AadSpec {
    tenant_id: 0,
    kek_id: 0,
    bucket_id,
    incarnation: 0,
    ver_seq_or_upload_id: 0,
    domain: S3_AAD_DOMAIN_SSE_OBJ,
    sse_alg,
    key_bytes: &key_bytes,
  })
}

fn checked_aad_len(len: usize, field: &str) -> S3Result<u32> {
  u32::try_from(len).map_err(|_| {
    S3Error::new(
      S3ErrCode::InvalidArgument,
      format!("{field} length exceeds u32"),
    )
  })
}

fn sse_envelope_aad_v2(
  tenant_id: u64,
  kek_id: u32,
  bucket_id: u64,
  alg: SseAlg,
  kms_key_id: &str,
  scope: SseEnvScope<'_>,
) -> S3Result<Vec<u8>> {
  let (domain, incarnation, ver_seq_or_upload_id, key) = match scope {
    SseEnvScope::Object {
      key,
      hlc_ms,
      ver_seq,
    } => (S3_AAD_DOMAIN_ENV_OBJ, hlc_ms, ver_seq, key),
    SseEnvScope::MultipartUpload { key, upload_id } => {
      (S3_AAD_DOMAIN_ENV_MP, 0_u64, upload_id, key)
    }
  };
  let mut key_bytes = Vec::with_capacity(8 + key.len() + kms_key_id.len());
  push_len_prefixed(&mut key_bytes, key.as_bytes(), "object key")?;
  push_len_prefixed(&mut key_bytes, kms_key_id.as_bytes(), "KMS key id")?;
  encode_s3_aad_v2(S3AadSpec {
    tenant_id,
    kek_id,
    bucket_id,
    incarnation,
    ver_seq_or_upload_id,
    domain,
    sse_alg: alg,
    key_bytes: &key_bytes,
  })
}

fn validate_nonzero_kek(kek_id: u32) -> S3Result<()> {
  if kek_id == 0 {
    return Err(S3Error::new(
      S3ErrCode::InvalidArgument,
      "encryption kek_id must be non-zero",
    ));
  }
  Ok(())
}

/// Scoping parameters identifying tenant, KEK, bucket, SSE algorithm, and object scope.
#[derive(Debug, Clone, Copy)]
pub struct SseTargetScope<'a> {
  /// Owning tenant identifier (`0` for unscoped global callers).
  pub tenant_id: u64,
  /// Preferred tenant/bucket KEK version (`0` resolves to the active KEK).
  pub preferred_kek_id: u32,
  /// Target bucket resource identifier.
  pub bucket_id: u64,
  /// Server-side encryption algorithm (`Aes256` or `AwsKms`).
  pub alg: SseAlg,
  /// KMS key identifier (`""` for `SSE-S3`).
  pub kms_key_id: &'a str,
  /// Object or multipart upload scope bound into `AADv2`.
  pub scope: SseEnvScope<'a>,
}

/// Static-dispatched CENV v2 key-wrapping provider for `SSE-S3` (`AES256`) and `SSE-KMS` (`aws:kms`),
/// supporting per-tenant KEK rings backed by `chunk_aead::CenvV2Wrapper` and online metadata-only KEK rotation.
#[derive(Debug, Clone, Default)]
pub struct SseKeyProvider {
  sse_s3: Option<CenvV2Wrapper>,
  kms_keys: Vec<(String, CenvV2Wrapper)>,
  default_kms_key_id: Option<String>,
  tenant_keks: HashMap<u64, CenvV2Wrapper>,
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
    validate_nonzero_kek(key_ver)?;
    match &mut self.sse_s3 {
      None => self.sse_s3 = Some(CenvV2Wrapper::new(key_ver, SSE_KEY_VER, key)),
      Some(ring) => ring.upsert_key(key_ver, SSE_KEY_VER, key, make_active),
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
    validate_nonzero_kek(kek_id)?;
    match self.tenant_keks.get_mut(&tenant_id.get()) {
      Some(ring) => ring.upsert_key(kek_id, SSE_KEY_VER, key, make_active),
      None => {
        self.tenant_keks.insert(
          tenant_id.get(),
          CenvV2Wrapper::new(kek_id, SSE_KEY_VER, key),
        );
      }
    }
    Ok(())
  }

  /// Promotes an already-registered tenant KEK to active for new wraps.
  pub fn promote_tenant_kek(&mut self, tenant_id: TenantId, kek_id: u32) -> S3Result<()> {
    validate_nonzero_kek(kek_id)?;
    let ring = self.tenant_keks.get_mut(&tenant_id.get()).ok_or_else(|| {
      S3Error::new(
        S3ErrCode::AccessDenied,
        "tenant has no registered KEK keyring",
      )
    })?;
    ring.promote_key(kek_id, SSE_KEY_VER).map_err(|_| {
      S3Error::new(
        S3ErrCode::AccessDenied,
        format!("unknown encryption kek_id: {kek_id}"),
      )
    })
  }

  /// Retires and zeroizes a non-active historical tenant KEK.
  pub fn retire_tenant_kek(&mut self, tenant_id: TenantId, kek_id: u32) -> S3Result<()> {
    validate_nonzero_kek(kek_id)?;
    let ring = self.tenant_keks.get_mut(&tenant_id.get()).ok_or_else(|| {
      S3Error::new(
        S3ErrCode::AccessDenied,
        "tenant has no registered KEK keyring",
      )
    })?;
    ring
      .retire_key(kek_id, SSE_KEY_VER)
      .map_err(|err| match err {
        ChunkAeadError::UnknownKeyVersion(_) => S3Error::new(
          S3ErrCode::AccessDenied,
          format!("unknown encryption kek_id: {kek_id}"),
        ),
        other => map_chunk_err(other),
      })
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
    validate_nonzero_kek(key_ver)?;
    if let Some((_, ring)) = self.kms_keys.iter_mut().find(|(k, _)| k == &id) {
      ring.upsert_key(key_ver, SSE_KEY_VER, key, true);
    } else {
      self
        .kms_keys
        .push((id.clone(), CenvV2Wrapper::new(key_ver, SSE_KEY_VER, key)));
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
      SseAlg::AwsKms => self.resolve_kms_entry(requested_kms_id).map(|_| ()),
    }
  }

  fn resolve_kms_entry<'a>(
    &'a self,
    requested_kms_id: &str,
  ) -> S3Result<(&'a str, &'a CenvV2Wrapper)> {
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
  ) -> S3Result<(String, u32, &CenvV2Wrapper)> {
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
      ring.active_kek_id()
    };
    Ok((eff_kms_id, kek_id, ring))
  }

  fn resolve_ring_for_unwrap(
    &self,
    tenant_id: u64,
    alg: SseAlg,
    kms_key_id: &str,
  ) -> S3Result<&CenvV2Wrapper> {
    match alg {
      SseAlg::None => Err(S3Error::new(
        S3ErrCode::InternalError,
        "missing SSE algorithm for wrapped DEK",
      )),
      SseAlg::Aes256 => self
        .tenant_keks
        .get(&tenant_id)
        .or(self.sse_s3.as_ref())
        .ok_or_else(|| {
          S3Error::new(
            S3ErrCode::NotImplemented,
            "SSE-S3 master key provider unavailable to decrypt object",
          )
        }),
      SseAlg::AwsKms => self.resolve_kms_entry(kms_key_id).map(|(_, r)| r),
    }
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

  /// Wraps `dek` into a compact 66-byte unified `CENV v2` AES-KWP envelope bound to `target.tenant_id` and `kek_id`.
  pub fn wrap_dek_for_tenant(
    &self,
    target: SseTargetScope<'_>,
    dek: &[u8; 32],
  ) -> S3Result<Vec<u8>> {
    let (eff_kms_id, kek_id, ring) = self.resolve_ring_for_wrap(
      target.tenant_id,
      target.preferred_kek_id,
      target.alg,
      target.kms_key_id,
    )?;
    let aad = sse_envelope_aad_v2(
      target.tenant_id,
      kek_id,
      target.bucket_id,
      target.alg,
      &eff_kms_id,
      target.scope,
    )?;
    let hdr = ring
      .wrap_dek_with(kek_id, SSE_KEY_VER, target.tenant_id, &aad, dek)
      .map_err(|err| match err {
        ChunkAeadError::UnknownKeyVersion(_) => S3Error::new(
          S3ErrCode::AccessDenied,
          format!("unknown encryption kek_id: {kek_id}"),
        ),
        other => map_chunk_err(other),
      })?;
    hdr.encode().map_err(map_chunk_err)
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
    self.wrap_dek_for_tenant(
      SseTargetScope {
        tenant_id: 0,
        preferred_kek_id: 0,
        bucket_id,
        alg,
        kms_key_id,
        scope,
      },
      dek,
    )
  }

  /// Generates and wraps a fresh 256-bit DEK for `target`.
  pub fn generate_and_wrap_dek_for_tenant(
    &self,
    target: SseTargetScope<'_>,
  ) -> S3Result<(Dek, String, Vec<u8>)> {
    let (dek, eff_kms_id) =
      self.generate_dek_for_tenant(target.tenant_id, target.alg, target.kms_key_id)?;
    let encoded = self.wrap_dek_for_tenant(
      SseTargetScope {
        kms_key_id: &eff_kms_id,
        ..target
      },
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
    self.generate_and_wrap_dek_for_tenant(SseTargetScope {
      tenant_id: 0,
      preferred_kek_id: 0,
      bucket_id,
      alg,
      kms_key_id: requested_kms_id,
      scope,
    })
  }

  /// Unwraps a `CENV v2` AES-KWP envelope while strictly verifying `tenant_id` and `AADv2`.
  pub fn unwrap_dek_for_tenant(
    &self,
    tenant_id: u64,
    bucket_id: u64,
    alg: SseAlg,
    kms_key_id: &str,
    scope: SseEnvScope<'_>,
    env_bytes: &[u8],
  ) -> S3Result<Dek> {
    let hdr = CenvV2Header::decode(env_bytes).map_err(|_| {
      S3Error::new(
        S3ErrCode::AccessDenied,
        "invalid or unsupported CENV v2 encryption envelope",
      )
    })?;
    if hdr.kek_id == 0 {
      return Err(S3Error::new(
        S3ErrCode::AccessDenied,
        "CENV v2 envelope missing kek_id",
      ));
    }
    if hdr.tenant_id != tenant_id {
      return Err(S3Error::new(
        S3ErrCode::AccessDenied,
        "CENV v2 envelope tenant namespace mismatch",
      ));
    }
    let ring = self.resolve_ring_for_unwrap(tenant_id, alg, kms_key_id)?;
    let aad = sse_envelope_aad_v2(tenant_id, hdr.kek_id, bucket_id, alg, kms_key_id, scope)?;
    ring
      .unwrap_dek(tenant_id, &aad, &hdr)
      .map_err(|err| match err {
        ChunkAeadError::UnknownKeyVersion(_) => S3Error::new(
          S3ErrCode::AccessDenied,
          format!("unknown encryption kek_id: {}", hdr.kek_id),
        ),
        other => map_chunk_err(other),
      })
  }

  /// Unwraps a persisted `CENV v2` envelope for unscoped callers (`tenant_id = 0`).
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

  /// Re-wraps an existing `CENV v2` DEK under `target.preferred_kek_id` without touching object data.
  pub fn rewrap_dek_for_tenant(
    &self,
    target: SseTargetScope<'_>,
    old_env_bytes: &[u8],
  ) -> S3Result<Vec<u8>> {
    let dek = self.unwrap_dek_for_tenant(
      target.tenant_id,
      target.bucket_id,
      target.alg,
      target.kms_key_id,
      target.scope,
      old_env_bytes,
    )?;
    self.wrap_dek_for_tenant(target, dek.as_bytes())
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
