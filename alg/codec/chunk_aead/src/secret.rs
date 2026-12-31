//! Compact authenticated secret envelope primitives for control-plane metadata tables.

use ring::hkdf::{HKDF_SHA256, Salt};
use zeroize::{Zeroize, Zeroizing};

use crate::{
  aead::{AeadAlg, AeadKey, CHUNK_NONCE_LEN, CHUNK_TAG_LEN, fill_random},
  error::Error,
};

/// Magic prefix for serialized control-plane secret envelopes.
pub const SECRET_MAGIC: &[u8; 4] = b"CSEC";

/// Binary format and KDF scheme version (`1`) for sealed control-plane secrets.
pub const SECRET_FORMAT_VER: u8 = 1;

/// Fixed byte length of the serialized [`SecretHeader`] (`magic(4) || fmt_ver(1) || alg(1) || key_ver(4) || nonce(12)`).
pub const SECRET_HDR_LEN: usize = 4 + 1 + 1 + 4 + CHUNK_NONCE_LEN;

/// Fixed overhead in bytes for a sealed control-plane secret (`header(22) + tag(16)`).
pub const SECRET_OVERHEAD: usize = SECRET_HDR_LEN + CHUNK_TAG_LEN;

/// Domain separation label bound into HKDF info and AEAD AAD for v1 secret envelopes.
const SECRET_DOMAIN_V1: &[u8] = b"chunk_aead/secret/v1";
const SECRET_AAD_FIXED_LEN: usize = 20 + 1 + 1 + 4 + 8 + 8 + 8;
const STACK_SECRET_AAD_LIMIT: usize = 256;

/// Mandatory AAD binding scope for a control-plane sealed secret.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SecretScope<'a> {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Logical control-plane table identifier (e.g. `mail_dkim_key`, `tls_cert_store`, `worker_secret`).
  pub table_id: u64,
  /// Logical key or host identifier within `(tenant_id, table_id)`.
  pub key_name: &'a [u8],
}

impl<'a> SecretScope<'a> {
  /// Constructs a mandatory AAD scope from raw `(tenant_id, table_id, key_name)` components.
  #[inline]
  #[must_use]
  pub const fn new(tenant_id: u64, table_id: u64, key_name: &'a [u8]) -> Self {
    Self {
      tenant_id,
      table_id,
      key_name,
    }
  }

  /// Constructs a mandatory AAD scope using a UTF-8 key or host name.
  #[inline]
  #[must_use]
  pub const fn with_str(tenant_id: u64, table_id: u64, key_name: &'a str) -> Self {
    Self::new(tenant_id, table_id, key_name.as_bytes())
  }
}

/// Decoded header prefix of a compact sealed secret envelope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SecretHeader {
  /// Envelope format version (`SECRET_FORMAT_VER`).
  pub fmt_ver: u8,
  /// AEAD algorithm protecting the secret payload.
  pub alg: AeadAlg,
  /// Explicit master key version used to derive the per-envelope subkey.
  pub key_ver: u32,
  /// Random 96-bit per-envelope nonce / HKDF salt.
  pub nonce: [u8; CHUNK_NONCE_LEN],
}

impl SecretHeader {
  /// Decodes and validates the 22-byte [`SecretHeader`] prefix of a sealed secret envelope.
  pub fn decode(raw: &[u8]) -> Result<Self, Error> {
    let hdr = raw.get(..SECRET_HDR_LEN).ok_or(Error::Truncated)?;
    if hdr.get(..4) != Some(SECRET_MAGIC.as_slice()) || hdr[4] != SECRET_FORMAT_VER {
      return Err(Error::InvalidEnvelope);
    }
    let alg = AeadAlg::from_tag(hdr[5])?;
    let key_ver = u32::from_be_bytes([hdr[6], hdr[7], hdr[8], hdr[9]]);
    let nonce: [u8; CHUNK_NONCE_LEN] = hdr[10..SECRET_HDR_LEN]
      .try_into()
      .map_err(|_| Error::InvalidEnvelope)?;
    Ok(Self {
      fmt_ver: SECRET_FORMAT_VER,
      alg,
      key_ver,
      nonce,
    })
  }
}

/// Inspects a sealed secret envelope header and returns its `key_ver` without decrypting.
pub fn peek_secret_key_ver(sealed: &[u8]) -> Result<u32, Error> {
  Ok(SecretHeader::decode(sealed)?.key_ver)
}

/// Seals `plain` with AES-256-GCM under `(master_key, key_ver)` and mandatory `scope` AAD.
pub fn seal_secret(
  master_key: &[u8; 32],
  key_ver: u32,
  scope: SecretScope<'_>,
  plain: &[u8],
) -> Result<Vec<u8>, Error> {
  seal_secret_with_alg(AeadAlg::Aes256Gcm, master_key, key_ver, scope, plain)
}

/// Seals `plain` with `alg` under `(master_key, key_ver)` and mandatory `scope` AAD.
pub fn seal_secret_with_alg(
  alg: AeadAlg,
  master_key: &[u8; 32],
  key_ver: u32,
  scope: SecretScope<'_>,
  plain: &[u8],
) -> Result<Vec<u8>, Error> {
  let total = SECRET_OVERHEAD
    .checked_add(plain.len())
    .ok_or(Error::ArithmeticOverflow)?;
  let mut out = Vec::with_capacity(total);
  seal_secret_into(alg, master_key, key_ver, scope, plain, &mut out)?;
  Ok(out)
}

/// Seals `plain` directly into `out`, appending `header(22) || ct || tag(16)`.
///
/// Uses a fresh 96-bit CSPRNG nonce to derive a per-envelope 256-bit subkey via HKDF-SHA256
/// and wipes intermediate key material before returning.
pub fn seal_secret_into(
  alg: AeadAlg,
  master_key: &[u8; 32],
  key_ver: u32,
  scope: SecretScope<'_>,
  plain: &[u8],
  out: &mut Vec<u8>,
) -> Result<(), Error> {
  let need = SECRET_OVERHEAD
    .checked_add(plain.len())
    .ok_or(Error::ArithmeticOverflow)?;
  out.reserve(need);

  let mut nonce = Zeroizing::new([0_u8; CHUNK_NONCE_LEN]);
  fill_random(&mut *nonce)?;
  let aead_key = derive_secret_key(master_key, alg, key_ver, &nonce)?;

  let mark = out.len();
  out.extend_from_slice(SECRET_MAGIC);
  out.push(SECRET_FORMAT_VER);
  out.push(alg.tag());
  out.extend_from_slice(&key_ver.to_be_bytes());
  out.extend_from_slice(&*nonce);

  let res = with_secret_aad(alg, key_ver, scope, |aad| {
    aead_key.seal_ct_tag_into(*nonce, aad, plain, out)
  });
  wipe_bytes(&mut *nonce);
  if res.is_err() {
    wipe_bytes(&mut out[mark..]);
    out.truncate(mark);
  }
  res
}

/// Opens a sealed secret envelope verifying `key_ver` and mandatory `scope` AAD.
///
/// Returns the plaintext wrapped in [`Zeroizing`] so it is automatically wiped on drop.
pub fn open_secret(
  master_key: &[u8; 32],
  key_ver: u32,
  scope: SecretScope<'_>,
  sealed: &[u8],
) -> Result<Zeroizing<Vec<u8>>, Error> {
  let hdr = SecretHeader::decode(sealed)?;
  if hdr.key_ver != key_ver {
    return Err(Error::UnknownKeyVersion(hdr.key_ver));
  }
  let ct_and_tag = sealed.get(SECRET_HDR_LEN..).ok_or(Error::Truncated)?;
  if ct_and_tag.len() < CHUNK_TAG_LEN {
    return Err(Error::Truncated);
  }
  let mut plain = Zeroizing::new(Vec::with_capacity(ct_and_tag.len() - CHUNK_TAG_LEN));
  open_header_payload(&hdr, master_key, scope, ct_and_tag, &mut plain)?;
  Ok(plain)
}

/// Opens a sealed secret envelope by resolving `hdr.key_ver` through `lookup`.
///
/// Supports multi-version master-key rotation while binding `key_ver` and `scope` into both
/// HKDF key derivation and AEAD AAD.
pub fn open_secret_with<'a>(
  scope: SecretScope<'_>,
  sealed: &[u8],
  lookup: impl FnOnce(u32) -> Option<&'a [u8; 32]>,
) -> Result<Zeroizing<Vec<u8>>, Error> {
  let hdr = SecretHeader::decode(sealed)?;
  let ct_and_tag = sealed.get(SECRET_HDR_LEN..).ok_or(Error::Truncated)?;
  if ct_and_tag.len() < CHUNK_TAG_LEN {
    return Err(Error::Truncated);
  }
  let master_key = lookup(hdr.key_ver).ok_or(Error::UnknownKeyVersion(hdr.key_ver))?;
  let mut plain = Zeroizing::new(Vec::with_capacity(ct_and_tag.len() - CHUNK_TAG_LEN));
  open_header_payload(&hdr, master_key, scope, ct_and_tag, &mut plain)?;
  Ok(plain)
}

/// Opens a sealed secret envelope directly into caller-owned `out`, wiping partial output on error.
pub fn open_secret_into<'a>(
  scope: SecretScope<'_>,
  sealed: &[u8],
  out: &mut Vec<u8>,
  lookup: impl FnOnce(u32) -> Option<&'a [u8; 32]>,
) -> Result<(), Error> {
  let hdr = SecretHeader::decode(sealed)?;
  let ct_and_tag = sealed.get(SECRET_HDR_LEN..).ok_or(Error::Truncated)?;
  if ct_and_tag.len() < CHUNK_TAG_LEN {
    return Err(Error::Truncated);
  }
  let master_key = lookup(hdr.key_ver).ok_or(Error::UnknownKeyVersion(hdr.key_ver))?;
  open_header_payload(&hdr, master_key, scope, ct_and_tag, out)
}

fn open_header_payload(
  hdr: &SecretHeader,
  master_key: &[u8; 32],
  scope: SecretScope<'_>,
  ct_and_tag: &[u8],
  out: &mut Vec<u8>,
) -> Result<(), Error> {
  let aead_key = derive_secret_key(master_key, hdr.alg, hdr.key_ver, &hdr.nonce)?;
  with_secret_aad(hdr.alg, hdr.key_ver, scope, |aad| {
    aead_key.open_ct_tag_into(hdr.nonce, aad, ct_and_tag, out)
  })
}

fn derive_secret_key(
  master_key: &[u8; 32],
  alg: AeadAlg,
  key_ver: u32,
  nonce: &[u8; CHUNK_NONCE_LEN],
) -> Result<AeadKey, Error> {
  let salt = Salt::new(HKDF_SHA256, nonce);
  let prk = salt.extract(master_key);
  let hdr_info = [SECRET_FORMAT_VER, alg.tag()];
  let ver_bytes = key_ver.to_be_bytes();
  let info: [&[u8]; 3] = [SECRET_DOMAIN_V1, &hdr_info, &ver_bytes];
  let okm = prk
    .expand(&info, HKDF_SHA256)
    .map_err(|_| Error::CryptoFailed)?;
  let mut derived = Zeroizing::new([0_u8; 32]);
  okm.fill(&mut *derived).map_err(|_| Error::CryptoFailed)?;
  let key = AeadKey::new(alg, &derived);
  wipe_bytes(&mut *derived);
  key
}

fn with_secret_aad<R>(
  alg: AeadAlg,
  key_ver: u32,
  scope: SecretScope<'_>,
  f: impl FnOnce(&[u8]) -> R,
) -> R {
  let total_len = SECRET_AAD_FIXED_LEN.saturating_add(scope.key_name.len());
  if total_len <= STACK_SECRET_AAD_LIMIT {
    let mut stack = [0_u8; STACK_SECRET_AAD_LIMIT];
    write_secret_aad_into(&mut stack[..total_len], alg, key_ver, scope);
    return f(&stack[..total_len]);
  }
  let mut heap = vec![0_u8; total_len];
  write_secret_aad_into(&mut heap, alg, key_ver, scope);
  f(&heap)
}

fn write_secret_aad_into(dst: &mut [u8], alg: AeadAlg, key_ver: u32, scope: SecretScope<'_>) {
  dst[0..20].copy_from_slice(SECRET_DOMAIN_V1);
  dst[20] = SECRET_FORMAT_VER;
  dst[21] = alg.tag();
  dst[22..26].copy_from_slice(&key_ver.to_be_bytes());
  dst[26..34].copy_from_slice(&scope.tenant_id.to_be_bytes());
  dst[34..42].copy_from_slice(&scope.table_id.to_be_bytes());
  dst[42..50].copy_from_slice(&(scope.key_name.len() as u64).to_be_bytes());
  dst[50..].copy_from_slice(scope.key_name);
}

#[inline]
fn wipe_bytes(buf: &mut [u8]) {
  buf.zeroize();
}
