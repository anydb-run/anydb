//! `CENV v2` envelope wrapping with 32-bit `kek_id`/`enc_key_ver`, `tenant_id`, and RFC 5649 AES-KWP.

use ring::hkdf::{HKDF_SHA256, Salt};
use zeroize::{Zeroize, Zeroizing};

use crate::{
  aead::{AeadAlg, AeadKey, CHUNK_NONCE_LEN, CHUNK_TAG_LEN},
  envelope::Dek,
  error::Error,
  kwp::{KWP_WRAPPED_DEK_LEN, aes_kwp_unwrap_32, aes_kwp_wrap_32},
};

/// Magic bytes shared with `CENV` envelope headers.
pub const CENV_V2_MAGIC: &[u8; 4] = b"CENV";

/// Envelope binary format version `2`.
pub const CENV_V2_FORMAT_VER: u8 = 2;

/// Fixed prefix byte width of [`CenvV2Header`]:
/// `magic(4) | ver(1) | alg_tag(1) | flags(2) | tenant_id(8) | kek_id(4) | enc_key_ver(4) | wrapped_len(2)`.
pub const CENV_V2_PREFIX_LEN: usize = 26;

/// Algorithm tag identifying RFC 5649 AES-256-KWP compact 40-byte DEK wrapping.
pub const CENV_V2_ALG_AES256_KWP: u8 = 3;

const CENV_V2_DOMAIN: &[u8] = b"anydb/cenv/v2";
const CENV_V2_SECRET_DOMAIN: &[u8] = b"anydb/cenv/secret/v2";
const ZERO_NONCE: [u8; CHUNK_NONCE_LEN] = [0_u8; CHUNK_NONCE_LEN];

/// `CENV v2` metadata binding a wrapped DEK to tenant, 32-bit `kek_id`, and 32-bit `enc_key_ver`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CenvV2Header {
  /// Non-zero wrapping algorithm tag (`CENV_V2_ALG_AES256_KWP` or provider KMS tag).
  pub alg_tag: u8,
  /// Envelope flags (`0` by default).
  pub flags: u16,
  /// Owning tenant namespace bound into wrapping derivation and verification.
  pub tenant_id: u64,
  /// 32-bit KEK identifier.
  pub kek_id: u32,
  /// 32-bit encryption key version under `kek_id`.
  pub enc_key_ver: u32,
  /// Compact wrapped DEK ciphertext (`40` bytes for AES-256-KWP on a 32-byte DEK).
  pub wrapped_dek: Vec<u8>,
}

impl CenvV2Header {
  /// Serializes this `CENV v2` header into canonical little-endian wire bytes.
  pub fn encode(&self) -> Result<Vec<u8>, Error> {
    if self.alg_tag == 0 || self.flags != 0 || self.wrapped_dek.is_empty() {
      return Err(Error::InvalidEnvelope);
    }
    let wlen = u16::try_from(self.wrapped_dek.len()).map_err(|_| Error::InvalidEnvelope)?;
    let total = CENV_V2_PREFIX_LEN
      .checked_add(usize::from(wlen))
      .ok_or(Error::ArithmeticOverflow)?;
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(CENV_V2_MAGIC);
    out.push(CENV_V2_FORMAT_VER);
    out.push(self.alg_tag);
    out.extend_from_slice(&self.flags.to_le_bytes());
    out.extend_from_slice(&self.tenant_id.to_le_bytes());
    out.extend_from_slice(&self.kek_id.to_le_bytes());
    out.extend_from_slice(&self.enc_key_ver.to_le_bytes());
    out.extend_from_slice(&wlen.to_le_bytes());
    out.extend_from_slice(&self.wrapped_dek);
    Ok(out)
  }

  /// Decodes a `CENV v2` header prefix from `raw`, returning `(header, consumed_len)`.
  pub fn decode_prefix(raw: &[u8]) -> Result<(Self, usize), Error> {
    let prefix = raw.get(..CENV_V2_PREFIX_LEN).ok_or(Error::Truncated)?;
    if prefix.get(..4) != Some(CENV_V2_MAGIC.as_slice()) || prefix[4] != CENV_V2_FORMAT_VER {
      return Err(Error::InvalidEnvelope);
    }
    let alg_tag = prefix[5];
    if alg_tag == 0 {
      return Err(Error::InvalidEnvelope);
    }
    let flags = u16::from_le_bytes([prefix[6], prefix[7]]);
    if flags != 0 {
      return Err(Error::InvalidEnvelope);
    }
    let tenant_id = u64::from_le_bytes([
      prefix[8], prefix[9], prefix[10], prefix[11], prefix[12], prefix[13], prefix[14], prefix[15],
    ]);
    let kek_id = u32::from_le_bytes([prefix[16], prefix[17], prefix[18], prefix[19]]);
    let enc_key_ver = u32::from_le_bytes([prefix[20], prefix[21], prefix[22], prefix[23]]);
    let wlen = usize::from(u16::from_le_bytes([prefix[24], prefix[25]]));
    if wlen == 0 {
      return Err(Error::InvalidEnvelope);
    }
    let end = CENV_V2_PREFIX_LEN
      .checked_add(wlen)
      .ok_or(Error::InvalidEnvelope)?;
    let wrapped = raw.get(CENV_V2_PREFIX_LEN..end).ok_or(Error::Truncated)?;
    Ok((
      Self {
        alg_tag,
        flags,
        tenant_id,
        kek_id,
        enc_key_ver,
        wrapped_dek: wrapped.to_vec(),
      },
      end,
    ))
  }

  /// Strictly decodes a standalone `CENV v2` header, rejecting trailing bytes.
  pub fn decode(raw: &[u8]) -> Result<Self, Error> {
    let (hdr, used) = Self::decode_prefix(raw)?;
    if used != raw.len() {
      return Err(Error::InvalidEnvelope);
    }
    Ok(hdr)
  }
}

/// Multi-KEK, multi-version `CENV v2` local DEK wrapper backed by HKDF-SHA256 + RFC 5649 AES-KWP.
#[derive(Debug, Clone)]
pub struct CenvV2Wrapper {
  active_kek_id: u32,
  active_key_ver: u32,
  keys: Vec<(u32, u32, Dek)>,
}

impl CenvV2Wrapper {
  /// Creates a `CENV v2` wrapper initialized with `(kek_id, enc_key_ver)` and its 256-bit key.
  pub fn new(kek_id: u32, enc_key_ver: u32, key: [u8; 32]) -> Self {
    Self {
      active_kek_id: kek_id,
      active_key_ver: enc_key_ver,
      keys: vec![(kek_id, enc_key_ver, Dek::from_bytes(key))],
    }
  }

  /// Registers a historical `(kek_id, enc_key_ver)` master key for unwrap / rotation.
  pub fn add_legacy_key(
    &mut self,
    kek_id: u32,
    enc_key_ver: u32,
    key: [u8; 32],
  ) -> Result<(), Error> {
    if self
      .keys
      .iter()
      .any(|(k, v, _)| *k == kek_id && *v == enc_key_ver)
    {
      return Err(Error::DuplicateKeyVersion(enc_key_ver));
    }
    self.keys.push((kek_id, enc_key_ver, Dek::from_bytes(key)));
    Ok(())
  }

  /// Registers and activates `(kek_id, enc_key_ver)` for subsequent DEK wraps.
  pub fn set_active_key(
    &mut self,
    kek_id: u32,
    enc_key_ver: u32,
    key: [u8; 32],
  ) -> Result<(), Error> {
    self.add_legacy_key(kek_id, enc_key_ver, key)?;
    self.active_kek_id = kek_id;
    self.active_key_ver = enc_key_ver;
    Ok(())
  }

  /// Returns the currently active `(kek_id)` used for wrapping.
  #[must_use]
  pub const fn active_kek_id(&self) -> u32 {
    self.active_kek_id
  }

  /// Returns the currently active `enc_key_ver` used for wrapping.
  #[must_use]
  pub const fn active_key_ver(&self) -> u32 {
    self.active_key_ver
  }

  /// Registers or updates `(kek_id, enc_key_ver)` and optionally switches it to active.
  pub fn upsert_key(&mut self, kek_id: u32, enc_key_ver: u32, key: [u8; 32], make_active: bool) {
    if let Some((_, _, slot)) = self
      .keys
      .iter_mut()
      .find(|(k, v, _)| *k == kek_id && *v == enc_key_ver)
    {
      *slot = Dek::from_bytes(key);
    } else {
      self.keys.push((kek_id, enc_key_ver, Dek::from_bytes(key)));
    }
    if make_active {
      self.active_kek_id = kek_id;
      self.active_key_ver = enc_key_ver;
    }
  }

  /// Switches the active wrapping key to an already-registered `(kek_id, enc_key_ver)`.
  pub fn promote_key(&mut self, kek_id: u32, enc_key_ver: u32) -> Result<(), Error> {
    if self.lookup(kek_id, enc_key_ver).is_ok() {
      self.active_kek_id = kek_id;
      self.active_key_ver = enc_key_ver;
      Ok(())
    } else {
      Err(Error::UnknownKeyVersion(enc_key_ver))
    }
  }

  /// Retires and zeroizes a non-active `(kek_id, enc_key_ver)` key.
  pub fn retire_key(&mut self, kek_id: u32, enc_key_ver: u32) -> Result<(), Error> {
    if kek_id == self.active_kek_id && enc_key_ver == self.active_key_ver {
      return Err(Error::ActiveKeyVersion(enc_key_ver));
    }
    let pos = self
      .keys
      .iter()
      .position(|(k, v, _)| *k == kek_id && *v == enc_key_ver)
      .ok_or(Error::UnknownKeyVersion(enc_key_ver))?;
    drop(self.keys.swap_remove(pos));
    Ok(())
  }

  /// Wraps a 256-bit DEK under the currently active `(kek_id, enc_key_ver)`.
  pub fn wrap_dek(
    &self,
    tenant_id: u64,
    aad: &[u8],
    dek: &[u8; 32],
  ) -> Result<CenvV2Header, Error> {
    self.wrap_dek_with(self.active_kek_id, self.active_key_ver, tenant_id, aad, dek)
  }

  /// Wraps a 256-bit DEK using an explicit registered `(kek_id, enc_key_ver)`.
  pub fn wrap_dek_with(
    &self,
    kek_id: u32,
    enc_key_ver: u32,
    tenant_id: u64,
    aad: &[u8],
    dek: &[u8; 32],
  ) -> Result<CenvV2Header, Error> {
    let master = self.lookup(kek_id, enc_key_ver)?;
    wrap_dek_with_master(master.as_bytes(), tenant_id, kek_id, enc_key_ver, aad, dek)
  }

  /// Metadata-only KEK rotation: unwraps `env` under `old_aad` and re-wraps under `target`
  /// (or the currently active `(kek_id, enc_key_ver)` when `target` is `None`) with `new_aad`.
  pub fn rewrap_dek(
    &self,
    tenant_id: u64,
    old_aad: &[u8],
    new_aad: &[u8],
    env: &CenvV2Header,
    target: Option<(u32, u32)>,
  ) -> Result<CenvV2Header, Error> {
    let dek = self.unwrap_dek(tenant_id, old_aad, env)?;
    let (kek_id, enc_key_ver) = match target {
      Some(pair) => pair,
      None => (self.active_kek_id, self.active_key_ver),
    };
    self.wrap_dek_with(kek_id, enc_key_ver, tenant_id, new_aad, dek.as_bytes())
  }

  /// Unwraps a `CenvV2Header` under `(tenant_id, aad)` into a zeroized [`Dek`].
  pub fn unwrap_dek(&self, tenant_id: u64, aad: &[u8], env: &CenvV2Header) -> Result<Dek, Error> {
    if env.tenant_id != tenant_id || env.alg_tag != CENV_V2_ALG_AES256_KWP {
      return Err(Error::AuthFailed);
    }
    let master = self.lookup(env.kek_id, env.enc_key_ver)?;
    unwrap_dek_with_master(master.as_bytes(), tenant_id, aad, env)
  }

  fn lookup(&self, kek_id: u32, enc_key_ver: u32) -> Result<&Dek, Error> {
    self
      .keys
      .iter()
      .find(|(k, v, _)| *k == kek_id && *v == enc_key_ver)
      .map(|(_, _, d)| d)
      .ok_or(Error::UnknownKeyVersion(enc_key_ver))
  }
}

fn derive_scoped_kwp_key(
  master_key: &[u8; 32],
  tenant_id: u64,
  kek_id: u32,
  enc_key_ver: u32,
  flags: u16,
  aad: &[u8],
) -> Result<Zeroizing<[u8; 32]>, Error> {
  let tenant_bytes = tenant_id.to_le_bytes();
  let kek_bytes = kek_id.to_le_bytes();
  let ver_bytes = enc_key_ver.to_le_bytes();
  let flag_bytes = flags.to_le_bytes();
  let salt = Salt::new(HKDF_SHA256, &tenant_bytes);
  let prk = salt.extract(master_key);
  let info: [&[u8]; 5] = [CENV_V2_DOMAIN, &kek_bytes, &ver_bytes, &flag_bytes, aad];
  let okm = prk
    .expand(&info, HKDF_SHA256)
    .map_err(|_| Error::CryptoFailed)?;
  let mut scoped = Zeroizing::new([0_u8; 32]);
  okm.fill(&mut *scoped).map_err(|_| Error::CryptoFailed)?;
  Ok(scoped)
}

fn wrap_dek_with_master(
  master_key: &[u8; 32],
  tenant_id: u64,
  kek_id: u32,
  enc_key_ver: u32,
  aad: &[u8],
  dek: &[u8; 32],
) -> Result<CenvV2Header, Error> {
  let flags = 0_u16;
  let scoped = derive_scoped_kwp_key(master_key, tenant_id, kek_id, enc_key_ver, flags, aad)?;
  let wrapped = aes_kwp_wrap_32(&scoped, dek);
  Ok(CenvV2Header {
    alg_tag: CENV_V2_ALG_AES256_KWP,
    flags,
    tenant_id,
    kek_id,
    enc_key_ver,
    wrapped_dek: wrapped.to_vec(),
  })
}

fn unwrap_dek_with_master(
  master_key: &[u8; 32],
  tenant_id: u64,
  aad: &[u8],
  env: &CenvV2Header,
) -> Result<Dek, Error> {
  if env.tenant_id != tenant_id || env.alg_tag != CENV_V2_ALG_AES256_KWP {
    return Err(Error::AuthFailed);
  }
  let wrapped_arr: &[u8; KWP_WRAPPED_DEK_LEN] = env
    .wrapped_dek
    .as_slice()
    .try_into()
    .map_err(|_| Error::InvalidEnvelope)?;
  let scoped = derive_scoped_kwp_key(
    master_key,
    tenant_id,
    env.kek_id,
    env.enc_key_ver,
    env.flags,
    aad,
  )?;
  aes_kwp_unwrap_32(&scoped, wrapped_arr)
}

/// Seals a control-plane secret under `CENV v2` (40 B AES-KWP DEK wrap + AES-256-GCM payload).
///
/// Replaces legacy custom CTR+HMAC envelopes (`ADK1`) with unified `CENV v2` wrapping
/// carrying 32-bit `kek_id`/`enc_key_ver` and `tenant_id` binding.
pub fn seal_cenv_v2_secret(
  master_key: &[u8; 32],
  tenant_id: u64,
  kek_id: u32,
  enc_key_ver: u32,
  aad: &[u8],
  plain: &[u8],
) -> Result<Vec<u8>, Error> {
  let dek = Dek::generate()?;
  let env = wrap_dek_with_master(
    master_key,
    tenant_id,
    kek_id,
    enc_key_ver,
    aad,
    dek.as_bytes(),
  )?;
  let hdr_bytes = env.encode()?;

  let total = hdr_bytes
    .len()
    .checked_add(plain.len())
    .and_then(|n| n.checked_add(CHUNK_TAG_LEN))
    .ok_or(Error::ArithmeticOverflow)?;
  let mut out = Vec::with_capacity(total);
  out.extend_from_slice(&hdr_bytes);

  let aead_key = AeadKey::new(AeadAlg::Aes256Gcm, dek.as_bytes())?;
  let mut full_aad = Vec::with_capacity(CENV_V2_SECRET_DOMAIN.len() + hdr_bytes.len() + aad.len());
  full_aad.extend_from_slice(CENV_V2_SECRET_DOMAIN);
  full_aad.extend_from_slice(&hdr_bytes);
  full_aad.extend_from_slice(aad);
  if let Err(err) = aead_key.seal_ct_tag_into(ZERO_NONCE, &full_aad, plain, &mut out) {
    out.zeroize();
    return Err(err);
  }
  Ok(out)
}

/// Opens a control-plane secret sealed by [`seal_cenv_v2_secret`], verifying `tenant_id` and `aad`.
pub fn open_cenv_v2_secret<'a>(
  tenant_id: u64,
  aad: &[u8],
  sealed: &[u8],
  lookup: impl FnOnce(u32, u32) -> Option<&'a [u8; 32]>,
) -> Result<Zeroizing<Vec<u8>>, Error> {
  let (env, hdr_len) = CenvV2Header::decode_prefix(sealed)?;
  if env.tenant_id != tenant_id {
    return Err(Error::AuthFailed);
  }
  let ct_and_tag = sealed.get(hdr_len..).ok_or(Error::Truncated)?;
  if ct_and_tag.len() < CHUNK_TAG_LEN {
    return Err(Error::Truncated);
  }
  let master =
    lookup(env.kek_id, env.enc_key_ver).ok_or(Error::UnknownKeyVersion(env.enc_key_ver))?;
  let dek = unwrap_dek_with_master(master, tenant_id, aad, &env)?;

  let aead_key = AeadKey::new(AeadAlg::Aes256Gcm, dek.as_bytes())?;
  let hdr_bytes = &sealed[..hdr_len];
  let mut full_aad = Vec::with_capacity(CENV_V2_SECRET_DOMAIN.len() + hdr_bytes.len() + aad.len());
  full_aad.extend_from_slice(CENV_V2_SECRET_DOMAIN);
  full_aad.extend_from_slice(hdr_bytes);
  full_aad.extend_from_slice(aad);

  let mut plain = Zeroizing::new(Vec::with_capacity(ct_and_tag.len() - CHUNK_TAG_LEN));
  aead_key.open_ct_tag_into(ZERO_NONCE, &full_aad, ct_and_tag, &mut plain)?;
  Ok(plain)
}
