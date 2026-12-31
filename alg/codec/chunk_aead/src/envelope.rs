//! Envelope data encryption key (DEK) primitives and HKDF key-wrapping abstractions.

use core::{fmt, ops::Deref};

use ring::hkdf::{HKDF_SHA256, Salt};
use zeroize::{Zeroize, Zeroizing};

use crate::{
  aead::{AeadAlg, AeadKey, CHUNK_NONCE_LEN, CHUNK_TAG_LEN, fill_random, with_aad_suffix},
  error::Error,
};

/// Magic prefix for serialized [`EnvelopeHeader`] payloads.
const ENV_MAGIC: &[u8; 4] = b"CENV";

/// Envelope binary format and KDF scheme version (`1`).
pub const ENV_FORMAT_VER: u8 = 1;

/// Domain separation label bound into HKDF info and AEAD AAD for v1 DEK wrapping.
const ENV_DOMAIN_V1: &[u8] = b"chunk_aead/dek/v1";

/// Fixed prefix length of [`EnvelopeHeader`] (`magic(4) || ver(1) || alg(1) || key_ver(4) || len(2)`).
pub const ENV_HDR_PREFIX_LEN: usize = 12;

/// Random HKDF salt length prepended to each locally wrapped DEK (`32` bytes).
pub const WRAP_SALT_LEN: usize = 32;

/// Fixed byte length of a locally wrapped DEK (`salt(32) || ct(32) || tag(16)`).
pub const WRAP_DEK_LEN: usize = WRAP_SALT_LEN + 32 + CHUNK_TAG_LEN;

/// Fixed zero nonce used with single-use HKDF-derived wrapping keys.
const ZERO_NONCE: [u8; CHUNK_NONCE_LEN] = [0u8; CHUNK_NONCE_LEN];

/// Redacted, auto-zeroized 256-bit data encryption key (DEK).
#[derive(Clone, PartialEq, Eq)]
pub struct Dek(Zeroizing<[u8; 32]>);

impl fmt::Debug for Dek {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Dek([REDACTED])")
  }
}

impl Deref for Dek {
  type Target = [u8; 32];

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

impl AsRef<[u8; 32]> for Dek {
  #[inline]
  fn as_ref(&self) -> &[u8; 32] {
    &self.0
  }
}

impl AsRef<[u8]> for Dek {
  #[inline]
  fn as_ref(&self) -> &[u8] {
    &self.0[..]
  }
}

impl Dek {
  /// Generates a fresh random 256-bit DEK from the OS CSPRNG.
  pub fn generate() -> Result<Self, Error> {
    let mut raw = Zeroizing::new([0u8; 32]);
    fill_random(&mut *raw)?;
    Ok(Self(raw))
  }

  /// Wraps existing raw key bytes in a zeroized [`Dek`], scrubbing `bytes` on return.
  #[must_use]
  pub fn from_bytes(mut bytes: [u8; 32]) -> Self {
    let dek = Self(Zeroizing::new(bytes));
    bytes.zeroize();
    dek
  }

  /// Borrows the raw 256-bit key bytes.
  #[must_use]
  pub fn as_bytes(&self) -> &[u8; 32] {
    &self.0
  }
}

/// Persisted envelope metadata binding a wrapped DEK to its wrapping scheme and key version.
///
/// `alg_tag` is a non-zero wrapping scheme identifier (`1`/`2` for local AEAD ciphers, or
/// provider-defined non-zero tags for external KMS [`KeyWrapper`] implementations).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnvelopeHeader {
  /// Non-zero wrapping cipher or KMS scheme identifier tag.
  pub alg_tag: u8,
  /// Wrapping master key or KMS key version.
  pub key_ver: u32,
  /// Non-empty ciphertext of the wrapped 32-byte DEK.
  pub wrapped_dek: Vec<u8>,
}

impl EnvelopeHeader {
  /// Serializes this envelope header (`magic(4) || ver(1) || alg_tag(1) || key_ver(4) || len(2) || wrapped`).
  pub fn encode(&self) -> Result<Vec<u8>, Error> {
    if self.alg_tag == 0 || self.wrapped_dek.is_empty() {
      return Err(Error::InvalidEnvelope);
    }
    let wlen = u16::try_from(self.wrapped_dek.len()).map_err(|_| Error::InvalidEnvelope)?;
    let mut out = Vec::with_capacity(ENV_HDR_PREFIX_LEN + usize::from(wlen));
    out.extend_from_slice(ENV_MAGIC);
    out.push(ENV_FORMAT_VER);
    out.push(self.alg_tag);
    out.extend_from_slice(&self.key_ver.to_be_bytes());
    out.extend_from_slice(&wlen.to_be_bytes());
    out.extend_from_slice(&self.wrapped_dek);
    Ok(out)
  }

  /// Decodes and validates a serialized [`EnvelopeHeader`], rejecting unknown format versions,
  /// zero `alg_tag`, empty payloads, or trailing garbage.
  pub fn decode(raw: &[u8]) -> Result<Self, Error> {
    if raw.len() < ENV_HDR_PREFIX_LEN
      || raw.get(..4) != Some(ENV_MAGIC.as_slice())
      || raw[4] != ENV_FORMAT_VER
    {
      return Err(Error::InvalidEnvelope);
    }
    let alg_tag = raw[5];
    if alg_tag == 0 {
      return Err(Error::InvalidEnvelope);
    }
    let key_ver = u32::from_be_bytes([raw[6], raw[7], raw[8], raw[9]]);
    let wlen = usize::from(u16::from_be_bytes([raw[10], raw[11]]));
    if wlen == 0 {
      return Err(Error::InvalidEnvelope);
    }
    let expect_len = ENV_HDR_PREFIX_LEN
      .checked_add(wlen)
      .ok_or(Error::InvalidEnvelope)?;
    if raw.len() != expect_len {
      return Err(Error::InvalidEnvelope);
    }
    Ok(Self {
      alg_tag,
      key_ver,
      wrapped_dek: raw[ENV_HDR_PREFIX_LEN..].to_vec(),
    })
  }
}

/// Abstract key-wrapping contract for local master keys (SSE-S3) or external KMS providers.
pub trait KeyWrapper {
  /// Provider-specific error type.
  type Error;

  /// Wraps a 256-bit DEK under `aad` context binding and returns its envelope metadata.
  fn wrap_dek(&self, aad: &[u8], dek: &[u8; 32]) -> Result<EnvelopeHeader, Self::Error>;

  /// Unwraps a persisted [`EnvelopeHeader`] under the same `aad` context into a [`Dek`].
  fn unwrap_dek(&self, aad: &[u8], env: &EnvelopeHeader) -> Result<Dek, Self::Error>;
}

/// Versioned local master-key wrapper deriving per-envelope single-use KEKs via HKDF-SHA256.
///
/// Each `wrap_dek` generates a fresh 256-bit random salt and derives a single-use 256-bit KEK
/// domain-separated with `chunk_aead/dek/v1` and bound to `(ENV_FORMAT_VER, alg_tag, key_ver, aad)`,
/// elevating safe invocations per master key version far beyond the 96-bit random GCM nonce
/// birthday bound (`2^32`).
#[derive(Debug, Clone)]
pub struct LocalKeyWrapper {
  alg: AeadAlg,
  active_ver: u32,
  keys: Vec<(u32, Dek)>,
}

impl LocalKeyWrapper {
  /// Creates a local master-key wrapper initialized with `active_ver` and its 256-bit key.
  pub fn new(alg: AeadAlg, active_ver: u32, active_key: [u8; 32]) -> Result<Self, Error> {
    Ok(Self {
      alg,
      active_ver,
      keys: vec![(active_ver, Dek::from_bytes(active_key))],
    })
  }

  /// Registers an additional master-key version for unwrap compatibility or promotion.
  pub fn add_legacy_key(&mut self, key_ver: u32, key: [u8; 32]) -> Result<(), Error> {
    if self.keys.iter().any(|(v, _)| *v == key_ver) {
      return Err(Error::DuplicateKeyVersion(key_ver));
    }
    self.keys.push((key_ver, Dek::from_bytes(key)));
    Ok(())
  }

  /// Registers and activates a new master-key version for subsequent wraps.
  pub fn set_active_key(&mut self, key_ver: u32, key: [u8; 32]) -> Result<(), Error> {
    self.add_legacy_key(key_ver, key)?;
    self.active_ver = key_ver;
    Ok(())
  }

  /// Switches the active wrapping version to an already-registered key version.
  pub fn promote_key(&mut self, key_ver: u32) -> Result<(), Error> {
    let _ = self.key_for_version(key_ver)?;
    self.active_ver = key_ver;
    Ok(())
  }

  /// Retires and zeroizes a non-active historical master-key version.
  pub fn retire_key(&mut self, key_ver: u32) -> Result<(), Error> {
    if key_ver == self.active_ver {
      return Err(Error::ActiveKeyVersion(key_ver));
    }
    let pos = self
      .keys
      .iter()
      .position(|(v, _)| *v == key_ver)
      .ok_or(Error::UnknownKeyVersion(key_ver))?;
    let _ = self.keys.swap_remove(pos);
    Ok(())
  }

  /// Returns the currently active wrapping key version.
  #[must_use]
  pub const fn active_ver(&self) -> u32 {
    self.active_ver
  }

  /// Returns the AEAD algorithm used for DEK wrapping.
  #[must_use]
  pub const fn alg(&self) -> AeadAlg {
    self.alg
  }

  fn key_for_version(&self, key_ver: u32) -> Result<&Dek, Error> {
    self
      .keys
      .iter()
      .find(|(v, _)| *v == key_ver)
      .map(|(_, k)| k)
      .ok_or(Error::UnknownKeyVersion(key_ver))
  }

  fn derive_one_time_kek(
    &self,
    master_key: &Dek,
    salt_bytes: &[u8; WRAP_SALT_LEN],
    alg_tag: u8,
    key_ver: u32,
    aad: &[u8],
  ) -> Result<AeadKey, Error> {
    let salt = Salt::new(HKDF_SHA256, salt_bytes);
    let prk = salt.extract(master_key.as_bytes());
    let ver_bytes = key_ver.to_be_bytes();
    let tag_bytes = [ENV_FORMAT_VER, alg_tag];
    let info: [&[u8]; 4] = [ENV_DOMAIN_V1, &tag_bytes, &ver_bytes, aad];
    let okm = prk
      .expand(&info, HKDF_SHA256)
      .map_err(|_| Error::CryptoFailed)?;
    let mut kek = Zeroizing::new([0u8; 32]);
    okm.fill(&mut *kek).map_err(|_| Error::CryptoFailed)?;
    AeadKey::new(self.alg, &kek)
  }
}

impl KeyWrapper for LocalKeyWrapper {
  type Error = Error;

  fn wrap_dek(&self, aad: &[u8], dek: &[u8; 32]) -> Result<EnvelopeHeader, Error> {
    let master_key = self.key_for_version(self.active_ver)?;
    let alg_tag = self.alg.tag();
    let key_ver = self.active_ver;
    let mut salt_bytes = [0u8; WRAP_SALT_LEN];
    fill_random(&mut salt_bytes)?;
    let kek = self.derive_one_time_kek(master_key, &salt_bytes, alg_tag, key_ver, aad)?;

    let mut wrapped_dek = Vec::with_capacity(WRAP_DEK_LEN);
    wrapped_dek.extend_from_slice(&salt_bytes);
    let suffix = wrap_aad_suffix(alg_tag, key_ver);
    with_aad_suffix(aad, &suffix, |full_aad| {
      kek.seal_ct_tag_into(ZERO_NONCE, full_aad, dek, &mut wrapped_dek)
    })?;
    Ok(EnvelopeHeader {
      alg_tag,
      key_ver,
      wrapped_dek,
    })
  }

  fn unwrap_dek(&self, aad: &[u8], env: &EnvelopeHeader) -> Result<Dek, Error> {
    if env.alg_tag != self.alg.tag() || env.wrapped_dek.len() != WRAP_DEK_LEN {
      return Err(Error::InvalidEnvelope);
    }
    let master_key = self.key_for_version(env.key_ver)?;
    let salt_bytes: [u8; WRAP_SALT_LEN] = env.wrapped_dek[..WRAP_SALT_LEN]
      .try_into()
      .map_err(|_| Error::InvalidEnvelope)?;
    let kek = self.derive_one_time_kek(master_key, &salt_bytes, env.alg_tag, env.key_ver, aad)?;

    let mut plain = Zeroizing::new([0u8; 32]);
    let suffix = wrap_aad_suffix(env.alg_tag, env.key_ver);
    with_aad_suffix(aad, &suffix, |full_aad| {
      kek.open_ct_tag_exact(
        ZERO_NONCE,
        full_aad,
        &env.wrapped_dek[WRAP_SALT_LEN..],
        &mut *plain,
      )
    })?;
    Ok(Dek(plain))
  }
}

#[inline]
fn wrap_aad_suffix(alg_tag: u8, key_ver: u32) -> [u8; 23] {
  let ver = key_ver.to_be_bytes();
  let mut out = [0u8; 23];
  out[..17].copy_from_slice(ENV_DOMAIN_V1);
  out[17] = ENV_FORMAT_VER;
  out[18] = alg_tag;
  out[19..23].copy_from_slice(&ver);
  out
}
