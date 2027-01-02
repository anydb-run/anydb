//! DKIM key material, algorithm definitions, and PKCS#1 v1.5 RSA helpers.

#[cfg(any(feature = "send", feature = "verify"))]
pub(crate) mod canon;
mod secret;
#[cfg(feature = "send")]
mod sign;
#[cfg(feature = "verify")]
mod verify;

use ed25519_dalek::SigningKey;
use num_bigint_dig::{BigUint, ExtendedGcd, ModInverse, Sign};
#[cfg(feature = "send")]
use rand_chacha::{ChaCha20Rng, rand_core::SeedableRng};
use rsa::{
  BoxedUint, PrivateKey, PublicKey,
  pkcs8::EncodePublicKey,
  traits::{PrivateKeyParts, PublicKeyParts},
};
pub use secret::{Zeroizing, dkim_txt_value_from_secret, open_dkim_secret, seal_dkim_secret};
#[cfg(feature = "send")]
pub use sign::DkimSigner;
#[cfg(feature = "verify")]
pub(crate) use verify::verify_digest_with_key;
#[cfg(feature = "verify")]
pub use verify::{
  DEFAULT_MIN_RSA_BITS, DkimPublicKey, DkimSigCheck, DkimSignature, DkimTxtRecord, DkimVerifyOpts,
  verify_dkim_all, verify_dkim_msg, verify_dkim_raw, verify_dkim_signature,
  verify_dkim_signature_with_opts, verify_dkim_txt, verify_dkim_with_opts,
};

use crate::error::{Error, Result};

/// Fixed byte length of compact RSA-2048 `(p, q)` key material.
pub const RSA_PQ_LEN: usize = 256;
/// Fixed byte length of each big-endian RSA-2048 prime (`p` or `q`).
pub const RSA_PRIME_LEN: usize = 128;
/// Fixed RSA public exponent mandated for DKIM keys.
pub const RSA_EXP: u64 = 65537;
/// Byte length of an Ed25519 seed.
pub const ED25519_SEED_LEN: usize = 32;
/// Byte length of an Ed25519 raw public key.
pub const ED25519_PUB_LEN: usize = 32;
/// Byte length of an Ed25519 signature.
#[cfg(any(feature = "send", feature = "verify"))]
pub const ED25519_SIG_LEN: usize = 64;

/// ASN.1 DER DigestInfo prefix for SHA-256 (RFC 8017 section 9.2).
#[cfg(any(feature = "send", feature = "verify"))]
const SHA256_DIGEST_INFO: [u8; 19] = [
  0x30, 0x31, 0x30, 0x0d, 0x06, 0x09, 0x60, 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x02, 0x01, 0x05,
  0x00, 0x04, 0x20,
];

/// DKIM signing algorithm identifier.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DkimAlg {
  Rsa2048Sha256 = 1,
  Ed25519Sha256 = 2,
}

impl DkimAlg {
  /// Parses the numeric DKIM algorithm tag (`1` = RSA-2048, `2` = Ed25519).
  pub const fn from_tag_byte(alg: u8) -> Result<Self> {
    match alg {
      1 => Ok(Self::Rsa2048Sha256),
      2 => Ok(Self::Ed25519Sha256),
      _ => Err(Error::UnsupportedAlg),
    }
  }

  /// Returns the RFC 6376 / RFC 8463 `a=` tag value.
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Rsa2048Sha256 => "rsa-sha256",
      Self::Ed25519Sha256 => "ed25519-sha256",
    }
  }

  /// Parses the `a=` tag value case-insensitively.
  #[cfg(feature = "verify")]
  pub(crate) fn from_tag(tag: &str) -> Result<Self> {
    if tag.eq_ignore_ascii_case("rsa-sha256") {
      Ok(Self::Rsa2048Sha256)
    } else if tag.eq_ignore_ascii_case("ed25519-sha256") {
      Ok(Self::Ed25519Sha256)
    } else {
      Err(Error::UnsupportedAlg)
    }
  }
}

/// RFC 6376 canonicalization mode for headers and bodies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DkimCanon {
  #[default]
  Relaxed,
  Simple,
}

impl DkimCanon {
  /// Returns the canonicalization tag string (`relaxed` or `simple`).
  #[cfg(feature = "send")]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Relaxed => "relaxed",
      Self::Simple => "simple",
    }
  }

  #[cfg(feature = "verify")]
  pub(crate) fn from_tag(tag: &str) -> Result<Self> {
    if tag.eq_ignore_ascii_case("relaxed") {
      Ok(Self::Relaxed)
    } else if tag.eq_ignore_ascii_case("simple") {
      Ok(Self::Simple)
    } else {
      Err(Error::UnsupportedCanon)
    }
  }
}

/// RSA-2048 DKIM key pair wrapper.
#[derive(Debug, Clone)]
pub struct RsaKeyPair {
  inner: PrivateKey,
}

impl RsaKeyPair {
  /// Generates a random RSA-2048 key pair using OS entropy and `ChaCha20Rng`.
  #[cfg(feature = "send")]
  pub fn generate() -> Result<Self> {
    let mut seed = [0u8; 32];
    getrandom::fill(&mut seed).map_err(|_| Error::Rng)?;
    Self::from_seed(seed)
  }

  /// Deterministically generates an RSA-2048 key pair from a 32-byte seed.
  #[cfg(feature = "send")]
  pub fn from_seed(seed: [u8; 32]) -> Result<Self> {
    let mut rng = ChaCha20Rng::from_seed(seed);
    let inner = PrivateKey::new(&mut rng, 2048).map_err(|_| Error::InvalidRsaKey)?;
    Ok(Self { inner })
  }

  /// Returns the derived RSA public key.
  pub fn public_key(&self) -> PublicKey {
    PublicKey::from(&self.inner)
  }

  /// Encodes the public key as SPKI DER bytes.
  pub fn public_key_der(&self) -> Result<Vec<u8>> {
    let der = self
      .public_key()
      .to_public_key_der()
      .map_err(|_| Error::InvalidPublicKey)?;
    Ok(der.as_bytes().to_vec())
  }

  /// Formats the DKIM DNS TXT record value: `v=DKIM1; k=rsa; p=<base64 SPKI DER>`.
  pub fn dkim_txt_value(&self) -> Result<String> {
    let der = self.public_key_der()?;
    let b64 = byte_b64::encode(&der);
    Ok(format!("v=DKIM1; k=rsa; p={b64}"))
  }

  /// Exports compact 256-byte `(p || q)` big-endian representation.
  pub fn to_pq_bytes(&self) -> Result<[u8; RSA_PQ_LEN]> {
    rsa_pq_to_bytes(self)
  }

  /// Signs a 32-byte SHA-256 digest using RSASSA-PKCS1-v1_5 with CRT and fault check.
  #[cfg(feature = "send")]
  pub(crate) fn sign_sha256_digest(&self, digest: &[u8; 32]) -> Result<Vec<u8>> {
    let n = BigUint::from_bytes_be(&self.inner.n_bytes());
    let e = BigUint::from_bytes_be(&self.inner.e_bytes());
    let d = BigUint::from_bytes_be(&self.inner.d().to_be_bytes_trimmed_vartime());
    let prime_li = self.inner.primes();
    if prime_li.len() != 2 {
      return Err(Error::InvalidRsaKey);
    }
    let p = BigUint::from_bytes_be(&prime_li[0].to_be_bytes_trimmed_vartime());
    let q = BigUint::from_bytes_be(&prime_li[1].to_be_bytes_trimmed_vartime());

    let k = n.bits().div_ceil(8);
    let em = pkcs1v15_sha256_encode(digest, k)?;
    let m = BigUint::from_bytes_be(&em);

    let one = BigUint::from(1u32);
    let dp = &d % (&p - &one);
    let dq = &d % (&q - &one);
    let qinv_int = (&q).mod_inverse(&p).ok_or(Error::InvalidRsaPrime)?;
    let qinv = positive_mod_biguint(qinv_int, &p)?;

    let m1 = m.modpow(&dp, &p);
    let m2 = m.modpow(&dq, &q);
    let m2_mod_p = &m2 % &p;
    let diff = if m1 >= m2_mod_p {
      m1 - m2_mod_p
    } else {
      &p + m1 - m2_mod_p
    };
    let h = (&qinv * diff) % &p;
    let s = m2 + h * &q;

    // Verify s^e mod n == m to guard against CRT fault injection.
    if s.modpow(&e, &n) != m {
      return Err(Error::InvalidRsaKey);
    }

    let mut sig = vec![0u8; k];
    let s_be = s.to_bytes_be();
    if s_be.len() > k {
      return Err(Error::InvalidSignature);
    }
    sig[k - s_be.len()..].copy_from_slice(&s_be);
    Ok(sig)
  }
}

/// Restores an RSA-2048 key pair from compact 256-byte big-endian `(p || q)` primes.
pub fn rsa_pq_from_bytes(buf: &[u8; RSA_PQ_LEN]) -> Result<RsaKeyPair> {
  let (p_raw, q_raw) = buf.split_at(RSA_PRIME_LEN);

  // Quick oddness check before big-integer allocation.
  if (p_raw[RSA_PRIME_LEN - 1] & 1) == 0 || (q_raw[RSA_PRIME_LEN - 1] & 1) == 0 {
    return Err(Error::InvalidRsaPrime);
  }

  let p = BigUint::from_bytes_be(p_raw);
  let q = BigUint::from_bytes_be(q_raw);

  if p.bits() != 1024 || q.bits() != 1024 || p == q {
    return Err(Error::InvalidRsaPrime);
  }

  let n = &p * &q;
  if n.bits() != 2048 {
    return Err(Error::InvalidRsaPrime);
  }

  let one = BigUint::from(1u32);
  let p1 = &p - &one;
  let q1 = &q - &one;
  let e = BigUint::from(RSA_EXP);

  let (gcd_int, ..) = (&p1).extended_gcd(&q1);
  let gcd = gcd_int.to_biguint().ok_or(Error::InvalidRsaPrime)?;
  if gcd == BigUint::from(0u32) {
    return Err(Error::InvalidRsaPrime);
  }
  let lambda = (&p1 / gcd) * &q1;
  let d_int = (&e).mod_inverse(&lambda).ok_or(Error::InvalidRsaPrime)?;
  let d = positive_mod_biguint(d_int, &lambda)?;

  let n_be = n.to_bytes_be();
  let d_be = d.to_bytes_be();
  let n_u = BoxedUint::from_be_slice(&n_be, 2048).map_err(|_| Error::InvalidRsaKey)?;
  let e_u = BoxedUint::from(RSA_EXP);
  let d_u = BoxedUint::from_be_slice(&d_be, 2048).map_err(|_| Error::InvalidRsaKey)?;
  let p_u = BoxedUint::from_be_slice(p_raw, 1024).map_err(|_| Error::InvalidRsaKey)?;
  let q_u = BoxedUint::from_be_slice(q_raw, 1024).map_err(|_| Error::InvalidRsaKey)?;

  let inner =
    PrivateKey::from_components(n_u, e_u, d_u, vec![p_u, q_u]).map_err(|_| Error::InvalidRsaKey)?;
  Ok(RsaKeyPair { inner })
}

/// Exports an RSA-2048 key pair's two prime factors as fixed 256-byte big-endian `(p || q)`.
pub fn rsa_pq_to_bytes(key: &RsaKeyPair) -> Result<[u8; RSA_PQ_LEN]> {
  let prime_li = key.inner.primes();
  if prime_li.len() != 2 {
    return Err(Error::InvalidKeySize);
  }
  if key.inner.n().bit_width() != 2048 {
    return Err(Error::InvalidKeySize);
  }

  let mut out = [0u8; RSA_PQ_LEN];
  let p_be = prime_li[0].to_be_bytes_trimmed_vartime();
  let q_be = prime_li[1].to_be_bytes_trimmed_vartime();
  if p_be.len() > RSA_PRIME_LEN || q_be.len() > RSA_PRIME_LEN {
    return Err(Error::InvalidKeySize);
  }
  out[RSA_PRIME_LEN - p_be.len()..RSA_PRIME_LEN].copy_from_slice(&p_be);
  out[RSA_PQ_LEN - q_be.len()..RSA_PQ_LEN].copy_from_slice(&q_be);
  Ok(out)
}

fn positive_mod_biguint(val: num_bigint_dig::BigInt, modulus: &BigUint) -> Result<BigUint> {
  let (sign, mag) = val.to_bytes_be();
  let mag = BigUint::from_bytes_be(&mag);
  let rem = mag % modulus;
  match sign {
    Sign::Minus if rem != BigUint::from(0u32) => Ok(modulus - rem),
    Sign::NoSign | Sign::Plus | Sign::Minus => Ok(rem),
  }
}

/// Builds EMSA-PKCS1-v1_5 encoded message block for SHA-256.
#[cfg(any(feature = "send", feature = "verify"))]
pub(crate) fn pkcs1v15_sha256_encode(digest: &[u8; 32], k: usize) -> Result<Vec<u8>> {
  let t_len = SHA256_DIGEST_INFO.len() + digest.len();
  if k < t_len + 11 {
    return Err(Error::InvalidKeySize);
  }
  let mut em = vec![0xffu8; k];
  em[0] = 0x00;
  em[1] = 0x01;
  em[k - t_len - 1] = 0x00;
  em[k - t_len..k - digest.len()].copy_from_slice(&SHA256_DIGEST_INFO);
  em[k - digest.len()..k].copy_from_slice(digest);
  Ok(em)
}

/// Verifies an RSASSA-PKCS1-v1_5 SHA-256 signature with constant-time EM comparison.
#[cfg(feature = "verify")]
pub(crate) fn rsa_pkcs1v15_sha256_verify(
  n: &BigUint,
  e: &BigUint,
  digest: &[u8; 32],
  sig: &[u8],
) -> Result<()> {
  let k = n.bits().div_ceil(8);
  if sig.len() != k {
    return Err(Error::InvalidSignature);
  }
  let s = BigUint::from_bytes_be(sig);
  if s >= *n {
    return Err(Error::InvalidSignature);
  }
  let m = s.modpow(e, n);
  let m_be = m.to_bytes_be();
  if m_be.len() > k {
    return Err(Error::SignatureMismatch);
  }
  let mut em = vec![0u8; k];
  em[k - m_be.len()..].copy_from_slice(&m_be);
  let expected = pkcs1v15_sha256_encode(digest, k)?;
  let mut diff = 0u8;
  for (&a, &b) in em.iter().zip(expected.iter()) {
    diff |= a ^ b;
  }
  if diff != 0 {
    return Err(Error::SignatureMismatch);
  }
  Ok(())
}

/// Ed25519 DKIM key pair wrapper.
#[derive(Debug, Clone)]
pub struct Ed25519KeyPair {
  inner: SigningKey,
}

impl Ed25519KeyPair {
  /// Generates a random Ed25519 key pair using OS entropy.
  #[cfg(feature = "send")]
  pub fn generate() -> Result<Self> {
    let mut seed = [0u8; ED25519_SEED_LEN];
    getrandom::fill(&mut seed).map_err(|_| Error::Rng)?;
    Ok(ed25519_from_seed(&seed))
  }

  /// Exports the 32-byte Ed25519 seed.
  pub fn to_seed(&self) -> [u8; ED25519_SEED_LEN] {
    self.inner.to_bytes()
  }

  /// Returns the 32-byte raw Ed25519 public key.
  pub fn public_key_bytes(&self) -> [u8; ED25519_PUB_LEN] {
    self.inner.verifying_key().to_bytes()
  }

  /// Formats the DKIM DNS TXT record value: `v=DKIM1; k=ed25519; p=<base64 raw pubkey>`.
  pub fn dkim_txt_value(&self) -> String {
    let b64 = byte_b64::encode(&self.public_key_bytes());
    format!("v=DKIM1; k=ed25519; p={b64}")
  }

  #[cfg(feature = "send")]
  pub(crate) fn sign_sha256_digest(&self, digest: &[u8; 32]) -> [u8; ED25519_SIG_LEN] {
    use ed25519_dalek::Signer as _;
    self.inner.sign(digest).to_bytes()
  }
}

/// Restores an Ed25519 key pair from its 32-byte secret seed.
pub fn ed25519_from_seed(seed: &[u8; ED25519_SEED_LEN]) -> Ed25519KeyPair {
  Ed25519KeyPair {
    inner: SigningKey::from_bytes(seed),
  }
}

/// Unified DKIM signing key covering RSA-2048 and Ed25519.
#[derive(Debug, Clone)]
pub enum DkimKey {
  Rsa(RsaKeyPair),
  Ed25519(Ed25519KeyPair),
}

impl DkimKey {
  /// Returns the DKIM algorithm tag corresponding to this key.
  pub const fn alg(&self) -> DkimAlg {
    match self {
      Self::Rsa(_) => DkimAlg::Rsa2048Sha256,
      Self::Ed25519(_) => DkimAlg::Ed25519Sha256,
    }
  }

  /// Formats the DKIM DNS TXT record value for this key.
  pub fn dkim_txt_value(&self) -> Result<String> {
    match self {
      Self::Rsa(k) => k.dkim_txt_value(),
      Self::Ed25519(k) => Ok(k.dkim_txt_value()),
    }
  }

  /// Signs a 32-byte SHA-256 digest with the configured algorithm.
  #[cfg(feature = "send")]
  pub(crate) fn sign_sha256_digest(&self, digest: &[u8; 32]) -> Result<Vec<u8>> {
    match self {
      Self::Rsa(k) => k.sign_sha256_digest(digest),
      Self::Ed25519(k) => Ok(k.sign_sha256_digest(digest).to_vec()),
    }
  }
}
