//! Authenticated keyring-backed `CENV v2` envelope storage and DKIM key material generation.

use chunk_aead::{
  CENV_V2_PREFIX_LEN, CHUNK_TAG_LEN, KWP_WRAPPED_DEK_LEN, open_cenv_v2_secret, seal_cenv_v2_secret,
};
pub use mail_auth_core::{DkimKeyring, dkim_aad};
use mail_auth_core::{RsaKeyPair, ed25519_from_seed, rsa_pq_from_bytes};

use crate::error::{Error, Result};

/// Fixed `CENV v2` header + AES-KWP wrapped DEK + AES-256-GCM tag overhead in bytes.
pub const SECRET_OVERHEAD_LEN: usize = CENV_V2_PREFIX_LEN + KWP_WRAPPED_DEK_LEN + CHUNK_TAG_LEN;
/// Fixed RSA-2048 `(p, q)` plaintext byte length.
pub const RSA_PQ_SECRET_LEN: usize = mail_auth_core::RSA_PQ_LEN;
/// Fixed Ed25519 seed plaintext byte length.
pub const ED25519_SEED_LEN: usize = mail_auth_core::ED25519_SEED_LEN;

/// Encrypts one secret plaintext under `enc_key_ver` from `keyring` using `CENV v2`.
pub fn encrypt_secret(
  keyring: &DkimKeyring,
  enc_key_ver: u32,
  aad: &[u8],
  plaintext: &[u8],
) -> Result<Vec<u8>> {
  let master_key = keyring.get(enc_key_ver).ok_or(Error::Crypto)?;
  seal_cenv_v2_secret(master_key, 0, 0, enc_key_ver, aad, plaintext).map_err(|_| Error::Crypto)
}

/// Verifies `CENV v2` envelope authentication and decrypts one sealed secret blob.
pub fn decrypt_secret(
  keyring: &DkimKeyring,
  enc_key_ver: u32,
  aad: &[u8],
  blob: &[u8],
) -> Result<Vec<u8>> {
  let plain = open_cenv_v2_secret(0, aad, blob, |kek_id, ver| {
    if kek_id != 0 || ver != enc_key_ver {
      return None;
    }
    keyring.get(ver)
  })
  .map_err(|_| Error::Crypto)?;
  Ok(plain.to_vec())
}

/// Plaintext and encrypted secret byte pair.
pub type GeneratedSecret = (Vec<u8>, Vec<u8>);

/// Public DNS TXT entry derived from one provisioned DKIM slot (zero secret material).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DkimPublicSlot {
  /// Slot index (`0` = `s1`, `1` = `s2`).
  pub slot: u8,
  /// Selector name (`"s1"` or `"s2"`).
  pub selector: String,
  /// Key rotation state constant (`DKIM_ACTIVE`, `DKIM_WARMUP`, `DKIM_RETIRING`).
  pub state: u8,
  /// Monotonic key generation.
  pub generation: u32,
  /// Fully qualified DNS TXT record host (`"{selector}._domainkey.{domain_norm}"`).
  pub host: String,
  /// Formatted DKIM public key TXT value (`"v=DKIM1; ..."`).
  pub txt: String,
}

/// Result returned by idempotent DKIM public slot provisioning.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DkimEnsureResult {
  /// `true` when no active slot existed and slot 0 (`s1`) was freshly created and activated.
  pub created: bool,
  /// Public DNS TXT entries for eligible slots in deterministic slot order.
  pub slots: Vec<DkimPublicSlot>,
}

/// Derives the DKIM DNS TXT record value (`v=DKIM1; k=rsa; p=...`) from RSA `(p, q)` bytes.
pub fn dkim_rsa_public_txt(pq_bytes: &[u8]) -> Result<String> {
  let pq: [u8; RSA_PQ_SECRET_LEN] = pq_bytes.try_into().map_err(|_| Error::Crypto)?;
  let pair = rsa_pq_from_bytes(&pq)?;
  Ok(pair.dkim_txt_value()?)
}

/// Derives the DKIM DNS TXT record value (`v=DKIM1; k=ed25519; p=...`) from a 32-byte seed.
pub fn dkim_ed25519_public_txt(seed: &[u8]) -> Result<String> {
  let raw: [u8; ED25519_SEED_LEN] = seed.try_into().map_err(|_| Error::Crypto)?;
  let pair = ed25519_from_seed(&raw);
  Ok(pair.dkim_txt_value())
}

/// Generates one fresh RSA-2048 prime pair and returns sealed compact bytes.
pub fn generate_rsa_secret(
  keyring: &DkimKeyring,
  enc_key_ver: u32,
  aad: &[u8],
) -> Result<GeneratedSecret> {
  if keyring.get(enc_key_ver).is_none() {
    return Err(Error::Crypto);
  }
  let key = RsaKeyPair::generate()?;
  let pq = key.to_pq_bytes()?;
  let encrypted = encrypt_secret(keyring, enc_key_ver, aad, &pq)?;
  Ok((pq.to_vec(), encrypted))
}

/// Decrypts one RSA secret blob and validates it as a usable RSA-2048 key pair.
pub fn decrypt_rsa_secret(
  keyring: &DkimKeyring,
  enc_key_ver: u32,
  aad: &[u8],
  blob: &[u8],
) -> Result<Vec<u8>> {
  let plaintext = decrypt_secret(keyring, enc_key_ver, aad, blob)?;
  if plaintext.len() != RSA_PQ_SECRET_LEN {
    return Err(Error::Crypto);
  }
  let pq: [u8; RSA_PQ_SECRET_LEN] = plaintext.as_slice().try_into().map_err(|_| Error::Crypto)?;
  let _ = rsa_pq_from_bytes(&pq)?;
  Ok(plaintext)
}

/// Generates one Ed25519 seed secret and returns plaintext and sealed bytes.
pub fn generate_ed25519_secret(
  keyring: &DkimKeyring,
  enc_key_ver: u32,
  aad: &[u8],
) -> Result<GeneratedSecret> {
  if keyring.get(enc_key_ver).is_none() {
    return Err(Error::Crypto);
  }
  let mut seed = vec![0u8; ED25519_SEED_LEN];
  getrandom::fill(&mut seed)?;
  let encrypted = encrypt_secret(keyring, enc_key_ver, aad, &seed)?;
  Ok((seed, encrypted))
}
