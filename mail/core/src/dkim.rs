//! Authenticated keyring-backed envelope storage and DKIM key material generation.

pub use mail_auth_core::{
  DKIM_AAD_LEN, DKIM_ENVELOPE_OVERHEAD as SECRET_OVERHEAD_LEN, DkimKeyring, dkim_aad,
};
use mail_auth_core::{RsaKeyPair, open_dkim_secret, rsa_pq_from_bytes, seal_dkim_secret};

use crate::error::{Error, Result};

/// Fixed RSA-2048 `(p, q)` plaintext byte length.
pub const RSA_PQ_SECRET_LEN: usize = mail_auth_core::RSA_PQ_LEN;
/// Fixed Ed25519 seed plaintext byte length.
pub const ED25519_SEED_LEN: usize = mail_auth_core::ED25519_SEED_LEN;

/// Encrypts one secret plaintext under `enc_key_ver` from `keyring`.
pub fn encrypt_secret(
  keyring: &DkimKeyring,
  enc_key_ver: u32,
  aad: &[u8],
  plaintext: &[u8],
) -> Result<Vec<u8>> {
  seal_dkim_secret(keyring, enc_key_ver, aad, plaintext).map_err(|_| Error::Crypto)
}

/// Verifies envelope authentication and decrypts one sealed secret blob.
pub fn decrypt_secret(
  keyring: &DkimKeyring,
  enc_key_ver: u32,
  aad: &[u8],
  blob: &[u8],
) -> Result<Vec<u8>> {
  open_dkim_secret(keyring, enc_key_ver, aad, blob).map_err(|_| Error::Crypto)
}

/// Plaintext and encrypted secret byte pair.
pub type GeneratedSecret = (Vec<u8>, Vec<u8>);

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
