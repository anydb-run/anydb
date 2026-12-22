//! Compact AEAD-like secret storage and DKIM key material generation.

use mail_auth_core::{RsaKeyPair, rsa_pq_from_bytes};

use crate::error::{Error, Result};

const NONCE_LEN: usize = 12;
const TAG_LEN: usize = 16;
const STREAM_TAG: &[u8] = b"anydb/mail/dkim/stream/v1";
const AUTH_TAG: &[u8] = b"anydb/mail/dkim/auth/v1";
/// Fixed RSA-2048 `(p, q)` plaintext byte length.
pub const RSA_PQ_SECRET_LEN: usize = mail_auth_core::RSA_PQ_LEN;
/// Fixed Ed25519 seed plaintext byte length.
pub const ED25519_SEED_LEN: usize = mail_auth_core::ED25519_SEED_LEN;
/// Nonce plus tag overhead for encrypted secret blobs.
pub const SECRET_OVERHEAD_LEN: usize = NONCE_LEN + TAG_LEN;

/// Builds the fixed AEAD additional authenticated data for one key slot.
pub fn dkim_aad(
  tenant_id: u64,
  domain_id: u64,
  slot: u8,
  generation: u32,
  enc_key_ver: u8,
) -> Vec<u8> {
  let mut aad = Vec::with_capacity(8 + 8 + 1 + 4 + 1);
  aad.extend_from_slice(&tenant_id.to_be_bytes());
  aad.extend_from_slice(&domain_id.to_be_bytes());
  aad.push(slot);
  aad.extend_from_slice(&generation.to_be_bytes());
  aad.push(enc_key_ver);
  aad
}

fn xor_stream(data: &mut [u8], key_seed: &[u8], nonce: &[u8; NONCE_LEN], aad: &[u8]) {
  let mut counter = 0u64;
  let mut offset = 0usize;
  while offset < data.len() {
    let mut input =
      Vec::with_capacity(STREAM_TAG.len() + key_seed.len() + NONCE_LEN + aad.len() + 8);
    input.extend_from_slice(STREAM_TAG);
    input.extend_from_slice(key_seed);
    input.extend_from_slice(nonce);
    input.extend_from_slice(aad);
    input.extend_from_slice(&counter.to_be_bytes());
    let block = ihash::hash256(&input);
    let take = (data.len() - offset).min(block.len());
    for (dst, src) in data[offset..offset + take]
      .iter_mut()
      .zip(block[..take].iter())
    {
      *dst ^= *src;
    }
    offset += take;
    counter = counter.saturating_add(1);
  }
}

fn auth_tag(
  key_seed: &[u8],
  nonce: &[u8; NONCE_LEN],
  aad: &[u8],
  ciphertext: &[u8],
) -> [u8; TAG_LEN] {
  let mut input =
    Vec::with_capacity(AUTH_TAG.len() + key_seed.len() + NONCE_LEN + aad.len() + ciphertext.len());
  input.extend_from_slice(AUTH_TAG);
  input.extend_from_slice(key_seed);
  input.extend_from_slice(nonce);
  input.extend_from_slice(aad);
  input.extend_from_slice(ciphertext);
  let digest = ihash::hash256(&input);
  let mut tag = [0u8; TAG_LEN];
  tag.copy_from_slice(&digest[..TAG_LEN]);
  tag
}

fn ct_eq(left: &[u8], right: &[u8]) -> bool {
  if left.len() != right.len() {
    return false;
  }
  let mut diff = 0u8;
  for (a, b) in left.iter().zip(right.iter()) {
    diff |= a ^ b;
  }
  diff == 0
}

/// Encrypts one secret plaintext into `nonce || ciphertext || tag`.
pub fn encrypt_secret(key_seed: &[u8], aad: &[u8], plaintext: &[u8]) -> Result<Vec<u8>> {
  let mut nonce = [0u8; NONCE_LEN];
  getrandom::fill(&mut nonce)?;
  let mut ciphertext = plaintext.to_vec();
  xor_stream(&mut ciphertext, key_seed, &nonce, aad);
  let tag = auth_tag(key_seed, &nonce, aad, &ciphertext);
  let mut out = Vec::with_capacity(NONCE_LEN + ciphertext.len() + TAG_LEN);
  out.extend_from_slice(&nonce);
  out.extend_from_slice(&ciphertext);
  out.extend_from_slice(&tag);
  Ok(out)
}

/// Verifies tag and decrypts one `nonce || ciphertext || tag` blob.
pub fn decrypt_secret(key_seed: &[u8], aad: &[u8], blob: &[u8]) -> Result<Vec<u8>> {
  if blob.len() < SECRET_OVERHEAD_LEN {
    return Err(Error::Crypto);
  }
  let nonce: [u8; NONCE_LEN] = blob[..NONCE_LEN].try_into().map_err(|_| Error::Crypto)?;
  let ciphertext = &blob[NONCE_LEN..blob.len() - TAG_LEN];
  let tag = &blob[blob.len() - TAG_LEN..];
  let expected = auth_tag(key_seed, &nonce, aad, ciphertext);
  if !ct_eq(tag, &expected) {
    return Err(Error::Crypto);
  }
  let mut plaintext = ciphertext.to_vec();
  xor_stream(&mut plaintext, key_seed, &nonce, aad);
  Ok(plaintext)
}

/// Derives the per-slot key seed from the fixed AAD.
pub fn dkim_key_seed(aad: &[u8]) -> [u8; 32] {
  let mut input = b"anydb/mail/dkim/seed/v1".to_vec();
  input.extend_from_slice(aad);
  ihash::hash256(&input)
}

/// Plaintext and encrypted secret byte pair.
pub type GeneratedSecret = (Vec<u8>, Vec<u8>);

/// Generates one fresh RSA-2048 prime pair and returns encrypted compact bytes.
pub fn generate_rsa_secret(key_seed: &[u8], aad: &[u8]) -> Result<GeneratedSecret> {
  let key = RsaKeyPair::generate()?;
  let pq = key.to_pq_bytes()?;
  let encrypted = encrypt_secret(key_seed, aad, &pq)?;
  Ok((pq.to_vec(), encrypted))
}

/// Decrypts one RSA secret blob and validates it as a usable RSA-2048 key pair.
pub fn decrypt_rsa_secret(key_seed: &[u8], aad: &[u8], blob: &[u8]) -> Result<Vec<u8>> {
  let plaintext = decrypt_secret(key_seed, aad, blob)?;
  if plaintext.len() != RSA_PQ_SECRET_LEN {
    return Err(Error::Crypto);
  }
  let pq: [u8; RSA_PQ_SECRET_LEN] = plaintext.as_slice().try_into().map_err(|_| Error::Crypto)?;
  let _ = rsa_pq_from_bytes(&pq)?;
  Ok(plaintext)
}

/// Generates one Ed25519 seed secret and returns plaintext and encrypted bytes.
pub fn generate_ed25519_secret(key_seed: &[u8], aad: &[u8]) -> Result<GeneratedSecret> {
  let mut seed = vec![0u8; ED25519_SEED_LEN];
  getrandom::fill(&mut seed)?;
  let encrypted = encrypt_secret(key_seed, aad, &seed)?;
  Ok((seed, encrypted))
}
