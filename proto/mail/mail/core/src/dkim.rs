//! Authenticated keyring-backed `CENV v2` envelope storage and DKIM key material generation.

pub use chunk_aead::Zeroizing;
use chunk_aead::{
  CENV_V2_PREFIX_LEN, CHUNK_TAG_LEN, KWP_WRAPPED_DEK_LEN, open_cenv_v2_secret, seal_cenv_v2_secret,
};
pub use mail_auth_core::{DkimKeyring, dkim_aad};
use mail_auth_core::{RsaKeyPair, ed25519_from_seed, rsa_pq_from_bytes};

use crate::{
  error::{Error, Result},
  model::{DKIM_ALG_ED25519, DKIM_ALG_RSA2048},
};

/// Fixed `CENV v2` header + AES-KWP wrapped DEK + AES-256-GCM tag overhead in bytes.
pub const SECRET_OVERHEAD_LEN: usize = CENV_V2_PREFIX_LEN + KWP_WRAPPED_DEK_LEN + CHUNK_TAG_LEN;
/// Fixed RSA-2048 `(p, q)` plaintext byte length.
pub const RSA_PQ_SECRET_LEN: usize = mail_auth_core::RSA_PQ_LEN;
/// Fixed Ed25519 seed plaintext byte length.
pub const ED25519_SEED_LEN: usize = mail_auth_core::ED25519_SEED_LEN;

/// Encrypts one secret plaintext under `(tenant_id, kek_id, enc_key_ver)` from `keyring` using `CENV v2`.
pub fn encrypt_secret(
  keyring: &DkimKeyring,
  tenant_id: u64,
  kek_id: u32,
  enc_key_ver: u32,
  aad: &[u8],
  plaintext: &[u8],
) -> Result<Vec<u8>> {
  let master_key = keyring.get(enc_key_ver).ok_or(Error::Crypto)?;
  seal_cenv_v2_secret(master_key, tenant_id, kek_id, enc_key_ver, aad, plaintext)
    .map_err(|_| Error::Crypto)
}

/// Verifies `CENV v2` envelope authentication and decrypts one sealed secret blob into zeroized memory.
pub fn decrypt_secret(
  keyring: &DkimKeyring,
  tenant_id: u64,
  kek_id: u32,
  enc_key_ver: u32,
  aad: &[u8],
  blob: &[u8],
) -> Result<Zeroizing<Vec<u8>>> {
  open_cenv_v2_secret(tenant_id, aad, blob, |env_kek_id, ver| {
    if env_kek_id != kek_id || ver != enc_key_ver {
      return None;
    }
    keyring.get(ver)
  })
  .map_err(|_| Error::Crypto)
}

/// Plaintext (auto-zeroizing) and encrypted secret byte pair.
pub type GeneratedSecret = (Zeroizing<Vec<u8>>, Vec<u8>);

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

/// Derives a `v=DKIM1; ...` TXT value from decrypted key material according to `alg`.
pub fn dkim_txt_value_from_secret(alg: u8, secret: &[u8]) -> Result<String> {
  match alg {
    DKIM_ALG_RSA2048 => {
      let pq: &[u8; RSA_PQ_SECRET_LEN] = secret.try_into().map_err(|_| Error::Crypto)?;
      let pair = rsa_pq_from_bytes(pq)?;
      Ok(pair.dkim_txt_value()?)
    }
    DKIM_ALG_ED25519 => {
      let raw: &[u8; ED25519_SEED_LEN] = secret.try_into().map_err(|_| Error::Crypto)?;
      Ok(ed25519_from_seed(raw).dkim_txt_value())
    }
    _ => Err(Error::InvalidRow("unsupported dkim algorithm")),
  }
}

/// Derives the DKIM DNS TXT record value (`v=DKIM1; k=rsa; p=...`) from RSA `(p, q)` bytes.
pub fn dkim_rsa_public_txt(pq_bytes: &[u8]) -> Result<String> {
  dkim_txt_value_from_secret(DKIM_ALG_RSA2048, pq_bytes)
}

/// Derives the DKIM DNS TXT record value (`v=DKIM1; k=ed25519; p=...`) from a 32-byte seed.
pub fn dkim_ed25519_public_txt(seed: &[u8]) -> Result<String> {
  dkim_txt_value_from_secret(DKIM_ALG_ED25519, seed)
}

/// Generates one fresh RSA-2048 prime pair and returns zeroized plaintext and sealed compact bytes.
pub fn generate_rsa_secret(
  keyring: &DkimKeyring,
  tenant_id: u64,
  kek_id: u32,
  enc_key_ver: u32,
  aad: &[u8],
) -> Result<GeneratedSecret> {
  if keyring.get(enc_key_ver).is_none() {
    return Err(Error::Crypto);
  }
  let key = RsaKeyPair::generate()?;
  let pq = Zeroizing::new(key.to_pq_bytes()?);
  let encrypted = encrypt_secret(keyring, tenant_id, kek_id, enc_key_ver, aad, &*pq)?;
  Ok((Zeroizing::new(pq.to_vec()), encrypted))
}

/// Decrypts one RSA secret blob into zeroized memory and validates it as a usable RSA-2048 key pair.
pub fn decrypt_rsa_secret(
  keyring: &DkimKeyring,
  tenant_id: u64,
  kek_id: u32,
  enc_key_ver: u32,
  aad: &[u8],
  blob: &[u8],
) -> Result<Zeroizing<Vec<u8>>> {
  let plaintext = decrypt_secret(keyring, tenant_id, kek_id, enc_key_ver, aad, blob)?;
  let pq: &[u8; RSA_PQ_SECRET_LEN] = plaintext.as_slice().try_into().map_err(|_| Error::Crypto)?;
  drop(rsa_pq_from_bytes(pq)?);
  Ok(plaintext)
}

/// Generates one Ed25519 seed secret and returns zeroized plaintext and sealed bytes.
pub fn generate_ed25519_secret(
  keyring: &DkimKeyring,
  tenant_id: u64,
  kek_id: u32,
  enc_key_ver: u32,
  aad: &[u8],
) -> Result<GeneratedSecret> {
  if keyring.get(enc_key_ver).is_none() {
    return Err(Error::Crypto);
  }
  let mut seed = Zeroizing::new(vec![0u8; ED25519_SEED_LEN]);
  getrandom::fill(&mut seed)?;
  let encrypted = encrypt_secret(keyring, tenant_id, kek_id, enc_key_ver, aad, &seed)?;
  Ok((seed, encrypted))
}
