//! Authenticated `CENV v2` DKIM secret envelope helpers and DNS TXT derivation.

pub use chunk_aead::Zeroizing;
use chunk_aead::{open_cenv_v2_secret, seal_cenv_v2_secret};

use super::{DkimAlg, ED25519_SEED_LEN, RSA_PQ_LEN, ed25519_from_seed, rsa_pq_from_bytes};
use crate::{
  envelope::DkimKeyring,
  error::{Error, Result},
};

/// Derives a `v=DKIM1; ...` TXT value from decrypted key material according to `alg`.
pub fn dkim_txt_value_from_secret(alg: u8, secret: &[u8]) -> Result<String> {
  match DkimAlg::from_tag_byte(alg)? {
    DkimAlg::Rsa2048Sha256 => {
      let pq: &[u8; RSA_PQ_LEN] = secret.try_into().map_err(|_| Error::InvalidKeySize)?;
      let key = rsa_pq_from_bytes(pq)?;
      key.dkim_txt_value()
    }
    DkimAlg::Ed25519Sha256 => {
      let seed: &[u8; ED25519_SEED_LEN] = secret.try_into().map_err(|_| Error::InvalidKeySize)?;
      Ok(ed25519_from_seed(seed).dkim_txt_value())
    }
  }
}

/// Seals a DKIM secret plaintext under `(tenant_id, kek_id, enc_key_ver)` from `keyring` using `CENV v2`.
pub fn seal_dkim_secret(
  keyring: &DkimKeyring,
  tenant_id: u64,
  kek_id: u32,
  enc_key_ver: u32,
  aad: &[u8],
  plain: &[u8],
) -> Result<Vec<u8>> {
  let master_key = keyring
    .get(enc_key_ver)
    .ok_or(Error::Crypto("missing DKIM master key version"))?;
  seal_cenv_v2_secret(master_key, tenant_id, kek_id, enc_key_ver, aad, plain)
    .map_err(|_| Error::Crypto("seal CENV v2 DKIM secret failed"))
}

/// Verifies a `CENV v2` sealed DKIM secret blob under `(tenant_id, kek_id, enc_key_ver)` into zeroized memory.
pub fn open_dkim_secret(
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
  .map_err(|_| Error::Crypto("open CENV v2 DKIM secret failed"))
}
