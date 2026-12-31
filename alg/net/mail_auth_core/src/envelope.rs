//! Authenticated envelope encryption for DKIM private keys using versioned external master keys.

use core::fmt;

use crate::{
  crypto::{ct_eq, hmac_sha256_slices, zeroize_bytes},
  error::{Error, Result},
};

const ENVELOPE_MAGIC: [u8; 4] = *b"ADK1";
const ENC_KEY_LABEL: &[u8] = b"anydb/mail/dkim/enc-key/v1";
const MAC_KEY_LABEL: &[u8] = b"anydb/mail/dkim/mac-key/v1";
const CTR_LABEL: &[u8] = b"anydb/mail/dkim/ctr/v1";

/// Fixed AAD byte length emitted by [`dkim_aad`].
pub const DKIM_AAD_LEN: usize = 8 + 8 + 1 + 8 + 4;
/// Fixed nonce byte length required by [`seal_dkim_secret_with_nonce`].
pub const DKIM_NONCE_LEN: usize = 24;
/// Fixed HMAC-SHA256 authentication tag byte length.
pub const DKIM_TAG_LEN: usize = 32;
/// Fixed header + nonce + tag overhead in bytes for a sealed DKIM secret envelope.
pub const DKIM_ENVELOPE_OVERHEAD: usize = ENVELOPE_MAGIC.len() + 4 + DKIM_NONCE_LEN + DKIM_TAG_LEN;

struct KeySlot {
  ver: u32,
  key: [u8; 32],
}

impl Clone for KeySlot {
  fn clone(&self) -> Self {
    Self {
      ver: self.ver,
      key: self.key,
    }
  }
}

impl Drop for KeySlot {
  fn drop(&mut self) {
    zeroize_bytes(&mut self.key);
  }
}

/// Versioned master keyring for DKIM secret envelope encryption and decryption.
///
/// Keys must be supplied explicitly; empty keyrings carry no default or derived key.
#[derive(Clone, Default)]
pub struct DkimKeyring {
  active_ver: Option<u32>,
  slots: Vec<KeySlot>,
}

impl fmt::Debug for DkimKeyring {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let ver_li: Vec<u32> = self.slots.iter().map(|slot| slot.ver).collect();
    f.debug_struct("DkimKeyring")
      .field("active_ver", &self.active_ver)
      .field("versions", &ver_li)
      .finish()
  }
}

impl DkimKeyring {
  /// Creates an empty keyring containing no master keys.
  pub fn new() -> Self {
    Self::default()
  }

  /// Creates a keyring seeded with a single `(ver, key)` master key.
  pub fn with_key(ver: u32, key: [u8; 32]) -> Self {
    let mut ring = Self::new();
    ring.insert(ver, key);
    ring
  }

  /// Inserts or replaces a master key for `ver`, keeping the highest version active.
  pub fn insert(&mut self, ver: u32, key: [u8; 32]) -> &mut Self {
    if let Some(slot) = self.slots.iter_mut().find(|slot| slot.ver == ver) {
      zeroize_bytes(&mut slot.key);
      slot.key = key;
    } else {
      self.slots.push(KeySlot { ver, key });
    }
    self.active_ver = Some(self.active_ver.map_or(ver, |cur| cur.max(ver)));
    self
  }

  /// Returns the highest registered master key version, if any.
  pub fn active_ver(&self) -> Option<u32> {
    self.active_ver
  }

  /// Looks up the 32-byte master key bound to `ver`.
  pub fn get(&self, ver: u32) -> Option<&[u8; 32]> {
    self
      .slots
      .iter()
      .find(|slot| slot.ver == ver)
      .map(|slot| &slot.key)
  }
}

/// Builds the canonical big-endian AEAD AAD binding `(tenant_id, domain_id, slot, generation, enc_key_ver)`.
pub fn dkim_aad(
  tenant_id: u64,
  domain_id: u64,
  slot: u8,
  generation: u64,
  enc_key_ver: u32,
) -> [u8; DKIM_AAD_LEN] {
  let mut aad = [0u8; DKIM_AAD_LEN];
  aad[0..8].copy_from_slice(&tenant_id.to_be_bytes());
  aad[8..16].copy_from_slice(&domain_id.to_be_bytes());
  aad[16] = slot;
  aad[17..25].copy_from_slice(&generation.to_be_bytes());
  aad[25..29].copy_from_slice(&enc_key_ver.to_be_bytes());
  aad
}

/// Seals `plain` with an explicit `master_key`, `enc_key_ver`, `nonce`, and `aad`
/// using domain-separated HMAC-SHA256 CTR + Encrypt-then-MAC (`MAGIC || ver || nonce || ct || tag`).
pub fn seal_dkim_secret_with_nonce(
  master_key: &[u8; 32],
  enc_key_ver: u32,
  nonce: &[u8; DKIM_NONCE_LEN],
  aad: &[u8],
  plain: &[u8],
) -> Vec<u8> {
  let mut enc_key = derive_subkey(master_key, ENC_KEY_LABEL, enc_key_ver, nonce);
  let mut mac_key = derive_subkey(master_key, MAC_KEY_LABEL, enc_key_ver, nonce);

  let mut ciphertext = plain.to_vec();
  ctr_xor(&enc_key, &mut ciphertext);
  zeroize_bytes(&mut enc_key);

  let mut tag = compute_envelope_tag(&mac_key, enc_key_ver, nonce, aad, &ciphertext);
  zeroize_bytes(&mut mac_key);

  let mut out = Vec::with_capacity(DKIM_ENVELOPE_OVERHEAD + ciphertext.len());
  out.extend_from_slice(&ENVELOPE_MAGIC);
  out.extend_from_slice(&enc_key_ver.to_be_bytes());
  out.extend_from_slice(nonce);
  out.extend_from_slice(&ciphertext);
  out.extend_from_slice(&tag);
  zeroize_bytes(&mut tag);
  out
}

/// Generates a random 24-byte nonce via OS RNG and seals `plain` under `enc_key_ver` from `keyring`.
#[cfg(feature = "send")]
pub fn seal_dkim_secret(
  keyring: &DkimKeyring,
  enc_key_ver: u32,
  aad: &[u8],
  plain: &[u8],
) -> Result<Vec<u8>> {
  let master_key = keyring
    .get(enc_key_ver)
    .ok_or(Error::Crypto("missing master key version"))?;
  let mut nonce = [0u8; DKIM_NONCE_LEN];
  getrandom::fill(&mut nonce).map_err(|_| Error::Rng)?;
  Ok(seal_dkim_secret_with_nonce(
    master_key,
    enc_key_ver,
    &nonce,
    aad,
    plain,
  ))
}

/// Verifies header, keyring version, and Encrypt-then-MAC tag in constant time before decrypting `blob`.
pub fn open_dkim_secret(
  keyring: &DkimKeyring,
  enc_key_ver: u32,
  aad: &[u8],
  blob: &[u8],
) -> Result<Vec<u8>> {
  if blob.len() < DKIM_ENVELOPE_OVERHEAD {
    return Err(Error::Crypto("sealed envelope too short"));
  }
  if blob[..4] != ENVELOPE_MAGIC {
    return Err(Error::Crypto("invalid sealed envelope magic"));
  }
  let blob_ver = u32::from_be_bytes(
    blob[4..8]
      .try_into()
      .map_err(|_| Error::Crypto("invalid sealed envelope version"))?,
  );
  if blob_ver != enc_key_ver {
    return Err(Error::Crypto("envelope key version mismatch"));
  }
  let master_key = keyring
    .get(enc_key_ver)
    .ok_or(Error::Crypto("missing master key version"))?;

  let nonce_end = 8 + DKIM_NONCE_LEN;
  let tag_start = blob.len() - DKIM_TAG_LEN;
  let nonce: &[u8; DKIM_NONCE_LEN] = blob[8..nonce_end]
    .try_into()
    .map_err(|_| Error::Crypto("invalid sealed envelope nonce"))?;
  let ciphertext = &blob[nonce_end..tag_start];
  let tag = &blob[tag_start..];

  let mut mac_key = derive_subkey(master_key, MAC_KEY_LABEL, enc_key_ver, nonce);
  let mut expected = compute_envelope_tag(&mac_key, enc_key_ver, nonce, aad, ciphertext);
  zeroize_bytes(&mut mac_key);
  let valid = ct_eq(tag, &expected);
  zeroize_bytes(&mut expected);
  if !valid {
    return Err(Error::Crypto("envelope authentication failed"));
  }

  let mut enc_key = derive_subkey(master_key, ENC_KEY_LABEL, enc_key_ver, nonce);
  let mut plain = ciphertext.to_vec();
  ctr_xor(&enc_key, &mut plain);
  zeroize_bytes(&mut enc_key);
  Ok(plain)
}

fn derive_subkey(
  master_key: &[u8; 32],
  label: &[u8],
  enc_key_ver: u32,
  nonce: &[u8; DKIM_NONCE_LEN],
) -> [u8; 32] {
  hmac_sha256_slices(master_key, &[label, &enc_key_ver.to_be_bytes(), nonce])
}

fn compute_envelope_tag(
  mac_key: &[u8; 32],
  enc_key_ver: u32,
  nonce: &[u8; DKIM_NONCE_LEN],
  aad: &[u8],
  ciphertext: &[u8],
) -> [u8; DKIM_TAG_LEN] {
  let aad_len = (aad.len() as u64).to_be_bytes();
  let ct_len = (ciphertext.len() as u64).to_be_bytes();
  hmac_sha256_slices(
    mac_key,
    &[
      &ENVELOPE_MAGIC,
      &enc_key_ver.to_be_bytes(),
      nonce,
      &aad_len,
      aad,
      &ct_len,
      ciphertext,
    ],
  )
}

fn ctr_xor(enc_key: &[u8; 32], buf: &mut [u8]) {
  for (idx, chunk) in buf.chunks_mut(DKIM_TAG_LEN).enumerate() {
    let counter = idx as u64;
    let mut block = hmac_sha256_slices(enc_key, &[CTR_LABEL, &counter.to_be_bytes()]);
    for (dst, src) in chunk.iter_mut().zip(block.iter()) {
      *dst ^= *src;
    }
    zeroize_bytes(&mut block);
  }
}
