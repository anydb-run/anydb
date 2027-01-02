//! Versioned DKIM master keyring and canonical AEAD associated-data builder.

use core::fmt;

use crate::crypto::zeroize_bytes;

/// Fixed AAD byte length emitted by [`dkim_aad`].
pub const DKIM_AAD_LEN: usize = 8 + 8 + 1 + 8 + 4;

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
