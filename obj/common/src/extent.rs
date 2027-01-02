//! Fixed-length physical extent identifiers and canonical key codecs (`FD2_12`).

use core::fmt::{Display, Formatter, Result as FmtResult};

use anydb_spi_obj::{ObjErr, ObjKey};
use anydb_spi_type::{PoolId, SetId};
use icode::{Decode, Encode};
use ihash::{hash64, hash128};

/// Canonical 24-byte physical extent identifier decoupled from arbitrary logical key paths.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Encode, Decode)]
pub struct ExtentId {
  /// Owning storage pool identifier.
  pub pool_id: u32,
  /// Owning erasure set identifier.
  pub set_id: u32,
  /// Globally monotonic object generation version.
  pub version: u64,
  /// 64-bit collision guard derived from the logical object key.
  pub obj_hash: u64,
}

impl ExtentId {
  /// Encoded byte width of [`ExtentId`] in canonical little-endian form.
  pub const WIRE_LEN: usize = 24;

  /// Builds an [`ExtentId`] from physical placement `(pool_id, set_id, version)` and logical `key`.
  #[must_use]
  pub fn new(pool_id: PoolId, set_id: SetId, version: u64, key: &ObjKey) -> Self {
    Self {
      pool_id: pool_id.0,
      set_id: set_id.0,
      version,
      obj_hash: hash64(key.as_str().as_bytes()),
    }
  }

  /// Builds an [`ExtentId`] directly from raw numeric parts.
  #[must_use]
  pub const fn from_parts(pool_id: u32, set_id: u32, version: u64, obj_hash: u64) -> Self {
    Self {
      pool_id,
      set_id,
      version,
      obj_hash,
    }
  }

  /// Serializes this extent identifier to fixed 24-byte little-endian layout.
  #[must_use]
  pub fn to_le_bytes(self) -> [u8; Self::WIRE_LEN] {
    let mut out = [0_u8; Self::WIRE_LEN];
    out[0..4].copy_from_slice(&self.pool_id.to_le_bytes());
    out[4..8].copy_from_slice(&self.set_id.to_le_bytes());
    out[8..16].copy_from_slice(&self.version.to_le_bytes());
    out[16..24].copy_from_slice(&self.obj_hash.to_le_bytes());
    out
  }

  /// Deserializes an [`ExtentId`] from fixed 24-byte little-endian layout.
  #[must_use]
  pub fn from_le_bytes(raw: [u8; Self::WIRE_LEN]) -> Self {
    Self {
      pool_id: u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]),
      set_id: u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]),
      version: u64::from_le_bytes([
        raw[8], raw[9], raw[10], raw[11], raw[12], raw[13], raw[14], raw[15],
      ]),
      obj_hash: u64::from_le_bytes([
        raw[16], raw[17], raw[18], raw[19], raw[20], raw[21], raw[22], raw[23],
      ]),
    }
  }
}

impl Display for ExtentId {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    write!(
      f,
      "{:08x}{:08x}{:016x}{:016x}",
      self.pool_id, self.set_id, self.version, self.obj_hash
    )
  }
}

#[inline]
fn is_lower_hex(raw: &str, expected_len: usize) -> bool {
  raw.len() == expected_len
    && raw
      .bytes()
      .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Single authoritative codec for fixed-width physical shard, GC intent, and heal stage keys.
pub struct ExtentKeyCodec;

impl ExtentKeyCodec {
  /// Prefix of physical chunk-shard keys on drive stores (`e/<48-hex>/<8-hex>/<4-hex>`).
  pub const SHARD_PREFIX: &'static str = "e/";
  /// Prefix of pool garbage-collection intent keys (`sys/pool/gc/<0|1>/<48-hex>`).
  pub const GC_PREFIX: &'static str = "sys/pool/gc/";
  /// Prefix of windowed heal staging keys (`sys/heal/stage/<16-hex>/<32-hex>/...`).
  pub const STAGE_PREFIX: &'static str = "sys/heal/stage/";
  /// Exact byte length of an encoded physical shard key (`e/` + 48 + `/` + 8 + `/` + 4).
  pub const SHARD_KEY_LEN: usize = 64;

  /// Encodes a fixed-length 64-byte physical chunk-shard key decoupled from logical paths.
  pub fn encode_shard_key(
    extent: ExtentId,
    chunk_idx: u32,
    shard_idx: u16,
  ) -> Result<ObjKey, ObjErr> {
    ObjKey::parse(&format!("e/{extent}/{chunk_idx:08x}/{shard_idx:04x}"))
  }

  /// Decodes a fixed-length physical shard key into `(ExtentId, chunk_idx, shard_idx)`.
  #[must_use]
  pub fn decode_shard_key(raw: &str) -> Option<(ExtentId, u32, u16)> {
    if raw.len() != Self::SHARD_KEY_LEN || !raw.starts_with(Self::SHARD_PREFIX) {
      return None;
    }
    let bytes = raw.as_bytes();
    if bytes[50] != b'/' || bytes[59] != b'/' {
      return None;
    }
    let ext_hex = &raw[2..50];
    let chunk_hex = &raw[51..59];
    let shard_hex = &raw[60..64];
    if !is_lower_hex(ext_hex, 48) || !is_lower_hex(chunk_hex, 8) || !is_lower_hex(shard_hex, 4) {
      return None;
    }
    let Ok(pool_id) = u32::from_str_radix(&ext_hex[0..8], 16) else {
      return None;
    };
    let Ok(set_id) = u32::from_str_radix(&ext_hex[8..16], 16) else {
      return None;
    };
    let Ok(version) = u64::from_str_radix(&ext_hex[16..32], 16) else {
      return None;
    };
    let Ok(obj_hash) = u64::from_str_radix(&ext_hex[32..48], 16) else {
      return None;
    };
    let Ok(chunk_idx) = u32::from_str_radix(chunk_hex, 16) else {
      return None;
    };
    let Ok(shard_idx) = u16::from_str_radix(shard_hex, 16) else {
      return None;
    };
    Some((
      ExtentId::from_parts(pool_id, set_id, version, obj_hash),
      chunk_idx,
      shard_idx,
    ))
  }

  /// Encodes a fixed-length GC intent key in `sys/pool/gc/` without embedding logical paths.
  pub fn encode_gc_intent_key(defer_grace: bool, extent: ExtentId) -> Result<ObjKey, ObjErr> {
    let bucket = u8::from(defer_grace);
    ObjKey::parse(&format!("{}{bucket}/{extent}", Self::GC_PREFIX))
  }

  /// Derives a fixed 16-byte owner digest from the primary shard key for heal staging isolation.
  #[must_use]
  pub fn stage_owner_digest(key0: &ObjKey) -> u128 {
    hash128(key0.as_str().as_bytes())
  }

  /// Returns the fixed-length per-object staging prefix `sys/heal/stage/<gen:016x>/<owner:032x>/`.
  #[must_use]
  pub fn encode_stage_owner_prefix(generation: u64, key0: &ObjKey) -> String {
    let owner = Self::stage_owner_digest(key0);
    format!("{}{generation:016x}/{owner:032x}/", Self::STAGE_PREFIX)
  }

  /// Encodes a fixed-length staging part key `sys/heal/stage/<gen:016x>/<owner:032x>/<target:04x>/<off:016x>`.
  pub fn encode_stage_part_key(
    generation: u64,
    key0: &ObjKey,
    target_idx: u16,
    off: u64,
  ) -> Result<ObjKey, ObjErr> {
    let owner = Self::stage_owner_digest(key0);
    ObjKey::parse(&format!(
      "{}{generation:016x}/{owner:032x}/{target_idx:04x}/{off:016x}",
      Self::STAGE_PREFIX
    ))
  }

  /// Encodes a fixed-length staging resume state key `sys/heal/stage/<gen:016x>/<owner:032x>/state`.
  pub fn encode_stage_state_key(generation: u64, key0: &ObjKey) -> Result<ObjKey, ObjErr> {
    let owner = Self::stage_owner_digest(key0);
    ObjKey::parse(&format!(
      "{}{generation:016x}/{owner:032x}/state",
      Self::STAGE_PREFIX
    ))
  }

  /// Parses fixed-offset staging key ownership `(generation, owner_hex)` without `rsplit_once`.
  #[must_use]
  pub fn decode_stage_owner(raw: &str) -> Option<(u64, &str)> {
    let rest = raw.strip_prefix(Self::STAGE_PREFIX)?;
    // `<gen:16>/<owner:32>/...` -> minimum `"<16>/<32>/state"` = 55 bytes
    if rest.len() < 55 {
      return None;
    }
    let bytes = rest.as_bytes();
    if bytes[16] != b'/' || bytes[49] != b'/' {
      return None;
    }
    let gen_hex = &rest[0..16];
    let owner_hex = &rest[17..49];
    if !is_lower_hex(gen_hex, 16) || !is_lower_hex(owner_hex, 32) {
      return None;
    }
    let tail = &rest[50..];
    if tail == "state" {
      let Ok(gen_id) = u64::from_str_radix(gen_hex, 16) else {
        return None;
      };
      return Some((gen_id, owner_hex));
    }
    // `<target:4>/<off:16>` = 21 bytes
    if tail.len() != 21 || tail.as_bytes()[4] != b'/' {
      return None;
    }
    let target_hex = &tail[0..4];
    let off_hex = &tail[5..21];
    if !is_lower_hex(target_hex, 4) || !is_lower_hex(off_hex, 16) {
      return None;
    }
    let Ok(gen_id) = u64::from_str_radix(gen_hex, 16) else {
      return None;
    };
    Some((gen_id, owner_hex))
  }
}
