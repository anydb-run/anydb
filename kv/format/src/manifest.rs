//! Versioned `icode` Manifest codec with CRC32C framing, explicit bounds, and evolution support.

use crate::{
  codec::{Crc32cHasher, checked_u32, read_u16_le, read_u32_le},
  error::{FormatErr, FormatResult},
  sst::FORMAT_VER,
};

/// Explicit Manifest file magic bytes (`AMNF`).
pub const MANIFEST_MAGIC: [u8; 4] = *b"AMNF";
/// Fixed Manifest header length (`magic(4) + ver(2) + len(4) + crc32c(4)`).
pub const MANIFEST_HEADER_LEN: usize = 14;
/// Default maximum SST metadata entries accepted in one Manifest.
pub const DEFAULT_MAX_MANIFEST_SSTS: usize = 1_048_576;
/// Default maximum total byte budget for a Manifest payload (64 MiB).
pub const DEFAULT_MAX_MANIFEST_BYTES: usize = 64 * 1024 * 1024;
/// Default maximum key byte length inside [`SstMeta`].
pub const DEFAULT_MAX_MANIFEST_KEY_BYTES: usize = 64 * 1024;

/// Bounds enforced when encoding or decoding a [`Manifest`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ManifestLimits {
  /// Maximum number of [`SstMeta`] entries.
  pub max_sst_cnt: usize,
  /// Maximum payload/expanded byte budget.
  pub max_total_bytes: usize,
  /// Maximum byte length of `min_key` or `max_key` in each [`SstMeta`].
  pub max_key_bytes: usize,
}

impl Default for ManifestLimits {
  fn default() -> Self {
    Self {
      max_sst_cnt: DEFAULT_MAX_MANIFEST_SSTS,
      max_total_bytes: DEFAULT_MAX_MANIFEST_BYTES,
      max_key_bytes: DEFAULT_MAX_MANIFEST_KEY_BYTES,
    }
  }
}

/// Metadata describing one immutable SST object belonging to a shard LSM.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct SstMeta {
  /// Monotonic SST identifier within the shard.
  pub sst_id: u64,
  /// LSM level (`0` for freshly flushed SSTs).
  pub level: u8,
  /// Relative object-storage key.
  pub obj_key: String,
  /// Smallest key stored in this SST.
  pub min_key: Vec<u8>,
  /// Largest key stored in this SST.
  pub max_key: Vec<u8>,
  /// Total encoded object size in bytes.
  pub size_byte: u64,
  /// Number of entries inside this SST.
  pub entry_cnt: u64,
}

/// Authoritative shard LSM manifest persisted with `PutMode::Fence`.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct Manifest {
  /// Virtual shard identifier.
  pub shard_id: u64,
  /// Fencing epoch that wrote this manifest.
  pub epoch: u64,
  /// Next SST identifier to allocate on flush or compaction.
  pub next_sst_id: u64,
  /// Highest WAL sequence durably absorbed into flushed SSTs.
  pub wal_flushed_seq: u64,
  /// Lowest sequence protected from GC (e.g. active snapshot / compaction pin).
  pub low_watermark_seq: u64,
  /// Active SST tables sorted by level / flush order.
  pub sst_li: Vec<SstMeta>,
}

fn validate_manifest(manifest: &Manifest, limits: ManifestLimits) -> FormatResult<()> {
  if manifest.sst_li.len() > limits.max_sst_cnt {
    return Err(FormatErr::PayloadTooLarge {
      len: manifest.sst_li.len(),
      limit: limits.max_sst_cnt,
    });
  }
  let mut expanded = 0_usize;
  for meta in &manifest.sst_li {
    if meta.min_key.len() > limits.max_key_bytes {
      return Err(FormatErr::PayloadTooLarge {
        len: meta.min_key.len(),
        limit: limits.max_key_bytes,
      });
    }
    if meta.max_key.len() > limits.max_key_bytes {
      return Err(FormatErr::PayloadTooLarge {
        len: meta.max_key.len(),
        limit: limits.max_key_bytes,
      });
    }
    expanded = expanded
      .checked_add(meta.obj_key.len())
      .and_then(|v| v.checked_add(meta.min_key.len()))
      .and_then(|v| v.checked_add(meta.max_key.len()))
      .ok_or(FormatErr::PayloadTooLarge {
        len: usize::MAX,
        limit: limits.max_total_bytes,
      })?;
    if expanded > limits.max_total_bytes {
      return Err(FormatErr::PayloadTooLarge {
        len: expanded,
        limit: limits.max_total_bytes,
      });
    }
  }
  Ok(())
}

/// Encodes a [`Manifest`] with checked `u32` bounds and default [`ManifestLimits`].
pub fn try_encode_manifest(manifest: &Manifest) -> FormatResult<Vec<u8>> {
  let limits = ManifestLimits::default();
  validate_manifest(manifest, limits)?;
  let payload = icode::encode(manifest);
  if payload.len() > limits.max_total_bytes {
    return Err(FormatErr::PayloadTooLarge {
      len: payload.len(),
      limit: limits.max_total_bytes,
    });
  }
  let len = checked_u32(payload.len())?;
  let mut header_prefix = [0_u8; 10];
  header_prefix[0..4].copy_from_slice(&MANIFEST_MAGIC);
  header_prefix[4..6].copy_from_slice(&FORMAT_VER.to_le_bytes());
  header_prefix[6..10].copy_from_slice(&len.to_le_bytes());

  let mut hasher = Crc32cHasher::new();
  hasher.update(&header_prefix);
  hasher.update(&payload);
  let sum = hasher.finalize();

  let mut out = Vec::with_capacity(MANIFEST_HEADER_LEN + payload.len());
  out.extend_from_slice(&header_prefix);
  out.extend_from_slice(&sum.to_le_bytes());
  out.extend_from_slice(&payload);
  Ok(out)
}

/// Encodes a [`Manifest`] as `[magic: 4][ver: 2][len: 4][crc32c: 4][icode payload]`.
pub fn encode_manifest(manifest: &Manifest) -> Vec<u8> {
  try_encode_manifest(manifest).unwrap_or_default()
}

/// Verifies magic, version, length, and CRC32C and decodes a [`Manifest`] with default bounds.
pub fn decode_manifest(raw: &[u8]) -> FormatResult<Manifest> {
  decode_manifest_with_limits(raw, ManifestLimits::default())
}

/// Verifies magic, version, exact length, CRC32C, and expanded memory/column limits.
pub fn decode_manifest_with_limits(raw: &[u8], limits: ManifestLimits) -> FormatResult<Manifest> {
  if raw.len() < MANIFEST_HEADER_LEN {
    return Err(FormatErr::Truncated);
  }
  if raw[0..4] != MANIFEST_MAGIC {
    return Err(FormatErr::BadMagic);
  }
  let ver = read_u16_le(raw, 4)?;
  if ver != FORMAT_VER {
    return Err(FormatErr::UnsupportedVer(ver));
  }
  let declared_len = read_u32_le(raw, 6)? as usize;
  let expected = read_u32_le(raw, 10)?;
  if declared_len > limits.max_total_bytes {
    return Err(FormatErr::PayloadTooLarge {
      len: declared_len,
      limit: limits.max_total_bytes,
    });
  }
  let payload = &raw[MANIFEST_HEADER_LEN..];
  if payload.len() < declared_len {
    return Err(FormatErr::Truncated);
  }
  if payload.len() > declared_len {
    return Err(FormatErr::InvalidBlock(Box::from(
      "trailing bytes after manifest payload",
    )));
  }

  let mut hasher = Crc32cHasher::new();
  hasher.update(&raw[0..10]);
  hasher.update(payload);
  let actual = hasher.finalize();
  if expected != actual {
    return Err(FormatErr::CorruptCrc { expected, actual });
  }

  let manifest: Manifest =
    icode::decode(payload).map_err(|e| FormatErr::Codec(format!("{e:?}").into()))?;
  validate_manifest(&manifest, limits)?;
  Ok(manifest)
}
