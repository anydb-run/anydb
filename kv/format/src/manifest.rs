//! Versioned `icode` Manifest codec with CRC32 framing and forward compatibility.

use crc32fast::hash as crc32;

use crate::{
  error::{FormatErr, FormatResult},
  sst::FORMAT_VER,
};

/// Explicit Manifest file magic bytes (`AMNF`).
pub const MANIFEST_MAGIC: [u8; 4] = *b"AMNF";
const MANIFEST_HEADER_LEN: usize = 10;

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

/// Encodes a [`Manifest`] as `[magic: 4][ver: 2][crc32: 4][icode payload]`.
pub fn encode_manifest(manifest: &Manifest) -> Vec<u8> {
  let payload = icode::encode(manifest);
  let sum = crc32(&payload);
  let mut out = Vec::with_capacity(MANIFEST_HEADER_LEN + payload.len());
  out.extend_from_slice(&MANIFEST_MAGIC);
  out.extend_from_slice(&FORMAT_VER.to_le_bytes());
  out.extend_from_slice(&sum.to_le_bytes());
  out.extend_from_slice(&payload);
  out
}

/// Verifies magic, version, and CRC32 and decodes a [`Manifest`] via `icode`.
pub fn decode_manifest(raw: &[u8]) -> FormatResult<Manifest> {
  if raw.len() < MANIFEST_HEADER_LEN {
    return Err(FormatErr::Truncated);
  }
  if raw[0..4] != MANIFEST_MAGIC {
    return Err(FormatErr::BadMagic);
  }
  let ver = u16::from_le_bytes([raw[4], raw[5]]);
  if ver != FORMAT_VER {
    return Err(FormatErr::UnsupportedVer(ver));
  }
  let expected = u32::from_le_bytes([raw[6], raw[7], raw[8], raw[9]]);
  let payload = &raw[MANIFEST_HEADER_LEN..];
  let actual = crc32(payload);
  if expected != actual {
    return Err(FormatErr::CorruptCrc { expected, actual });
  }
  icode::decode(payload).map_err(|e| FormatErr::Codec(format!("{e:?}").into()))
}
