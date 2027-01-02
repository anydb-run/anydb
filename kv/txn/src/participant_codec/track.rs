//! Binary encoding and decoding for durable 2PC tracking and cleanup floor records.

use core::mem::{align_of, size_of};

use anydb_spi_kv::{KvErr, KvResult};
use hlc_clock::HlcTs;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::little_endian::{U32, U64},
};

use super::checked_u32;

const TRACK_MAGIC: [u8; 2] = *b"TT";
const FLOOR_MAGIC: [u8; 2] = *b"TF";

const TRACK_HDR_LEN: usize = 34;
const FLOOR_HDR_LEN: usize = 30;

/// Fixed-width wire header (`#[repr(C)]`, 1-byte aligned) for durable 2PC tracking records.
#[repr(C)]
#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
struct TrackWireHdr {
  magic: [u8; 2],
  shard_cnt: U32,
  start_log: U32,
  txn_id: U64,
  start_ms: U64,
  min_wal_seq: U64,
}

/// Fixed-width wire header (`#[repr(C)]`, 1-byte aligned) for the durable 2PC cleanup floor.
#[repr(C)]
#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
struct FloorWireHdr {
  magic: [u8; 2],
  safe_log: U32,
  safe_ms: U64,
  absorbed_seq: U64,
  reclaimed_cnt: U64,
}

const _: () = assert!(size_of::<TrackWireHdr>() == TRACK_HDR_LEN);
const _: () = assert!(align_of::<TrackWireHdr>() == 1);
const _: () = assert!(size_of::<FloorWireHdr>() == FLOOR_HDR_LEN);
const _: () = assert!(align_of::<FloorWireHdr>() == 1);

/// Durable primary-side tracking of participant shards that have not confirmed resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnTrackRecord {
  /// Transaction identifier.
  pub txn_id: u64,
  /// Transaction start timestamp.
  pub start_ts: HlcTs,
  /// Highest WAL sequence that must be absorbed before this track can be reclaimed.
  pub min_wal_seq: u64,
  /// Sorted participant shard identifiers still awaiting confirmation.
  pub pending_shard_li: Vec<u64>,
}

/// Durable cleanup safe point recording the absorbed transaction horizon.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxnCleanupFloor {
  /// Safe timestamp: terminal decisions at or below it are reclaimable.
  pub safe_ts: HlcTs,
  /// Highest WAL sequence absorbed across participant confirmations.
  pub absorbed_seq: u64,
  /// Total number of reclaimed transaction records.
  pub reclaimed_cnt: u64,
}

/// Encodes a [`TxnTrackRecord`] into a deterministic fixed-header layout.
pub fn encode_txn_track(rec: &TxnTrackRecord) -> KvResult<Vec<u8>> {
  if rec
    .pending_shard_li
    .windows(2)
    .any(|pair| pair[0] >= pair[1])
  {
    return Err(KvErr::Internal(Box::from(
      "2pc txn track shard list must be strictly sorted",
    )));
  }
  let shard_cnt = checked_u32(rec.pending_shard_li.len(), "txn track shard_cnt")?;
  let total = rec
    .pending_shard_li
    .len()
    .checked_mul(8)
    .and_then(|n| TRACK_HDR_LEN.checked_add(n))
    .ok_or_else(|| KvErr::Internal(Box::from("txn track record exceeds usize::MAX")))?;
  let mut out = Vec::with_capacity(total);
  let hdr = TrackWireHdr {
    magic: TRACK_MAGIC,
    shard_cnt: U32::new(shard_cnt),
    start_log: U32::new(rec.start_ts.logical),
    txn_id: U64::new(rec.txn_id),
    start_ms: U64::new(rec.start_ts.physical_ms),
    min_wal_seq: U64::new(rec.min_wal_seq),
  };
  out.extend_from_slice(hdr.as_bytes());
  for &shard_id in &rec.pending_shard_li {
    out.extend_from_slice(&shard_id.to_le_bytes());
  }
  Ok(out)
}

/// Decodes a [`TxnTrackRecord`] from fixed-header WAL/LSM storage bytes.
pub fn decode_txn_track(raw: &[u8]) -> KvResult<TxnTrackRecord> {
  let (hdr, rest) = TrackWireHdr::ref_from_prefix(raw)
    .map_err(|_| KvErr::Internal(Box::from("corrupt 2pc txn track record")))?;
  if hdr.magic != TRACK_MAGIC {
    return Err(KvErr::Internal(Box::from("corrupt 2pc txn track magic")));
  }
  let shard_cnt = hdr.shard_cnt.get() as usize;
  let expected_tail = shard_cnt
    .checked_mul(8)
    .ok_or_else(|| KvErr::Internal(Box::from("corrupt 2pc txn track shard count")))?;
  if rest.len() != expected_tail {
    return Err(KvErr::Internal(Box::from(
      "corrupt 2pc txn track shard payload",
    )));
  }
  let mut pending_shard_li: Vec<u64> = Vec::with_capacity(shard_cnt);
  let (chunks, _) = rest.as_chunks::<8>();
  for chunk in chunks {
    let sid = u64::from_le_bytes(*chunk);
    if pending_shard_li.last().is_some_and(|&prev| prev >= sid) {
      return Err(KvErr::Internal(Box::from(
        "corrupt 2pc txn track shard order",
      )));
    }
    pending_shard_li.push(sid);
  }
  Ok(TxnTrackRecord {
    txn_id: hdr.txn_id.get(),
    start_ts: HlcTs::new(hdr.start_ms.get(), hdr.start_log.get()),
    min_wal_seq: hdr.min_wal_seq.get(),
    pending_shard_li,
  })
}

/// Encodes a [`TxnCleanupFloor`] into a deterministic fixed-header layout.
pub fn encode_txn_cleanup_floor(floor: &TxnCleanupFloor) -> KvResult<Vec<u8>> {
  let hdr = FloorWireHdr {
    magic: FLOOR_MAGIC,
    safe_log: U32::new(floor.safe_ts.logical),
    safe_ms: U64::new(floor.safe_ts.physical_ms),
    absorbed_seq: U64::new(floor.absorbed_seq),
    reclaimed_cnt: U64::new(floor.reclaimed_cnt),
  };
  Ok(hdr.as_bytes().to_vec())
}

/// Decodes a [`TxnCleanupFloor`] from fixed-header WAL/LSM storage bytes.
pub fn decode_txn_cleanup_floor(raw: &[u8]) -> KvResult<TxnCleanupFloor> {
  let hdr = FloorWireHdr::ref_from_bytes(raw)
    .map_err(|_| KvErr::Internal(Box::from("corrupt 2pc txn floor record")))?;
  if hdr.magic != FLOOR_MAGIC {
    return Err(KvErr::Internal(Box::from("corrupt 2pc txn floor magic")));
  }
  Ok(TxnCleanupFloor {
    safe_ts: HlcTs::new(hdr.safe_ms.get(), hdr.safe_log.get()),
    absorbed_seq: hdr.absorbed_seq.get(),
    reclaimed_cnt: hdr.reclaimed_cnt.get(),
  })
}
