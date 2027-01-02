//! Epoch-tagged, chained 64-byte `AnyFrame v1` + `WalExtHdr` CRC32C codec for `quepaxa_io::PersistRecord` batches.

mod tear;
mod wire;

use core::mem::size_of;
use std::cell::RefCell;

use anyframe::{
  ANYFRAME_HDR_LEN, AnyFrameHdr, ChecksumAlg, CompAlg, EncAlg, FrameSpec as AnyFrameSpec,
  INCOMPAT_CANONICAL_STRICT, INCOMPAT_HAS_EXT_HDR, combine_payload_crc, decode_header,
  decode_prefix,
};
use crc32c_simd::crc32c;
use ihash::{HashMap, HashMapExt};
use quepaxa_io::{PersistRecord, ValueKey};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  little_endian::{U16, U32, U64},
};

pub use self::wire::{WireProposal, WireValueKey};
use self::{
  tear::find_valid_header,
  wire::{WireRecord, WireRecordRef, borrow_record, from_wire_record},
};
pub(crate) use self::{
  tear::{is_torn_frame_tail, probe_frame_header},
  wire::{
    DataDigest, MAX_WAL_DEDUP_KEYS, WalReadDedup, WalWriteDedup, WireVoterConfig,
    from_wire_proposal, from_wire_voter_cfg, to_wire_proposal, to_wire_voter_cfg,
  },
};
use crate::error::{DriverErr, DriverResult};

thread_local! {
  static WAL_CODEC_BUF: RefCell<icode::Buffer> = RefCell::new(icode::Buffer::new());
}

/// Magic prefix identifying a witness durable log frame.
pub(crate) const FRAME_MAGIC: [u8; 4] = *b"QPXW";
/// `AnyFrame v1` format version (`v4`: 24-byte `AnyFrameHdr` + 40-byte `WalExtHdr`).
const FRAME_VER: u16 = 4;
/// 40-byte extended WAL header word count (`10 * 4` bytes).
const WAL_EXT_HDR_WORDS: u8 = 10;
const WAL_EXT_HDR_LEN: usize = 10 * 4;
const WAL_INCOMPAT_MASK: u16 = INCOMPAT_HAS_EXT_HDR | INCOMPAT_CANONICAL_STRICT;
/// Flag bit marking a standalone checkpoint frame.
const FLAG_CHECKPOINT: u8 = 1 << 0;
/// Fixed byte length of [`WalFrameHeader`] (`24 B AnyFrameHdr + 40 B WalExtHdr`).
pub const WAL_FRAME_HEADER_LEN: usize = ANYFRAME_HDR_LEN + WAL_EXT_HDR_LEN;
/// Upper bound rejecting corrupt oversized record payloads before allocation.
const MAX_FRAME_BYTE: usize = 64 * 1024 * 1024;

/// Cluster and replica identity stamped into durable WAL and checkpoint headers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WalIdentity {
  /// Owning cluster identifier (`0` when unbound in unit logs).
  pub cluster_id: u64,
  /// Owning local witness replica identifier (`0` when unbound in unit logs).
  pub replica_id: u64,
}

impl WalIdentity {
  /// Constructs a bound `(cluster_id, replica_id)` identity when both identifiers are non-zero.
  pub const fn new(cluster_id: u64, replica_id: u64) -> Option<Self> {
    if cluster_id != 0 && replica_id != 0 {
      Some(Self {
        cluster_id,
        replica_id,
      })
    } else {
      None
    }
  }

  /// Returns `true` when both `cluster_id` and `replica_id` are non-zero.
  pub const fn is_bound(&self) -> bool {
    self.cluster_id != 0 && self.replica_id != 0
  }

  /// Returns `true` when both `cluster_id` and `replica_id` are zero.
  pub const fn is_unbound(&self) -> bool {
    self.cluster_id == 0 && self.replica_id == 0
  }

  /// Returns `true` when exactly one of `cluster_id` or `replica_id` is zero.
  pub(crate) const fn is_half_zero(&self) -> bool {
    (self.cluster_id == 0) != (self.replica_id == 0)
  }
}

#[inline]
fn reject_half_zero_identity(identity: WalIdentity) -> DriverResult<()> {
  if identity.is_half_zero() {
    return Err(DriverErr::InvalidState(
      "half-zero wal identity is forbidden".into(),
    ));
  }
  Ok(())
}

/// Parameters controlling [`encode_wal_frame`] header generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FrameSpec {
  /// Monotonic checkpoint epoch tag.
  pub epoch: u64,
  /// Monotonic sequence number within the WAL stream (`0` for checkpoints and first WAL frame).
  pub frame_seq: u64,
  /// Header CRC32C of the immediately preceding WAL frame (`0` at stream start).
  pub parent_crc: u32,
  /// Cluster and replica identity bound to this durable frame.
  pub identity: WalIdentity,
  /// Whether this frame encodes an atomic checkpoint instead of an append-only WAL batch.
  pub is_checkpoint: bool,
}

/// Aligned 64-byte `AnyFrame v1` + `WalExtHdr` chained header preceding every WAL/checkpoint payload.
#[repr(C)]
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
pub struct WalFrameHeader {
  /// Fixed magic bytes (`b"QPXW"`).
  pub magic: [u8; 4],
  /// `AnyFrame v1` domain format version (`4`).
  pub format_ver: U16,
  /// `AnyFrame v1` packed checksum/compression byte (`0` = CRC32C + Raw).
  pub comp_and_checksum: u8,
  /// `AnyFrame v1` packed ext-header word count (`10 << 4 = 0xA0`) and encryption byte (`0`).
  pub enc_alg: u8,
  /// Forward-compatible `AnyFrame v1` flags.
  pub compat_flags: U16,
  /// Required `AnyFrame v1` feature flags (`INCOMPAT_HAS_EXT_HDR | INCOMPAT_CANONICAL_STRICT`).
  pub incompat_flags: U16,
  /// Byte length of `WalExtHdr` (`40`) plus encoded `WireRecord` payload.
  pub payload_len: U32,
  /// Castagnoli CRC32C checksum covering `WalExtHdr || record_payload`.
  pub payload_crc: U32,
  /// Castagnoli CRC32C checksum covering `AnyFrame v1` header bytes `[0..20]`.
  pub hdr_crc: U32,
  /// Monotonic checkpoint epoch tag.
  pub epoch: U64,
  /// Monotonic frame sequence number in the current WAL chain.
  pub frame_seq: U64,
  /// Bound cluster identifier.
  pub cluster_id: U64,
  /// Bound replica identifier.
  pub replica_id: U64,
  /// Previous frame's `hdr_crc` (`0` at chain root).
  pub parent_crc: U32,
  /// WAL frame flags (`FLAG_CHECKPOINT` for checkpoints).
  pub wal_flags: u8,
  /// Reserved bytes; must be all zeroes.
  pub reserved: [u8; 3],
}

const _: () = {
  assert!(size_of::<WalFrameHeader>() == 64);
  assert!(size_of::<WalFrameHeader>() == WAL_FRAME_HEADER_LEN);
};

fn encode_wire_slice(
  slice: &[WireRecordRef<'_>],
  finish: impl FnOnce(&[u8]) -> DriverResult<(Vec<u8>, u32)>,
) -> DriverResult<(Vec<u8>, u32)> {
  WAL_CODEC_BUF.with(|cell| {
    if let Ok(mut buf) = cell.try_borrow_mut() {
      let payload = buf.encode(slice);
      finish(payload)
    } else {
      let mut local_buf = icode::Buffer::new();
      let payload = local_buf.encode(slice);
      finish(payload)
    }
  })
}

pub(crate) fn encode_wal_frame_with_dedup(
  spec: FrameSpec,
  records: &[PersistRecord],
  dedup: &mut WalWriteDedup<'_>,
) -> DriverResult<(Vec<u8>, u32)> {
  reject_half_zero_identity(spec.identity)?;
  let finish = |payload: &[u8]| -> DriverResult<(Vec<u8>, u32)> {
    if payload.len() > MAX_FRAME_BYTE {
      return Err(DriverErr::Codec(
        "witness frame exceeds 64 MiB limit".into(),
      ));
    }
    let mut hdr = WalFrameHeader {
      magic: FRAME_MAGIC,
      format_ver: U16::new(FRAME_VER),
      comp_and_checksum: 0,
      enc_alg: WAL_EXT_HDR_WORDS << 4,
      compat_flags: U16::ZERO,
      incompat_flags: U16::new(WAL_INCOMPAT_MASK),
      payload_len: U32::ZERO,
      payload_crc: U32::ZERO,
      hdr_crc: U32::ZERO,
      epoch: U64::new(spec.epoch),
      frame_seq: U64::new(spec.frame_seq),
      cluster_id: U64::new(spec.identity.cluster_id),
      replica_id: U64::new(spec.identity.replica_id),
      parent_crc: U32::new(spec.parent_crc),
      wal_flags: u8::from(spec.is_checkpoint),
      reserved: [0_u8; 3],
    };
    let ext_bytes = &hdr.as_bytes()[ANYFRAME_HDR_LEN..WAL_FRAME_HEADER_LEN];
    let ext_crc = crc32c(ext_bytes);
    let rec_crc = crc32c(payload);
    let payload_len_u64 = u64::try_from(payload.len())
      .map_err(|_| DriverErr::Codec("witness frame exceeds u64 limit".into()))?;
    let combined_crc = combine_payload_crc(ext_crc, rec_crc, payload_len_u64);
    let total_payload_len = WAL_EXT_HDR_LEN
      .checked_add(payload.len())
      .and_then(|n| u32::try_from(n).ok())
      .ok_or_else(|| DriverErr::Codec("witness frame exceeds u32 limit".into()))?;
    let any_spec = AnyFrameSpec {
      magic: FRAME_MAGIC,
      format_ver: FRAME_VER,
      checksum_alg: ChecksumAlg::Crc32c,
      comp_alg: CompAlg::Raw,
      enc_alg: EncAlg::None,
      ext_hdr_words: WAL_EXT_HDR_WORDS,
      compat_flags: 0,
      incompat_flags: WAL_INCOMPAT_MASK,
    };
    let any_hdr = AnyFrameHdr::from_spec(any_spec, total_payload_len, combined_crc)
      .map_err(|err| DriverErr::Codec(format!("anyframe header error: {err}").into()))?;
    let hdr_bytes = any_hdr.encode();
    hdr.as_mut_bytes()[..ANYFRAME_HDR_LEN].copy_from_slice(&hdr_bytes);

    let mut out = Vec::with_capacity(WAL_FRAME_HEADER_LEN + payload.len());
    out.extend_from_slice(hdr.as_bytes());
    out.extend_from_slice(payload);
    Ok((out, any_hdr.hdr_crc))
  };

  match records {
    [] => encode_wire_slice(&[], finish),
    [r0] => {
      let arr = [borrow_record(r0, dedup)];
      encode_wire_slice(&arr, finish)
    }
    [r0, r1] => {
      let arr = [borrow_record(r0, dedup), borrow_record(r1, dedup)];
      encode_wire_slice(&arr, finish)
    }
    _ => {
      let mut wire = Vec::with_capacity(records.len());
      for rec in records {
        wire.push(borrow_record(rec, dedup));
      }
      encode_wire_slice(&wire, finish)
    }
  }
}

/// Encodes a batch of [`PersistRecord`] entries with a chained 64-byte [`WalFrameHeader`], returning `(bytes, hdr_crc)`.
pub fn encode_wal_frame(
  spec: FrameSpec,
  records: &[PersistRecord],
) -> DriverResult<(Vec<u8>, u32)> {
  let empty: HashMap<ValueKey, DataDigest> = HashMap::new();
  let mut dedup = WalWriteDedup::new(&empty);
  encode_wal_frame_with_dedup(spec, records, &mut dedup)
}

pub(crate) enum FrameStep {
  Ok {
    epoch: u64,
    frame_seq: u64,
    hdr_crc: u32,
    records: Vec<PersistRecord>,
    consumed: usize,
  },
  NeedMore,
  ZeroTail,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct FrameExpect {
  pub(crate) identity: WalIdentity,
  pub(crate) frame_seq: u64,
  pub(crate) parent_crc: u32,
  pub(crate) is_checkpoint: bool,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct WalHeaderInfo {
  pub(crate) frame_seq: u64,
  pub(crate) is_checkpoint: bool,
  pub(crate) cluster_id: u64,
  pub(crate) replica_id: u64,
}

pub(crate) fn parse_verified_anyframe_prefix(bytes: &[u8]) -> DriverResult<AnyFrameHdr> {
  if bytes.len() < ANYFRAME_HDR_LEN {
    return Err(DriverErr::CorruptRecord("truncated anyframe header".into()));
  }
  let any_hdr = decode_header(bytes, WAL_INCOMPAT_MASK).map_err(|err| {
    DriverErr::CorruptRecord(format!("invalid anyframe wal header: {err}").into())
  })?;
  if any_hdr.magic != FRAME_MAGIC {
    return Err(DriverErr::CorruptRecord("invalid frame magic".into()));
  }
  if any_hdr.format_ver != FRAME_VER {
    return Err(DriverErr::CorruptRecord(
      format!("unsupported frame version {}", any_hdr.format_ver).into(),
    ));
  }
  if any_hdr.compat_flags != 0 {
    return Err(DriverErr::CorruptRecord(
      "non-zero compat_flags in wal frame header".into(),
    ));
  }
  if any_hdr.checksum_alg() != Ok(ChecksumAlg::Crc32c)
    || any_hdr.comp_alg() != Ok(CompAlg::Raw)
    || any_hdr.enc_alg_kind() != Ok(EncAlg::None)
    || any_hdr.ext_hdr_words() != WAL_EXT_HDR_WORDS
    || !any_hdr.has_incompat(WAL_INCOMPAT_MASK)
  {
    return Err(DriverErr::CorruptRecord(
      "unsupported anyframe wal header algorithms or flags".into(),
    ));
  }
  let payload_len = usize::try_from(any_hdr.payload_len)
    .map_err(|_| DriverErr::CorruptRecord("frame payload length overflow".into()))?;
  if !(WAL_EXT_HDR_LEN..=WAL_EXT_HDR_LEN + MAX_FRAME_BYTE).contains(&payload_len) {
    return Err(DriverErr::CorruptRecord(
      "frame payload length out of bounds".into(),
    ));
  }
  Ok(any_hdr)
}

pub(crate) fn parse_verified_header(bytes: &[u8]) -> DriverResult<WalFrameHeader> {
  if bytes.len() < WAL_FRAME_HEADER_LEN {
    return Err(DriverErr::CorruptRecord("truncated frame header".into()));
  }
  let _ = parse_verified_anyframe_prefix(bytes)?;
  let hdr = WalFrameHeader::read_from_bytes(&bytes[..WAL_FRAME_HEADER_LEN])
    .map_err(|_| DriverErr::CorruptRecord("invalid frame header layout".into()))?;
  if hdr.reserved != [0_u8; 3] || (hdr.wal_flags & !FLAG_CHECKPOINT) != 0 {
    return Err(DriverErr::CorruptRecord(
      "non-zero reserved header bytes or flags".into(),
    ));
  }
  Ok(hdr)
}

pub(crate) fn check_stream_header(hdr: &WalFrameHeader, expect: FrameExpect) -> DriverResult<()> {
  let is_ckpt = (hdr.wal_flags & FLAG_CHECKPOINT) != 0;
  if expect.is_checkpoint != is_ckpt {
    return Err(DriverErr::CorruptRecord(
      if expect.is_checkpoint {
        "expected checkpoint frame flag"
      } else {
        "unexpected checkpoint frame in wal stream"
      }
      .into(),
    ));
  }
  if hdr.cluster_id.get() != expect.identity.cluster_id {
    return Err(DriverErr::CorruptRecord(
      "wal cluster_id identity mismatch".into(),
    ));
  }
  if hdr.replica_id.get() != expect.identity.replica_id {
    return Err(DriverErr::CorruptRecord(
      "wal replica_id identity mismatch".into(),
    ));
  }
  let frame_seq = hdr.frame_seq.get();
  let parent_crc = hdr.parent_crc.get();
  if frame_seq != expect.frame_seq || parent_crc != expect.parent_crc {
    return Err(DriverErr::CorruptRecord(
      format!(
        "wal chain mismatch: expected seq={} parent=0x{:08x}, got seq={frame_seq} parent=0x{parent_crc:08x}",
        expect.frame_seq, expect.parent_crc
      )
      .into(),
    ));
  }
  Ok(())
}

#[inline]
pub(crate) const fn is_same_wal_later_frame(
  identity: WalIdentity,
  next_seq: u64,
  info: &WalHeaderInfo,
) -> bool {
  info.cluster_id == identity.cluster_id
    && info.replica_id == identity.replica_id
    && !info.is_checkpoint
    && info.frame_seq >= next_seq
}

/// Validates the first 64-byte frame header in `bytes` and returns its [`WalIdentity`], or `None` on empty/zero-tail.
pub fn inspect_frame_identity(bytes: &[u8]) -> DriverResult<Option<WalIdentity>> {
  if bytes.is_empty() {
    return Ok(None);
  }
  if bytes.len() < WAL_FRAME_HEADER_LEN {
    if bytes.iter().all(|&b| b == 0) {
      return Ok(None);
    }
    let cmp_len = bytes.len().min(FRAME_MAGIC.len());
    if bytes[..cmp_len] != FRAME_MAGIC[..cmp_len] {
      return Err(DriverErr::CorruptRecord("invalid frame magic".into()));
    }
    return Err(DriverErr::CorruptRecord("truncated frame header".into()));
  }
  if bytes[..WAL_FRAME_HEADER_LEN] == [0_u8; WAL_FRAME_HEADER_LEN] {
    return Ok(None);
  }
  let hdr = parse_verified_header(bytes)?;
  Ok(Some(WalIdentity {
    cluster_id: hdr.cluster_id.get(),
    replica_id: hdr.replica_id.get(),
  }))
}

pub(crate) fn try_decode_wal_frame(
  bytes: &[u8],
  expect: FrameExpect,
  dedup: &mut WalReadDedup,
) -> DriverResult<FrameStep> {
  reject_half_zero_identity(expect.identity)?;
  if bytes.len() < WAL_FRAME_HEADER_LEN {
    if bytes.iter().all(|&b| b == 0) {
      return Ok(FrameStep::NeedMore);
    }
    if bytes.len() >= ANYFRAME_HDR_LEN {
      let _ = parse_verified_anyframe_prefix(bytes)?;
      return Ok(FrameStep::NeedMore);
    }
    let cmp_len = bytes.len().min(FRAME_MAGIC.len());
    if bytes[..cmp_len] != FRAME_MAGIC[..cmp_len] {
      return Err(DriverErr::CorruptRecord("invalid frame magic".into()));
    }
    return Ok(FrameStep::NeedMore);
  }
  if bytes[..WAL_FRAME_HEADER_LEN] == [0_u8; WAL_FRAME_HEADER_LEN] {
    return Ok(FrameStep::ZeroTail);
  }
  let hdr = parse_verified_header(bytes)?;
  check_stream_header(&hdr, expect)?;
  let want_hdr_crc = hdr.hdr_crc.get();
  let frame_seq = hdr.frame_seq.get();

  let len = usize::try_from(hdr.payload_len.get())
    .map_err(|_| DriverErr::CorruptRecord("frame length overflow".into()))?;
  let end = ANYFRAME_HDR_LEN
    .checked_add(len)
    .ok_or_else(|| DriverErr::CorruptRecord("frame length overflow".into()))?;
  if bytes.len() < end {
    return Ok(FrameStep::NeedMore);
  }
  let (frame, consumed) = decode_prefix(
    bytes,
    Some(FRAME_MAGIC),
    WAL_INCOMPAT_MASK,
    WAL_EXT_HDR_LEN + MAX_FRAME_BYTE,
  )
  .map_err(|err| {
    DriverErr::CorruptRecord(format!("anyframe wal payload mismatch: {err}").into())
  })?;
  let record_payload = &frame.payload[WAL_EXT_HDR_LEN..];
  let wire: Vec<WireRecord> =
    icode::decode_exact(record_payload).map_err(|e| DriverErr::Codec(e.to_string().into()))?;
  let mut records = Vec::with_capacity(wire.len());
  for item in wire {
    records.push(from_wire_record(item, dedup)?);
  }
  Ok(FrameStep::Ok {
    epoch: hdr.epoch.get(),
    frame_seq,
    hdr_crc: want_hdr_crc,
    records,
    consumed,
  })
}

/// Decodes and validates a single checkpoint frame against `expected_id`.
pub fn decode_checkpoint_with(
  bytes: &[u8],
  expected_id: WalIdentity,
) -> DriverResult<(u64, Vec<PersistRecord>)> {
  let (last_epoch, stream) = decode_wal_slice_with(bytes, 0, expected_id, true)?;
  Ok((last_epoch, stream.records))
}

/// Result of decoding a contiguous WAL stream prefix.
pub struct DecodedWalStream {
  /// Records with `epoch >= min_epoch` in log order.
  pub records: Vec<PersistRecord>,
  /// Byte length of the valid verified prefix (excludes torn or zeroed tail).
  pub valid_len: usize,
  /// Next `frame_seq` to stamp on subsequent append.
  pub next_seq: u64,
  /// `hdr_crc` of the last valid frame (`0` when empty).
  pub tail_crc: u32,
  /// Whether replay stopped at a pre-allocated all-zero slot rather than a torn tail.
  pub saw_zero_tail: bool,
}

/// Replays WAL frames with `epoch >= min_epoch` enforcing chain linkage and identity `expected_id`.
pub fn decode_wal_stream_with(
  bytes: &[u8],
  min_epoch: u64,
  expected_id: WalIdentity,
) -> DriverResult<DecodedWalStream> {
  let (_, stream) = decode_wal_slice_with(bytes, min_epoch, expected_id, false)?;
  Ok(stream)
}

fn decode_wal_slice_with(
  bytes: &[u8],
  min_epoch: u64,
  expected_id: WalIdentity,
  is_checkpoint: bool,
) -> DriverResult<(u64, DecodedWalStream)> {
  reject_half_zero_identity(expected_id)?;
  let mut off = 0_usize;
  let mut out = Vec::new();
  let mut next_seq = 0_u64;
  let mut tail_crc = 0_u32;
  let mut last_epoch = 0_u64;
  let mut frame_cnt = 0_u64;
  let mut saw_zero_tail = false;
  let mut dedup = WalReadDedup::default();
  while off < bytes.len() {
    let expect = FrameExpect {
      identity: expected_id,
      frame_seq: next_seq,
      parent_crc: tail_crc,
      is_checkpoint,
    };
    let step = match try_decode_wal_frame(&bytes[off..], expect, &mut dedup) {
      Ok(step) => step,
      Err(err) => {
        if !is_checkpoint
          && !find_valid_header(&bytes[off..], 1, |info| {
            is_same_wal_later_frame(expected_id, next_seq, info)
          })
          && is_torn_frame_tail(off as u64, &bytes[off..], true, expect)
        {
          break;
        }
        return Err(err);
      }
    };
    match step {
      FrameStep::NeedMore => {
        if is_checkpoint {
          return Err(DriverErr::CorruptRecord(
            "truncated checkpoint frame".into(),
          ));
        }
        let rem = &bytes[off..];
        if rem.iter().all(|&b| b == 0) {
          saw_zero_tail = true;
          break;
        }
        if find_valid_header(rem, 1, |info| {
          is_same_wal_later_frame(expected_id, next_seq, info)
        }) {
          return Err(DriverErr::CorruptRecord(
            "wal frame after truncated tail".into(),
          ));
        }
        if is_torn_frame_tail(off as u64, rem, true, expect) {
          break;
        }
        return Err(DriverErr::CorruptRecord("truncated frame header".into()));
      }
      FrameStep::ZeroTail => {
        if is_checkpoint {
          return Err(DriverErr::CorruptRecord(
            "truncated checkpoint frame".into(),
          ));
        }
        let rem = &bytes[off..];
        if find_valid_header(rem, WAL_FRAME_HEADER_LEN, |info| {
          is_same_wal_later_frame(expected_id, next_seq, info)
        }) {
          return Err(DriverErr::CorruptRecord("wal frame after zero tail".into()));
        }
        if rem[WAL_FRAME_HEADER_LEN..].iter().any(|&b| b != 0) {
          return Err(DriverErr::CorruptRecord(
            "non-zero bytes after zero tail".into(),
          ));
        }
        saw_zero_tail = true;
        break;
      }
      FrameStep::Ok {
        epoch,
        frame_seq,
        hdr_crc,
        records,
        consumed,
      } => {
        frame_cnt = frame_cnt.saturating_add(1);
        last_epoch = epoch;
        if is_checkpoint || epoch >= min_epoch {
          out.extend(records);
        }
        off += consumed;
        next_seq = frame_seq.saturating_add(1);
        tail_crc = hdr_crc;
        if is_checkpoint {
          if off != bytes.len() {
            return Err(DriverErr::CorruptRecord(
              "unexpected trailing bytes in checkpoint".into(),
            ));
          }
          break;
        }
      }
    }
  }
  if is_checkpoint && frame_cnt != 1 {
    return Err(DriverErr::CorruptRecord(
      "truncated checkpoint frame".into(),
    ));
  }
  Ok((
    last_epoch,
    DecodedWalStream {
      records: out,
      valid_len: off,
      next_seq,
      tail_crc,
      saw_zero_tail,
    },
  ))
}
