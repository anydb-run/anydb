//! Epoch-tagged, chained 64-byte `zerocopy` CRC32C binary codec for `quepaxa_io::PersistRecord` batches.

mod wire;

use core::mem::size_of;
use std::cell::RefCell;

use crc32c_simd::crc32c;
use hio_fs::{is_eof_header_sector_tear, is_eof_sector_tear};
use ihash::{HashMap, HashMapExt};
use quepaxa_io::{PersistRecord, ValueKey};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  little_endian::{U16, U32, U64},
};

pub(crate) use self::wire::{
  DataDigest, MAX_WAL_DEDUP_KEYS, WalReadDedup, WalWriteDedup, WireVoterConfig, from_wire_proposal,
  from_wire_voter_cfg, to_wire_proposal, to_wire_voter_cfg,
};
pub use self::wire::{WireProposal, WireValueKey};
use self::wire::{WireRecord, WireRecordRef, borrow_record, from_wire_record};
use crate::error::{DriverErr, DriverResult};

thread_local! {
  static WAL_CODEC_BUF: RefCell<icode::Buffer> = RefCell::new(icode::Buffer::new());
}

/// Magic prefix identifying a witness durable log frame.
pub(crate) const FRAME_MAGIC: [u8; 4] = *b"QPXW";
/// Wire format version byte (`v3`: 64-byte chained CRC32C header).
const FRAME_VER: u8 = 3;
/// Flag bit marking a standalone checkpoint frame.
const FLAG_CHECKPOINT: u8 = 1 << 0;
/// Fixed byte length of [`WalFrameHeader`].
pub const WAL_FRAME_HEADER_LEN: usize = 64;
/// Upper bound rejecting corrupt oversized frame payloads before allocation.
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

/// Aligned 64-byte chained header preceding every durable WAL or checkpoint payload.
#[repr(C)]
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
pub struct WalFrameHeader {
  /// Fixed magic bytes (`b"QPXW"`).
  pub magic: [u8; 4],
  /// Wire format version (`3`).
  pub ver: u8,
  /// Frame flag bits (`FLAG_CHECKPOINT` for checkpoints).
  pub flags: u8,
  /// Header byte length (`64`).
  pub hdr_len: U16,
  /// Payload byte length following the 64-byte header.
  pub payload_len: U32,
  /// Castagnoli CRC32C checksum over the encoded payload bytes.
  pub payload_crc: U32,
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
  /// Reserved bytes; must be all zeroes.
  pub reserved: [u8; 8],
  /// Castagnoli CRC32C checksum over header bytes `[0..60]`.
  pub hdr_crc: U32,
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
    let payload_len = payload.len() as u32;
    let payload_crc = crc32c(payload);
    let mut hdr = WalFrameHeader {
      magic: FRAME_MAGIC,
      ver: FRAME_VER,
      flags: u8::from(spec.is_checkpoint),
      hdr_len: U16::new(WAL_FRAME_HEADER_LEN as u16),
      payload_len: U32::new(payload_len),
      payload_crc: U32::new(payload_crc),
      epoch: U64::new(spec.epoch),
      frame_seq: U64::new(spec.frame_seq),
      cluster_id: U64::new(spec.identity.cluster_id),
      replica_id: U64::new(spec.identity.replica_id),
      parent_crc: U32::new(spec.parent_crc),
      reserved: [0_u8; 8],
      hdr_crc: U32::ZERO,
    };
    let hdr_crc = crc32c(&hdr.as_bytes()[..60]);
    hdr.hdr_crc = U32::new(hdr_crc);

    let mut out = Vec::with_capacity(WAL_FRAME_HEADER_LEN + payload.len());
    out.extend_from_slice(hdr.as_bytes());
    out.extend_from_slice(payload);
    Ok((out, hdr_crc))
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

fn parse_verified_header(bytes: &[u8]) -> DriverResult<WalFrameHeader> {
  let hdr = WalFrameHeader::read_from_bytes(&bytes[..WAL_FRAME_HEADER_LEN])
    .map_err(|_| DriverErr::CorruptRecord("invalid frame header layout".into()))?;
  if hdr.magic != FRAME_MAGIC {
    return Err(DriverErr::CorruptRecord("invalid frame magic".into()));
  }
  if hdr.ver != FRAME_VER {
    return Err(DriverErr::CorruptRecord(
      format!("unsupported frame version {}", hdr.ver).into(),
    ));
  }
  if usize::from(hdr.hdr_len.get()) != WAL_FRAME_HEADER_LEN {
    return Err(DriverErr::CorruptRecord(
      "invalid frame header length".into(),
    ));
  }
  if hdr.reserved != [0_u8; 8] || (hdr.flags & !FLAG_CHECKPOINT) != 0 {
    return Err(DriverErr::CorruptRecord(
      "non-zero reserved header bytes or flags".into(),
    ));
  }
  let want_hdr_crc = hdr.hdr_crc.get();
  let got_hdr_crc = crc32c(&bytes[..60]);
  if got_hdr_crc != want_hdr_crc {
    return Err(DriverErr::CorruptRecord(
      format!("frame header crc mismatch: expected 0x{want_hdr_crc:08x}, got 0x{got_hdr_crc:08x}")
        .into(),
    ));
  }
  Ok(hdr)
}

fn check_stream_header(hdr: &WalFrameHeader, expect: FrameExpect) -> DriverResult<()> {
  let is_ckpt = (hdr.flags & FLAG_CHECKPOINT) != 0;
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

pub(crate) fn probe_frame_header(bytes: &[u8]) -> Option<WalHeaderInfo> {
  if bytes.len() < WAL_FRAME_HEADER_LEN {
    return None;
  }
  let hdr = parse_verified_header(bytes).ok()?;
  Some(WalHeaderInfo {
    frame_seq: hdr.frame_seq.get(),
    is_checkpoint: (hdr.flags & FLAG_CHECKPOINT) != 0,
    cluster_id: hdr.cluster_id.get(),
    replica_id: hdr.replica_id.get(),
  })
}

fn validate_torn_header_prefix(prefix: &[u8], expect: FrameExpect) -> bool {
  let magic_len = prefix.len().min(FRAME_MAGIC.len());
  if prefix[..magic_len] != FRAME_MAGIC[..magic_len] {
    return false;
  }
  if let Some(&ver) = prefix.get(4)
    && ver != FRAME_VER
  {
    return false;
  }
  if let Some(&flags) = prefix.get(5) {
    if (flags & !FLAG_CHECKPOINT) != 0 {
      return false;
    }
    if expect.is_checkpoint != ((flags & FLAG_CHECKPOINT) != 0) {
      return false;
    }
  }
  if prefix.len() >= 8 {
    let Ok(hdr_len) = <[u8; 2]>::try_from(&prefix[6..8]) else {
      return false;
    };
    if usize::from(u16::from_le_bytes(hdr_len)) != WAL_FRAME_HEADER_LEN {
      return false;
    }
  }
  if prefix.len() >= 12 {
    let Ok(payload_len) = <[u8; 4]>::try_from(&prefix[8..12]) else {
      return false;
    };
    if u32::from_le_bytes(payload_len) as usize > MAX_FRAME_BYTE {
      return false;
    }
  }
  if prefix.len() >= 32 {
    let Ok(seq) = <[u8; 8]>::try_from(&prefix[24..32]) else {
      return false;
    };
    if u64::from_le_bytes(seq) != expect.frame_seq {
      return false;
    }
  }
  if prefix.len() >= 40 {
    let Ok(cluster_id) = <[u8; 8]>::try_from(&prefix[32..40]) else {
      return false;
    };
    if u64::from_le_bytes(cluster_id) != expect.identity.cluster_id {
      return false;
    }
  }
  if prefix.len() >= 48 {
    let Ok(replica_id) = <[u8; 8]>::try_from(&prefix[40..48]) else {
      return false;
    };
    if u64::from_le_bytes(replica_id) != expect.identity.replica_id {
      return false;
    }
  }
  if prefix.len() >= 52 {
    let Ok(parent_crc) = <[u8; 4]>::try_from(&prefix[48..52]) else {
      return false;
    };
    if u32::from_le_bytes(parent_crc) != expect.parent_crc {
      return false;
    }
  }
  let reserved_end = prefix.len().min(60);
  !(reserved_end > 52 && prefix[52..reserved_end].iter().any(|&b| b != 0))
}

/// Returns `true` when `bytes` starts with an EOF-torn WAL frame whose trailing bytes
/// after the tear point are strictly zero and can be truncated safely.
pub(crate) fn is_torn_frame_tail(
  abs_frame_off: u64,
  bytes: &[u8],
  is_at_eof: bool,
  expect: FrameExpect,
) -> bool {
  if !is_at_eof {
    return false;
  }
  if bytes.len() < WAL_FRAME_HEADER_LEN {
    if bytes.iter().all(|&b| b == 0) {
      return false;
    }
    return validate_torn_header_prefix(bytes, expect);
  }
  if let Ok(hdr) = parse_verified_header(bytes)
    && check_stream_header(&hdr, expect).is_ok()
  {
    let len = hdr.payload_len.get() as usize;
    if len > MAX_FRAME_BYTE {
      return false;
    }
    let Some(end) = WAL_FRAME_HEADER_LEN.checked_add(len) else {
      return false;
    };
    if bytes.len() < end {
      return true;
    }
    return is_eof_sector_tear(
      abs_frame_off,
      &bytes[..end],
      &bytes[end..],
      is_at_eof,
      WAL_FRAME_HEADER_LEN,
    );
  }
  if is_eof_header_sector_tear(
    abs_frame_off,
    bytes,
    is_at_eof,
    WAL_FRAME_HEADER_LEN,
    |prefix| validate_torn_header_prefix(prefix, expect),
  ) {
    return true;
  }
  let head = &bytes[..WAL_FRAME_HEADER_LEN];
  let nonzero = head.iter().rposition(|&b| b != 0).map_or(0, |idx| idx + 1);
  nonzero > 0
    && nonzero < WAL_FRAME_HEADER_LEN
    && head[nonzero..].iter().all(|&b| b == 0)
    && bytes[WAL_FRAME_HEADER_LEN..].iter().all(|&b| b == 0)
    && validate_torn_header_prefix(&head[..nonzero], expect)
}

pub(crate) fn find_valid_header(
  bytes: &[u8],
  from: usize,
  mut predicate: impl FnMut(&WalHeaderInfo) -> bool,
) -> bool {
  let mut i = from;
  while i + WAL_FRAME_HEADER_LEN <= bytes.len() {
    if bytes[i..i + FRAME_MAGIC.len()] == FRAME_MAGIC
      && let Some(info) = probe_frame_header(&bytes[i..])
      && predicate(&info)
    {
      return true;
    }
    i += 1;
  }
  false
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

  let len = hdr.payload_len.get() as usize;
  if len > MAX_FRAME_BYTE {
    return Err(DriverErr::CorruptRecord(
      "frame payload exceeds limit".into(),
    ));
  }
  let end = WAL_FRAME_HEADER_LEN
    .checked_add(len)
    .ok_or_else(|| DriverErr::CorruptRecord("frame length overflow".into()))?;
  if bytes.len() < end {
    return Ok(FrameStep::NeedMore);
  }
  let payload = &bytes[WAL_FRAME_HEADER_LEN..end];
  let want_payload_crc = hdr.payload_crc.get();
  let got_payload_crc = crc32c(payload);
  if got_payload_crc != want_payload_crc {
    return Err(DriverErr::CorruptRecord(
      format!("frame crc mismatch: expected 0x{want_payload_crc:08x}, got 0x{got_payload_crc:08x}")
        .into(),
    ));
  }
  let wire: Vec<WireRecord> =
    icode::decode(payload).map_err(|e| DriverErr::Codec(e.to_string().into()))?;
  let mut records = Vec::with_capacity(wire.len());
  for item in wire {
    records.push(from_wire_record(item, dedup)?);
  }
  Ok(FrameStep::Ok {
    epoch: hdr.epoch.get(),
    frame_seq,
    hdr_crc: want_hdr_crc,
    records,
    consumed: end,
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
