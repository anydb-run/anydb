//! Epoch-tagged, chained 64-byte `zerocopy` CRC32C binary codec for `quepaxa_io::PersistRecord` batches.

mod wire;

use core::mem::size_of;

use crc32c_simd::crc32c;
use quepaxa_io::PersistRecord;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  little_endian::{U16, U32, U64},
};

pub use self::wire::{WireProposal, WireValueKey};
use self::wire::{WireRecord, WireRecordRef, borrow_record, from_wire_record};
pub(crate) use self::wire::{
  WireVoterConfig, from_wire_proposal, from_wire_voter_cfg, to_wire_proposal, to_wire_voter_cfg,
};
use crate::error::{DriverErr, DriverResult};

/// Magic prefix identifying a witness durable log frame.
const FRAME_MAGIC: [u8; 4] = *b"QPXW";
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

const _: () = assert!(size_of::<WalFrameHeader>() == WAL_FRAME_HEADER_LEN);

/// Encodes a batch of [`PersistRecord`] entries with a chained 64-byte [`WalFrameHeader`], returning `(bytes, hdr_crc)`.
pub fn encode_wal_frame(
  spec: FrameSpec,
  records: &[PersistRecord],
) -> DriverResult<(Vec<u8>, u32)> {
  let wire: Vec<WireRecordRef<'_>> = records.iter().map(borrow_record).collect();
  let payload = icode::encode(&wire);
  if payload.len() > MAX_FRAME_BYTE {
    return Err(DriverErr::Codec(
      "witness frame exceeds 64 MiB limit".into(),
    ));
  }
  let payload_len = payload.len() as u32;
  let payload_crc = crc32c(&payload);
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
  out.extend_from_slice(&payload);
  Ok((out, hdr_crc))
}

/// Encodes one epoch-tagged CRC32C-framed batch of [`PersistRecord`] entries with default zero identity and chain root.
pub fn encode_frame(epoch: u64, records: &[PersistRecord]) -> DriverResult<Vec<u8>> {
  let (bytes, _) = encode_wal_frame(
    FrameSpec {
      epoch,
      ..FrameSpec::default()
    },
    records,
  )?;
  Ok(bytes)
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
  pub(crate) require_checkpoint: bool,
  pub(crate) allow_checkpoint: bool,
}

pub(crate) fn try_decode_wal_frame(bytes: &[u8], expect: FrameExpect) -> DriverResult<FrameStep> {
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
  let is_ckpt = (hdr.flags & FLAG_CHECKPOINT) != 0;
  if expect.require_checkpoint && !is_ckpt {
    return Err(DriverErr::CorruptRecord(
      "expected checkpoint frame flag".into(),
    ));
  }
  if !expect.allow_checkpoint && is_ckpt {
    return Err(DriverErr::CorruptRecord(
      "unexpected checkpoint frame in wal stream".into(),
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

  let hdr_cluster = hdr.cluster_id.get();
  if (expect.identity.cluster_id != 0 || hdr_cluster != 0)
    && hdr_cluster != expect.identity.cluster_id
  {
    return Err(DriverErr::CorruptRecord(
      "wal cluster_id identity mismatch".into(),
    ));
  }
  let hdr_replica = hdr.replica_id.get();
  if (expect.identity.replica_id != 0 || hdr_replica != 0)
    && hdr_replica != expect.identity.replica_id
  {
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
    records.push(from_wire_record(item)?);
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
  match try_decode_wal_frame(
    bytes,
    FrameExpect {
      identity: expected_id,
      frame_seq: 0,
      parent_crc: 0,
      require_checkpoint: false,
      allow_checkpoint: true,
    },
  )? {
    FrameStep::NeedMore | FrameStep::ZeroTail => Err(DriverErr::CorruptRecord(
      "truncated checkpoint frame".into(),
    )),
    FrameStep::Ok {
      epoch,
      records,
      consumed,
      ..
    } => {
      if consumed != bytes.len() {
        return Err(DriverErr::CorruptRecord(
          "unexpected trailing bytes in checkpoint".into(),
        ));
      }
      Ok((epoch, records))
    }
  }
}

/// Strictly decodes a single checkpoint frame with default identity, rejecting trailing bytes or truncation.
pub fn decode_checkpoint(bytes: &[u8]) -> DriverResult<(u64, Vec<PersistRecord>)> {
  decode_checkpoint_with(bytes, WalIdentity::default())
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
  let mut off = 0_usize;
  let mut out = Vec::new();
  let mut next_seq = 0_u64;
  let mut tail_crc = 0_u32;
  let mut saw_zero_tail = false;
  while off < bytes.len() {
    match try_decode_wal_frame(
      &bytes[off..],
      FrameExpect {
        identity: expected_id,
        frame_seq: next_seq,
        parent_crc: tail_crc,
        require_checkpoint: false,
        allow_checkpoint: false,
      },
    )? {
      FrameStep::NeedMore => {
        if bytes[off..].iter().all(|&b| b == 0) {
          saw_zero_tail = true;
        }
        break;
      }
      FrameStep::ZeroTail => {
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
        if epoch >= min_epoch {
          out.extend(records);
        }
        off += consumed;
        next_seq = frame_seq.saturating_add(1);
        tail_crc = hdr_crc;
      }
    }
  }
  Ok(DecodedWalStream {
    records: out,
    valid_len: off,
    next_seq,
    tail_crc,
    saw_zero_tail,
  })
}

/// Replays WAL frames with `epoch >= min_epoch`, returning `(records, valid_byte_len)`.
///
/// A torn partial final frame or pre-allocated zero tail at EOF stops cleanly without error,
/// while any mid-stream magic/version/CRC/chain mismatch fails explicitly.
pub fn decode_wal_stream(
  bytes: &[u8],
  min_epoch: u64,
) -> DriverResult<(Vec<PersistRecord>, usize)> {
  let decoded = decode_wal_stream_with(bytes, min_epoch, WalIdentity::default())?;
  Ok((decoded.records, decoded.valid_len))
}
