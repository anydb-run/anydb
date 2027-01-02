//! Deterministic `AnyFrame v1` + compact varint codec for consensus shard lease commands and snapshots.

use core::mem::size_of;

use anydb_spi_cluster::{DriverErr, DriverResult};
use anyframe::{
  ChecksumAlg, CompAlg, EncAlg, FrameSpec, INCOMPAT_CANONICAL_STRICT, decode_frame, encode_frame,
};
use icode::varint::{decode_var_u32, decode_var_u64, push_var_u32, push_var_u64};
use ihash::{HashMap, HashMapExt};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, little_endian::U64};

const CMD_MAGIC: [u8; 4] = *b"LSC1";
const SNAP_MAGIC: [u8; 4] = *b"LSS1";
const SNAP_FORMAT_VER: u16 = 2;
const MAX_LEASE_SNAP_BYTES: usize = 64 * 1024 * 1024;

const CMD_BEGIN_HANDOFF: u8 = 1;
const CMD_PUBLISH: u8 = 2;
const CMD_RENEW: u8 = 3;
const CMD_REVOKE: u8 = 4;
const CMD_BARRIER: u8 = 5;

const STATE_EMPTY: u8 = 0;
const STATE_PENDING: u8 = 1;
const STATE_SERVICEABLE: u8 = 2;

/// Maximum encoded byte length of any serialized [`LeaseCmd`] frame (`"LSC1"` + tag + 5 `u64` fields).
pub const MAX_LEASE_CMD_BYTES: usize = 45;
const CMD_HDR_BYTES: usize = 5;
const CMD_BEGIN_HANDOFF_BYTES: usize = CMD_HDR_BYTES + 40;
const CMD_PUBLISH_BYTES: usize = CMD_HDR_BYTES + 32;
const CMD_RENEW_BYTES: usize = CMD_HDR_BYTES + 40;
const CMD_REVOKE_BYTES: usize = CMD_HDR_BYTES + 32;
const CMD_BARRIER_BYTES: usize = CMD_HDR_BYTES;

const MIN_SNAP_ENTRY_BYTES: usize = 3;

/// Mutually exclusive per-shard lease lifecycle state stored in [`ShardAuthEntry`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ShardLeaseState {
  /// No pending handoff and no serviceable lease.
  #[default]
  Empty,
  /// Pending handoff awaiting `Publish` after fencing the previous epoch.
  Pending {
    /// Target owner node identifier.
    owner: u64,
    /// Newly fenced epoch reserved for this handoff.
    epoch: u64,
  },
  /// Active published lease metadata tracked by [`super::LeaseStateMachine`].
  Serviceable {
    /// Current owner node identifier.
    owner: u64,
    /// Active fencing epoch.
    epoch: u64,
    /// Monotonic per-epoch lease renewal sequence number.
    seq: u64,
    /// Lease time-to-live in milliseconds.
    ttl_ms: u64,
  },
}

/// Per-shard authoritative consensus state entry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShardAuthEntry {
  /// Highest fenced epoch committed for this shard.
  pub fenced_epoch: u64,
  /// Exclusive current lease lifecycle state (`Empty`, `Pending`, or `Serviceable`).
  pub state: ShardLeaseState,
}

/// Deterministic lease command replicated through consensus.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseCmd {
  /// Fences any prior owner and reserves the next epoch for `owner`.
  BeginHandoff {
    /// Target shard identifier.
    shard: u64,
    /// Candidate owner node identifier.
    owner: u64,
    /// Observed serviceable epoch expected for takeover checks.
    expected_epoch: u64,
    /// Observed serviceable sequence expected for takeover checks.
    expected_gen: u64,
    /// Elapsed milliseconds observed since the current lease became active.
    elapsed_ms: u64,
  },
  /// Publishes a previously fenced handoff as serviceable.
  Publish {
    /// Target shard identifier.
    shard: u64,
    /// Owner node identifier.
    owner: u64,
    /// Fenced epoch returned by `BeginHandoff`.
    epoch: u64,
    /// Lease duration in milliseconds.
    ttl_ms: u64,
  },
  /// Renews an active serviceable lease for one more `ttl_ms` window.
  Renew {
    /// Target shard identifier.
    shard: u64,
    /// Current owner node identifier.
    owner: u64,
    /// Current epoch.
    epoch: u64,
    /// Expected current sequence before increment.
    prev_gen: u64,
    /// Lease duration in milliseconds.
    ttl_ms: u64,
  },
  /// Revokes an active serviceable lease cleanly.
  Revoke {
    /// Target shard identifier.
    shard: u64,
    /// Current owner node identifier.
    owner: u64,
    /// Current epoch.
    epoch: u64,
    /// Expected current sequence.
    seq: u64,
  },
  /// Linearizable read barrier committing at the next log slot.
  Barrier,
}

#[repr(C)]
#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
struct RawBeginHandoff {
  magic: [u8; 4],
  tag: u8,
  shard: U64,
  owner: U64,
  expected_epoch: U64,
  expected_gen: U64,
  elapsed_ms: U64,
}

#[repr(C)]
#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
struct RawPublish {
  magic: [u8; 4],
  tag: u8,
  shard: U64,
  owner: U64,
  epoch: U64,
  ttl_ms: U64,
}

#[repr(C)]
#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
struct RawRenew {
  magic: [u8; 4],
  tag: u8,
  shard: U64,
  owner: U64,
  epoch: U64,
  prev_gen: U64,
  ttl_ms: U64,
}

#[repr(C)]
#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
struct RawRevoke {
  magic: [u8; 4],
  tag: u8,
  shard: U64,
  owner: U64,
  epoch: U64,
  seq: U64,
}

const _: () = {
  assert!(size_of::<RawBeginHandoff>() == CMD_BEGIN_HANDOFF_BYTES);
  assert!(size_of::<RawPublish>() == CMD_PUBLISH_BYTES);
  assert!(size_of::<RawRenew>() == CMD_RENEW_BYTES);
  assert!(size_of::<RawRevoke>() == CMD_REVOKE_BYTES);
};

/// Encodes a [`LeaseCmd`] directly into stack buffer `dst` with zero heap allocations, returning byte length.
pub fn encode_cmd_into(cmd: LeaseCmd, dst: &mut [u8; MAX_LEASE_CMD_BYTES]) -> usize {
  match cmd {
    LeaseCmd::BeginHandoff {
      shard,
      owner,
      expected_epoch,
      expected_gen,
      elapsed_ms,
    } => {
      let raw = RawBeginHandoff {
        magic: CMD_MAGIC,
        tag: CMD_BEGIN_HANDOFF,
        shard: U64::new(shard),
        owner: U64::new(owner),
        expected_epoch: U64::new(expected_epoch),
        expected_gen: U64::new(expected_gen),
        elapsed_ms: U64::new(elapsed_ms),
      };
      dst[..CMD_BEGIN_HANDOFF_BYTES].copy_from_slice(raw.as_bytes());
      CMD_BEGIN_HANDOFF_BYTES
    }
    LeaseCmd::Publish {
      shard,
      owner,
      epoch,
      ttl_ms,
    } => {
      let raw = RawPublish {
        magic: CMD_MAGIC,
        tag: CMD_PUBLISH,
        shard: U64::new(shard),
        owner: U64::new(owner),
        epoch: U64::new(epoch),
        ttl_ms: U64::new(ttl_ms),
      };
      dst[..CMD_PUBLISH_BYTES].copy_from_slice(raw.as_bytes());
      CMD_PUBLISH_BYTES
    }
    LeaseCmd::Renew {
      shard,
      owner,
      epoch,
      prev_gen,
      ttl_ms,
    } => {
      let raw = RawRenew {
        magic: CMD_MAGIC,
        tag: CMD_RENEW,
        shard: U64::new(shard),
        owner: U64::new(owner),
        epoch: U64::new(epoch),
        prev_gen: U64::new(prev_gen),
        ttl_ms: U64::new(ttl_ms),
      };
      dst[..CMD_RENEW_BYTES].copy_from_slice(raw.as_bytes());
      CMD_RENEW_BYTES
    }
    LeaseCmd::Revoke {
      shard,
      owner,
      epoch,
      seq,
    } => {
      let raw = RawRevoke {
        magic: CMD_MAGIC,
        tag: CMD_REVOKE,
        shard: U64::new(shard),
        owner: U64::new(owner),
        epoch: U64::new(epoch),
        seq: U64::new(seq),
      };
      dst[..CMD_REVOKE_BYTES].copy_from_slice(raw.as_bytes());
      CMD_REVOKE_BYTES
    }
    LeaseCmd::Barrier => {
      dst[..4].copy_from_slice(&CMD_MAGIC);
      dst[4] = CMD_BARRIER;
      CMD_BARRIER_BYTES
    }
  }
}

/// Encodes a [`LeaseCmd`] into deterministic fixed-width binary form with a single exact allocation.
pub fn encode_cmd(cmd: LeaseCmd) -> Vec<u8> {
  let mut buf = [0_u8; MAX_LEASE_CMD_BYTES];
  let len = encode_cmd_into(cmd, &mut buf);
  buf[..len].to_vec()
}

/// Decodes a [`LeaseCmd`] from bytes produced by [`encode_cmd_into`] or [`encode_cmd`].
pub fn decode_cmd(raw: &[u8]) -> DriverResult<LeaseCmd> {
  if raw.len() < CMD_HDR_BYTES || raw[..4] != CMD_MAGIC {
    return Err(DriverErr::Internal("corrupt lease cmd magic".into()));
  }
  match raw[4] {
    CMD_BEGIN_HANDOFF => {
      let cmd = RawBeginHandoff::ref_from_bytes(raw)
        .map_err(|_| DriverErr::Internal("corrupt lease cmd length".into()))?;
      Ok(LeaseCmd::BeginHandoff {
        shard: cmd.shard.get(),
        owner: cmd.owner.get(),
        expected_epoch: cmd.expected_epoch.get(),
        expected_gen: cmd.expected_gen.get(),
        elapsed_ms: cmd.elapsed_ms.get(),
      })
    }
    CMD_PUBLISH => {
      let cmd = RawPublish::ref_from_bytes(raw)
        .map_err(|_| DriverErr::Internal("corrupt lease cmd length".into()))?;
      Ok(LeaseCmd::Publish {
        shard: cmd.shard.get(),
        owner: cmd.owner.get(),
        epoch: cmd.epoch.get(),
        ttl_ms: cmd.ttl_ms.get(),
      })
    }
    CMD_RENEW => {
      let cmd = RawRenew::ref_from_bytes(raw)
        .map_err(|_| DriverErr::Internal("corrupt lease cmd length".into()))?;
      Ok(LeaseCmd::Renew {
        shard: cmd.shard.get(),
        owner: cmd.owner.get(),
        epoch: cmd.epoch.get(),
        prev_gen: cmd.prev_gen.get(),
        ttl_ms: cmd.ttl_ms.get(),
      })
    }
    CMD_REVOKE => {
      let cmd = RawRevoke::ref_from_bytes(raw)
        .map_err(|_| DriverErr::Internal("corrupt lease cmd length".into()))?;
      Ok(LeaseCmd::Revoke {
        shard: cmd.shard.get(),
        owner: cmd.owner.get(),
        epoch: cmd.epoch.get(),
        seq: cmd.seq.get(),
      })
    }
    CMD_BARRIER => {
      if raw.len() != CMD_BARRIER_BYTES {
        return Err(DriverErr::Internal("corrupt lease cmd length".into()));
      }
      Ok(LeaseCmd::Barrier)
    }
    _ => Err(DriverErr::Internal("corrupt lease cmd tag".into())),
  }
}

fn write_snapshot_entry(out: &mut Vec<u8>, shard: u64, entry: ShardAuthEntry) {
  push_var_u64(out, shard);
  push_var_u64(out, entry.fenced_epoch);
  match entry.state {
    ShardLeaseState::Empty => {
      out.push(STATE_EMPTY);
    }
    ShardLeaseState::Pending { owner, epoch } => {
      out.push(STATE_PENDING);
      push_var_u64(out, owner);
      push_var_u64(out, epoch);
    }
    ShardLeaseState::Serviceable {
      owner,
      epoch,
      seq,
      ttl_ms,
    } => {
      out.push(STATE_SERVICEABLE);
      push_var_u64(out, owner);
      push_var_u64(out, epoch);
      push_var_u64(out, seq);
      push_var_u64(out, ttl_ms);
    }
  }
}

#[inline]
fn take_var_u64(cursor: &mut &[u8]) -> DriverResult<u64> {
  let (val, used) = decode_var_u64(cursor)
    .map_err(|_| DriverErr::Internal("corrupt lease snapshot length".into()))?;
  *cursor = &cursor[used..];
  Ok(val)
}

#[inline]
fn take_u8(cursor: &mut &[u8]) -> DriverResult<u8> {
  let (&val, rest) = cursor
    .split_first()
    .ok_or_else(|| DriverErr::Internal("corrupt lease snapshot length".into()))?;
  *cursor = rest;
  Ok(val)
}

/// Serializes explicit `(shard, entry)` pairs from a pre-sorted iterator into a canonical
/// `AnyFrame v1`-wrapped compact varint snapshot image (`LSS1`).
pub(super) fn try_encode_snapshot_iter(
  len: usize,
  entries: impl IntoIterator<Item = (u64, ShardAuthEntry)>,
) -> DriverResult<Vec<u8>> {
  let count = u32::try_from(len)
    .map_err(|_| DriverErr::InvalidInput("lease snapshot exceeds u32::MAX entries".into()))?;
  let cap = len.saturating_mul(16).saturating_add(8).min(1024 * 1024);
  let mut body = Vec::with_capacity(cap);
  push_var_u32(&mut body, count);
  for (shard, entry) in entries {
    write_snapshot_entry(&mut body, shard, entry);
  }
  let spec = FrameSpec {
    magic: SNAP_MAGIC,
    format_ver: SNAP_FORMAT_VER,
    checksum_alg: ChecksumAlg::Crc32c,
    comp_alg: CompAlg::Raw,
    enc_alg: EncAlg::None,
    ext_hdr_words: 0,
    compat_flags: 0,
    incompat_flags: INCOMPAT_CANONICAL_STRICT,
  };
  encode_frame(spec, &body)
    .map_err(|err| DriverErr::Internal(format!("lease snapshot frame encode: {err}").into()))
}

/// Serializes explicit `(shard, entry)` pairs into a canonical `AnyFrame v1` compact varint
/// snapshot image, rejecting snapshots whose entry count overflows `u32`.
pub fn try_encode_snapshot_entries(entry_li: &[(u64, ShardAuthEntry)]) -> DriverResult<Vec<u8>> {
  try_encode_snapshot_iter(entry_li.len(), entry_li.iter().copied())
}

/// Serializes the deterministic shard lease map into a canonical `AnyFrame v1` compact varint snapshot image.
pub fn try_encode_snapshot(map: &HashMap<u64, ShardAuthEntry>) -> DriverResult<Vec<u8>> {
  let mut entry_li: Vec<(u64, ShardAuthEntry)> = map.iter().map(|(&k, &v)| (k, v)).collect();
  entry_li.sort_unstable_by_key(|(k, _)| *k);
  try_encode_snapshot_entries(&entry_li)
}

/// Streams and validates every `(shard, entry)` pair from an `AnyFrame v1` compact varint snapshot
/// image without building an intermediate map.
pub fn decode_snapshot_each(
  raw: &[u8],
  mut on_entry: impl FnMut(u64, ShardAuthEntry) -> DriverResult<()>,
) -> DriverResult<usize> {
  let frame = decode_frame(
    raw,
    Some(SNAP_MAGIC),
    INCOMPAT_CANONICAL_STRICT,
    MAX_LEASE_SNAP_BYTES,
  )
  .map_err(|err| DriverErr::Internal(format!("corrupt lease snapshot frame: {err}").into()))?;
  if frame.hdr.format_ver != SNAP_FORMAT_VER {
    return Err(DriverErr::Internal("corrupt lease snapshot version".into()));
  }
  let mut cursor = frame.payload;
  let (count_u32, used) = decode_var_u32(cursor)
    .map_err(|_| DriverErr::Internal("corrupt lease snapshot length".into()))?;
  cursor = &cursor[used..];
  let count = count_u32 as usize;
  if count > cursor.len() / MIN_SNAP_ENTRY_BYTES {
    return Err(DriverErr::Internal("corrupt lease snapshot length".into()));
  }

  for _ in 0..count {
    let shard = take_var_u64(&mut cursor)?;
    let fenced_epoch = take_var_u64(&mut cursor)?;
    let tag = take_u8(&mut cursor)?;
    let state = match tag {
      STATE_EMPTY => ShardLeaseState::Empty,
      STATE_PENDING => {
        let owner = take_var_u64(&mut cursor)?;
        let epoch = take_var_u64(&mut cursor)?;
        if epoch == 0 || epoch != fenced_epoch {
          return Err(DriverErr::Internal(
            "corrupt lease snapshot: inconsistent pending epoch".into(),
          ));
        }
        ShardLeaseState::Pending { owner, epoch }
      }
      STATE_SERVICEABLE => {
        let owner = take_var_u64(&mut cursor)?;
        let epoch = take_var_u64(&mut cursor)?;
        let seq = take_var_u64(&mut cursor)?;
        let ttl_ms = take_var_u64(&mut cursor)?;
        if epoch == 0 || epoch != fenced_epoch || seq == 0 || ttl_ms == 0 {
          return Err(DriverErr::Internal(
            "corrupt lease snapshot: inconsistent serviceable lease".into(),
          ));
        }
        ShardLeaseState::Serviceable {
          owner,
          epoch,
          seq,
          ttl_ms,
        }
      }
      _ => {
        return Err(DriverErr::Internal(
          "corrupt lease snapshot: invalid state tag".into(),
        ));
      }
    };
    on_entry(
      shard,
      ShardAuthEntry {
        fenced_epoch,
        state,
      },
    )?;
  }
  if !cursor.is_empty() {
    return Err(DriverErr::Internal("corrupt lease snapshot length".into()));
  }
  Ok(count)
}

/// Decodes and validates a snapshot image produced by [`try_encode_snapshot`].
pub fn decode_snapshot(raw: &[u8]) -> DriverResult<HashMap<u64, ShardAuthEntry>> {
  let mut map = HashMap::new();
  let _count = decode_snapshot_each(raw, |shard, entry| {
    if map.is_empty() {
      map.reserve(16);
    }
    if map.insert(shard, entry).is_some() {
      return Err(DriverErr::Internal(
        "corrupt lease snapshot: duplicate shard".into(),
      ));
    }
    Ok(())
  })?;
  Ok(map)
}
