//! Deterministic binary codec for consensus-replicated shard lease commands and snapshots.

use anydb_spi_cluster::{DriverErr, DriverResult};
use ihash::{HashMap, HashMapExt};

const CMD_MAGIC: [u8; 2] = *b"LC";
const SNAP_MAGIC: [u8; 2] = *b"LS";

/// Pending handoff record awaiting `Publish` after fencing the previous epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PendingHandoff {
  /// Target owner node identifier.
  pub owner: u64,
  /// Newly fenced epoch reserved for this handoff.
  pub epoch: u64,
}

/// Active published lease metadata tracked by [`super::LeaseStateMachine`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServiceableLease {
  /// Current owner node identifier.
  pub owner: u64,
  /// Active fencing epoch.
  pub epoch: u64,
  /// Monotonic per-epoch lease renewal sequence number.
  pub seq: u64,
  /// Lease time-to-live in milliseconds.
  pub ttl_ms: u64,
}

/// Per-shard authoritative consensus state entry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShardAuthEntry {
  /// Highest fenced epoch committed for this shard.
  pub fenced_epoch: u64,
  /// Pending handoff not yet published, if any.
  pub pending: Option<PendingHandoff>,
  /// Currently serviceable lease, if published and not revoked.
  pub serviceable: Option<ServiceableLease>,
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

fn take_u8(cur: &mut &[u8]) -> DriverResult<u8> {
  let (&first, rest) = cur
    .split_first()
    .ok_or_else(|| DriverErr::Internal("corrupt lease payload: truncated u8".into()))?;
  *cur = rest;
  Ok(first)
}

fn take_u64(cur: &mut &[u8]) -> DriverResult<u64> {
  if cur.len() < 8 {
    return Err(DriverErr::Internal("corrupt lease payload: truncated u64".into()));
  }
  let (head, rest) = cur.split_at(8);
  *cur = rest;
  Ok(u64::from_le_bytes([
    head[0], head[1], head[2], head[3], head[4], head[5], head[6], head[7],
  ]))
}

/// Encodes a [`LeaseCmd`] into deterministic binary form.
pub fn encode_cmd(cmd: LeaseCmd) -> Vec<u8> {
  let mut out = Vec::with_capacity(43);
  out.extend_from_slice(&CMD_MAGIC);
  match cmd {
    LeaseCmd::BeginHandoff {
      shard,
      owner,
      expected_epoch,
      expected_gen,
      elapsed_ms,
    } => {
      out.push(1);
      out.extend_from_slice(&shard.to_le_bytes());
      out.extend_from_slice(&owner.to_le_bytes());
      out.extend_from_slice(&expected_epoch.to_le_bytes());
      out.extend_from_slice(&expected_gen.to_le_bytes());
      out.extend_from_slice(&elapsed_ms.to_le_bytes());
    }
    LeaseCmd::Publish {
      shard,
      owner,
      epoch,
      ttl_ms,
    } => {
      out.push(2);
      out.extend_from_slice(&shard.to_le_bytes());
      out.extend_from_slice(&owner.to_le_bytes());
      out.extend_from_slice(&epoch.to_le_bytes());
      out.extend_from_slice(&ttl_ms.to_le_bytes());
    }
    LeaseCmd::Renew {
      shard,
      owner,
      epoch,
      prev_gen,
      ttl_ms,
    } => {
      out.push(3);
      out.extend_from_slice(&shard.to_le_bytes());
      out.extend_from_slice(&owner.to_le_bytes());
      out.extend_from_slice(&epoch.to_le_bytes());
      out.extend_from_slice(&prev_gen.to_le_bytes());
      out.extend_from_slice(&ttl_ms.to_le_bytes());
    }
    LeaseCmd::Revoke {
      shard,
      owner,
      epoch,
      seq,
    } => {
      out.push(4);
      out.extend_from_slice(&shard.to_le_bytes());
      out.extend_from_slice(&owner.to_le_bytes());
      out.extend_from_slice(&epoch.to_le_bytes());
      out.extend_from_slice(&seq.to_le_bytes());
    }
    LeaseCmd::Barrier => {
      out.push(5);
    }
  }
  out
}

/// Decodes a [`LeaseCmd`] from bytes produced by [`encode_cmd`].
pub fn decode_cmd(raw: &[u8]) -> DriverResult<LeaseCmd> {
  if raw.len() < 3 || raw[..2] != CMD_MAGIC {
    return Err(DriverErr::Internal("corrupt lease cmd magic".into()));
  }
  let mut cur = &raw[2..];
  let tag = take_u8(&mut cur)?;
  let cmd = match tag {
    1 => LeaseCmd::BeginHandoff {
      shard: take_u64(&mut cur)?,
      owner: take_u64(&mut cur)?,
      expected_epoch: take_u64(&mut cur)?,
      expected_gen: take_u64(&mut cur)?,
      elapsed_ms: take_u64(&mut cur)?,
    },
    2 => LeaseCmd::Publish {
      shard: take_u64(&mut cur)?,
      owner: take_u64(&mut cur)?,
      epoch: take_u64(&mut cur)?,
      ttl_ms: take_u64(&mut cur)?,
    },
    3 => LeaseCmd::Renew {
      shard: take_u64(&mut cur)?,
      owner: take_u64(&mut cur)?,
      epoch: take_u64(&mut cur)?,
      prev_gen: take_u64(&mut cur)?,
      ttl_ms: take_u64(&mut cur)?,
    },
    4 => LeaseCmd::Revoke {
      shard: take_u64(&mut cur)?,
      owner: take_u64(&mut cur)?,
      epoch: take_u64(&mut cur)?,
      seq: take_u64(&mut cur)?,
    },
    5 => LeaseCmd::Barrier,
    _ => return Err(DriverErr::Internal("unknown lease cmd tag".into())),
  };
  if !cur.is_empty() {
    return Err(DriverErr::Internal("corrupt lease cmd trailing bytes".into()));
  }
  Ok(cmd)
}

/// Serializes the deterministic shard lease map into a canonical snapshot image.
pub fn encode_snapshot(map: &HashMap<u64, ShardAuthEntry>) -> Vec<u8> {
  let mut entry_li: Vec<(u64, ShardAuthEntry)> = map.iter().map(|(&k, &v)| (k, v)).collect();
  entry_li.sort_by_key(|(k, _)| *k);
  let mut out = Vec::with_capacity(10 + entry_li.len() * 66);
  out.extend_from_slice(&SNAP_MAGIC);
  out.extend_from_slice(&(entry_li.len() as u64).to_le_bytes());
  for (shard, entry) in entry_li {
    out.extend_from_slice(&shard.to_le_bytes());
    out.extend_from_slice(&entry.fenced_epoch.to_le_bytes());
    match entry.pending {
      Some(p) => {
        out.push(1);
        out.extend_from_slice(&p.owner.to_le_bytes());
        out.extend_from_slice(&p.epoch.to_le_bytes());
      }
      None => out.push(0),
    }
    match entry.serviceable {
      Some(s) => {
        out.push(1);
        out.extend_from_slice(&s.owner.to_le_bytes());
        out.extend_from_slice(&s.epoch.to_le_bytes());
        out.extend_from_slice(&s.seq.to_le_bytes());
        out.extend_from_slice(&s.ttl_ms.to_le_bytes());
      }
      None => out.push(0),
    }
  }
  out
}

/// Decodes and validates a snapshot image produced by [`encode_snapshot`].
pub fn decode_snapshot(raw: &[u8]) -> DriverResult<HashMap<u64, ShardAuthEntry>> {
  if raw.len() < 10 || raw[..2] != SNAP_MAGIC {
    return Err(DriverErr::Internal("corrupt lease snapshot magic".into()));
  }
  let mut cur = &raw[2..];
  let cnt = take_u64(&mut cur)? as usize;
  if cnt > cur.len() / 18 {
    return Err(DriverErr::Internal("corrupt lease snapshot entry count".into()));
  }
  let mut map = HashMap::with_capacity(cnt.min(4096));
  for _ in 0..cnt {
    let shard = take_u64(&mut cur)?;
    let fenced_epoch = take_u64(&mut cur)?;
    let pending = match take_u8(&mut cur)? {
      0 => None,
      1 => Some(PendingHandoff {
        owner: take_u64(&mut cur)?,
        epoch: take_u64(&mut cur)?,
      }),
      _ => return Err(DriverErr::Internal("corrupt lease snapshot pending tag".into())),
    };
    let serviceable = match take_u8(&mut cur)? {
      0 => None,
      1 => Some(ServiceableLease {
        owner: take_u64(&mut cur)?,
        epoch: take_u64(&mut cur)?,
        seq: take_u64(&mut cur)?,
        ttl_ms: take_u64(&mut cur)?,
      }),
      _ => {
        return Err(DriverErr::Internal(
          "corrupt lease snapshot serviceable tag".into(),
        ));
      }
    };
    if pending.is_some() && serviceable.is_some() {
      return Err(DriverErr::Internal(
        "corrupt lease snapshot: pending and serviceable both set".into(),
      ));
    }
    if let Some(p) = pending
      && (p.epoch == 0 || p.epoch > fenced_epoch)
    {
      return Err(DriverErr::Internal(
        "corrupt lease snapshot: inconsistent pending epoch".into(),
      ));
    }
    if let Some(s) = serviceable
      && (s.epoch == 0 || s.epoch > fenced_epoch || s.seq == 0 || s.ttl_ms == 0)
    {
      return Err(DriverErr::Internal(
        "corrupt lease snapshot: inconsistent serviceable lease".into(),
      ));
    }
    if map
      .insert(
        shard,
        ShardAuthEntry {
          fenced_epoch,
          pending,
          serviceable,
        },
      )
      .is_some()
    {
      return Err(DriverErr::Internal(
        "corrupt lease snapshot: duplicate shard".into(),
      ));
    }
  }
  if !cur.is_empty() {
    return Err(DriverErr::Internal(
      "corrupt lease snapshot trailing bytes".into(),
    ));
  }
  Ok(map)
}
