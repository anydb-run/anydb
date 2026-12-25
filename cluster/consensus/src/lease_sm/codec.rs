//! Deterministic binary codec for consensus-replicated shard lease commands and snapshots.

use anydb_spi_cluster::{DriverErr, DriverResult};
use icode::{Decode, Encode};
use ihash::{HashMap, HashMapExt};

const CMD_MAGIC: [u8; 2] = *b"LC";
const SNAP_MAGIC: [u8; 2] = *b"LS";

/// Pending handoff record awaiting `Publish` after fencing the previous epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Encode, Decode)]
pub struct PendingHandoff {
  /// Target owner node identifier.
  pub owner: u64,
  /// Newly fenced epoch reserved for this handoff.
  pub epoch: u64,
}

/// Active published lease metadata tracked by [`super::LeaseStateMachine`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Encode, Decode)]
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
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Encode, Decode)]
pub struct ShardAuthEntry {
  /// Highest fenced epoch committed for this shard.
  pub fenced_epoch: u64,
  /// Pending handoff not yet published, if any.
  pub pending: Option<PendingHandoff>,
  /// Currently serviceable lease, if published and not revoked.
  pub serviceable: Option<ServiceableLease>,
}

/// Deterministic lease command replicated through consensus.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Encode, Decode)]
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

/// Encodes a [`LeaseCmd`] into deterministic binary form.
pub fn encode_cmd(cmd: LeaseCmd) -> Vec<u8> {
  let body = icode::encode(&cmd);
  let mut out = Vec::with_capacity(CMD_MAGIC.len() + body.len());
  out.extend_from_slice(&CMD_MAGIC);
  out.extend_from_slice(&body);
  out
}

/// Decodes a [`LeaseCmd`] from bytes produced by [`encode_cmd`].
pub fn decode_cmd(raw: &[u8]) -> DriverResult<LeaseCmd> {
  if raw.len() < 3 || raw[..2] != CMD_MAGIC {
    return Err(DriverErr::Internal("corrupt lease cmd magic".into()));
  }
  icode::decode(&raw[2..]).map_err(|_| DriverErr::Internal("corrupt lease cmd payload".into()))
}

/// Serializes explicit `(shard, entry)` pairs into a canonical snapshot image.
pub fn encode_snapshot_entries(entry_li: &[(u64, ShardAuthEntry)]) -> Vec<u8> {
  let body = icode::encode(&entry_li);
  let mut out = Vec::with_capacity(SNAP_MAGIC.len() + body.len());
  out.extend_from_slice(&SNAP_MAGIC);
  out.extend_from_slice(&body);
  out
}

/// Serializes the deterministic shard lease map into a canonical snapshot image.
pub fn encode_snapshot(map: &HashMap<u64, ShardAuthEntry>) -> Vec<u8> {
  let mut entry_li: Vec<(u64, ShardAuthEntry)> = map.iter().map(|(&k, &v)| (k, v)).collect();
  entry_li.sort_by_key(|(k, _)| *k);
  encode_snapshot_entries(&entry_li)
}

/// Decodes and validates a snapshot image produced by [`encode_snapshot`].
pub fn decode_snapshot(raw: &[u8]) -> DriverResult<HashMap<u64, ShardAuthEntry>> {
  if raw.len() < 3 || raw[..2] != SNAP_MAGIC {
    return Err(DriverErr::Internal("corrupt lease snapshot magic".into()));
  }
  let entry_li: Vec<(u64, ShardAuthEntry)> = icode::decode(&raw[2..])
    .map_err(|_| DriverErr::Internal("corrupt lease snapshot payload".into()))?;
  let mut map = HashMap::with_capacity(entry_li.len().min(4096));
  for (shard, entry) in entry_li {
    if entry.pending.is_some() && entry.serviceable.is_some() {
      return Err(DriverErr::Internal(
        "corrupt lease snapshot: pending and serviceable both set".into(),
      ));
    }
    if let Some(p) = entry.pending
      && (p.epoch == 0 || p.epoch > entry.fenced_epoch)
    {
      return Err(DriverErr::Internal(
        "corrupt lease snapshot: inconsistent pending epoch".into(),
      ));
    }
    if let Some(s) = entry.serviceable
      && (s.epoch == 0 || s.epoch > entry.fenced_epoch || s.seq == 0 || s.ttl_ms == 0)
    {
      return Err(DriverErr::Internal(
        "corrupt lease snapshot: inconsistent serviceable lease".into(),
      ));
    }
    if map.insert(shard, entry).is_some() {
      return Err(DriverErr::Internal(
        "corrupt lease snapshot: duplicate shard".into(),
      ));
    }
  }
  Ok(map)
}
