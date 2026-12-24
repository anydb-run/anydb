//! Deterministic binary codec for consensus-replicated shard lease commands and snapshots.

use anydb_spi_cluster::{DriverErr, DriverResult};
use ihash::{HashMap, HashMapExt};

const CMD_MAGIC: [u8; 2] = *b"LC";
const SNAP_MAGIC: [u8; 2] = *b"LS";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PendingHandoff {
  pub(crate) owner: u64,
  pub(crate) epoch: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ServiceableLease {
  pub(crate) owner: u64,
  pub(crate) epoch: u64,
  pub(crate) expire_ms: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ShardAuthEntry {
  pub(crate) fenced_epoch: u64,
  pub(crate) pending: Option<PendingHandoff>,
  pub(crate) serviceable: Option<ServiceableLease>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LeaseCmd {
  BeginHandoff {
    shard: u64,
    owner: u64,
    now_ms: u64,
  },
  Publish {
    shard: u64,
    owner: u64,
    epoch: u64,
    expire_ms: u64,
  },
  Renew {
    shard: u64,
    owner: u64,
    epoch: u64,
    prev_expire_ms: u64,
    now_ms: u64,
    next_expire_ms: u64,
  },
  Revoke {
    shard: u64,
    owner: u64,
    epoch: u64,
    expire_ms: u64,
  },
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

pub(crate) fn encode_cmd(cmd: LeaseCmd) -> Vec<u8> {
  let mut out = Vec::with_capacity(51);
  out.extend_from_slice(&CMD_MAGIC);
  match cmd {
    LeaseCmd::BeginHandoff {
      shard,
      owner,
      now_ms,
    } => {
      out.push(1);
      out.extend_from_slice(&shard.to_le_bytes());
      out.extend_from_slice(&owner.to_le_bytes());
      out.extend_from_slice(&now_ms.to_le_bytes());
    }
    LeaseCmd::Publish {
      shard,
      owner,
      epoch,
      expire_ms,
    } => {
      out.push(2);
      out.extend_from_slice(&shard.to_le_bytes());
      out.extend_from_slice(&owner.to_le_bytes());
      out.extend_from_slice(&epoch.to_le_bytes());
      out.extend_from_slice(&expire_ms.to_le_bytes());
    }
    LeaseCmd::Renew {
      shard,
      owner,
      epoch,
      prev_expire_ms,
      now_ms,
      next_expire_ms,
    } => {
      out.push(3);
      out.extend_from_slice(&shard.to_le_bytes());
      out.extend_from_slice(&owner.to_le_bytes());
      out.extend_from_slice(&epoch.to_le_bytes());
      out.extend_from_slice(&prev_expire_ms.to_le_bytes());
      out.extend_from_slice(&now_ms.to_le_bytes());
      out.extend_from_slice(&next_expire_ms.to_le_bytes());
    }
    LeaseCmd::Revoke {
      shard,
      owner,
      epoch,
      expire_ms,
    } => {
      out.push(4);
      out.extend_from_slice(&shard.to_le_bytes());
      out.extend_from_slice(&owner.to_le_bytes());
      out.extend_from_slice(&epoch.to_le_bytes());
      out.extend_from_slice(&expire_ms.to_le_bytes());
    }
    LeaseCmd::Barrier => {
      out.push(5);
    }
  }
  out
}

pub(crate) fn decode_cmd(raw: &[u8]) -> DriverResult<LeaseCmd> {
  if raw.len() < 3 || raw[..2] != CMD_MAGIC {
    return Err(DriverErr::Internal("corrupt lease cmd magic".into()));
  }
  let mut cur = &raw[2..];
  let tag = take_u8(&mut cur)?;
  let cmd = match tag {
    1 => LeaseCmd::BeginHandoff {
      shard: take_u64(&mut cur)?,
      owner: take_u64(&mut cur)?,
      now_ms: take_u64(&mut cur)?,
    },
    2 => LeaseCmd::Publish {
      shard: take_u64(&mut cur)?,
      owner: take_u64(&mut cur)?,
      epoch: take_u64(&mut cur)?,
      expire_ms: take_u64(&mut cur)?,
    },
    3 => LeaseCmd::Renew {
      shard: take_u64(&mut cur)?,
      owner: take_u64(&mut cur)?,
      epoch: take_u64(&mut cur)?,
      prev_expire_ms: take_u64(&mut cur)?,
      now_ms: take_u64(&mut cur)?,
      next_expire_ms: take_u64(&mut cur)?,
    },
    4 => LeaseCmd::Revoke {
      shard: take_u64(&mut cur)?,
      owner: take_u64(&mut cur)?,
      epoch: take_u64(&mut cur)?,
      expire_ms: take_u64(&mut cur)?,
    },
    5 => LeaseCmd::Barrier,
    _ => return Err(DriverErr::Internal("unknown lease cmd tag".into())),
  };
  if !cur.is_empty() {
    return Err(DriverErr::Internal("corrupt lease cmd trailing bytes".into()));
  }
  Ok(cmd)
}

pub(crate) fn encode_snapshot(map: &HashMap<u64, ShardAuthEntry>) -> Vec<u8> {
  let mut entries: Vec<(u64, ShardAuthEntry)> = map.iter().map(|(&k, &v)| (k, v)).collect();
  entries.sort_by_key(|(k, _)| *k);
  let mut out = Vec::with_capacity(10 + entries.len() * 58);
  out.extend_from_slice(&SNAP_MAGIC);
  out.extend_from_slice(&(entries.len() as u64).to_le_bytes());
  for (shard, entry) in entries {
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
        out.extend_from_slice(&s.expire_ms.to_le_bytes());
      }
      None => out.push(0),
    }
  }
  out
}

pub(crate) fn decode_snapshot(raw: &[u8]) -> DriverResult<HashMap<u64, ShardAuthEntry>> {
  if raw.len() < 10 || raw[..2] != SNAP_MAGIC {
    return Err(DriverErr::Internal("corrupt lease snapshot magic".into()));
  }
  let mut cur = &raw[2..];
  let cnt = take_u64(&mut cur)? as usize;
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
        expire_ms: take_u64(&mut cur)?,
      }),
      _ => {
        return Err(DriverErr::Internal(
          "corrupt lease snapshot serviceable tag".into(),
        ));
      }
    };
    map.insert(
      shard,
      ShardAuthEntry {
        fenced_epoch,
        pending,
        serviceable,
      },
    );
  }
  if !cur.is_empty() {
    return Err(DriverErr::Internal(
      "corrupt lease snapshot trailing bytes".into(),
    ));
  }
  Ok(map)
}
