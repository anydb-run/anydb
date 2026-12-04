//! Cluster-wide replication snapshots used by `CREATE SUBSCRIPTION ... COPY`.
//!
//! `CREATE_REPLICATION_SLOT ... (SNAPSHOT 'export')` writes one
//! `SYS_REPL_SNAPSHOT` row that any worker core can read. A `tablesync` worker
//! that lands on a different core therefore resolves the same `snapshot_ts` and
//! reads an identical snapshot instead of falling back to a core-local value.

use core::str::from_utf8;

use anydb_catalog::repl_snapshot_key;

use crate::{
  error::{Error, Result},
  slot::slot_id,
};

/// Layout version of a persisted snapshot row.
const SNAPSHOT_FORMAT: u8 = 1;

/// What `CREATE_REPLICATION_SLOT` asked the publisher to do with a snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SnapshotAction {
  /// Take a snapshot that later connections import by slot name.
  Use,
  /// Export a new cluster-wide snapshot.
  #[default]
  Export,
  /// Do not take a snapshot.
  Nothing,
}

impl SnapshotAction {
  /// Parses the option value `'use'`, `'export'` or `'nothing'`.
  pub fn parse(value: &str) -> Result<Self> {
    match value {
      "use" => Ok(Self::Use),
      "export" => Ok(Self::Export),
      "nothing" => Ok(Self::Nothing),
      _ => Err(Error::Syntax(format!("unknown SNAPSHOT action {value}"))),
    }
  }

  /// Wire spelling used in diagnostics.
  #[inline]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Use => "use",
      Self::Export => "export",
      Self::Nothing => "nothing",
    }
  }
}

/// Durable snapshot bookkeeping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotRecord {
  /// Exported snapshot name; the slot name by convention.
  pub name: String,
  /// TiKV timestamp the snapshot reads at.
  pub snapshot_ts: u64,
  /// Owner lease that exported the snapshot.
  pub owner_lease: u64,
  /// Expiry in Unix microseconds.
  pub ttl_us: u64,
  /// Creating database.
  pub db_id: u64,
}

impl SnapshotRecord {
  /// Builds an exported snapshot record.
  #[must_use]
  pub fn new(name: &str, snapshot_ts: u64, owner_lease: u64, ttl_us: u64, db_id: u64) -> Self {
    Self {
      name: name.to_owned(),
      snapshot_ts,
      owner_lease,
      ttl_us,
      db_id,
    }
  }

  /// Whether the record is still valid at `now_us`.
  #[inline]
  pub fn is_live(&self, now_us: u64) -> bool {
    self.ttl_us > now_us
  }

  /// Encodes the row value.
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + 8 * 4 + 2 + self.name.len());
    out.push(SNAPSHOT_FORMAT);
    out.extend_from_slice(&self.snapshot_ts.to_be_bytes());
    out.extend_from_slice(&self.owner_lease.to_be_bytes());
    out.extend_from_slice(&self.ttl_us.to_be_bytes());
    out.extend_from_slice(&self.db_id.to_be_bytes());
    let len = u16::try_from(self.name.len()).unwrap_or(u16::MAX);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(&self.name.as_bytes()[..usize::from(len)]);
    out
  }

  /// Decodes a persisted row value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let mut r = Reader::new(raw);
    if r.u8()? != SNAPSHOT_FORMAT {
      return Err(Error::Corrupt("snapshot format"));
    }
    let snapshot_ts = r.u64()?;
    let owner_lease = r.u64()?;
    let ttl_us = r.u64()?;
    let db_id = r.u64()?;
    let len = usize::from(r.u16()?);
    let name = from_utf8(r.take(len)?)
      .map_err(|_| Error::Corrupt("snapshot utf8"))?
      .to_owned();
    if r.remaining() != 0 {
      return Err(Error::Corrupt("snapshot trailing bytes"));
    }
    Ok(Self {
      name,
      snapshot_ts,
      owner_lease,
      ttl_us,
      db_id,
    })
  }
}

/// Catalog key of one exported snapshot.
#[inline]
pub fn snapshot_key(tenant_id: u64, db_id: u64, name: &str) -> Vec<u8> {
  repl_snapshot_key(tenant_id, db_id, slot_id(name))
}

/// Minimal big-endian reader for persisted snapshot rows.
struct Reader<'a> {
  raw: &'a [u8],
  pos: usize,
}

impl<'a> Reader<'a> {
  const fn new(raw: &'a [u8]) -> Self {
    Self { raw, pos: 0 }
  }

  fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self
      .pos
      .checked_add(len)
      .ok_or(Error::Corrupt("snapshot length overflow"))?;
    let chunk = self
      .raw
      .get(self.pos..end)
      .ok_or(Error::Corrupt("snapshot truncated"))?;
    self.pos = end;
    Ok(chunk)
  }

  fn u8(&mut self) -> Result<u8> {
    Ok(self.take(1)?[0])
  }

  fn u16(&mut self) -> Result<u16> {
    let chunk: [u8; 2] = self
      .take(2)?
      .try_into()
      .map_err(|_| Error::Corrupt("snapshot u16"))?;
    Ok(u16::from_be_bytes(chunk))
  }

  fn u64(&mut self) -> Result<u64> {
    let chunk: [u8; 8] = self
      .take(8)?
      .try_into()
      .map_err(|_| Error::Corrupt("snapshot u64"))?;
    Ok(u64::from_be_bytes(chunk))
  }

  const fn remaining(&self) -> usize {
    self.raw.len() - self.pos
  }
}
