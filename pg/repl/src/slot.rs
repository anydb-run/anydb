//! Cluster-wide outbound replication slot state and lease fencing.
//!
//! A slot row lives in `SYS_REPL_SLOT` under
//! `repl_slot_key(tenant, database, slot_id)`. Every `StandbyStatusUpdate`
//! rewrites `(confirmed_flush_lsn, confirmed_commit_ts, lease epoch)`, and a new
//! worker may only publish after it bumps the epoch. An older worker whose
//! socket survived a `SO_REUSEPORT` rebalance therefore fails the fence instead
//! of racing the new owner.

use core::str::from_utf8;

use anydb_base::EngineKind;
use anydb_catalog::repl_slot_key;
use ihash::hash64;

use crate::{
  error::{Error, Result},
  lsn::{LsnTsoCodec, lsn_text},
};

/// Layout version of a persisted slot row.
const SLOT_FORMAT: u8 = 1;

/// Fixed prefix before the variable-length slot name and plugin.
const SLOT_FIXED_LEN: usize = 1 + 8 * 8 + 2 + 2 + 1;

/// Durable state of one logical replication slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotState {
  /// Slot name, stable across reconnects.
  pub name: String,
  /// Output plugin negotiated by `CREATE_REPLICATION_SLOT`.
  pub plugin: String,
  /// Stable 64-bit slot identity used by the catalog key.
  pub slot_id: u64,
  /// Monotonic lease epoch; every acquisition increments it.
  pub lease_epoch: u64,
  /// Current lease owner, zero when released.
  pub lease_owner: u64,
  /// Wall-clock expiry of the current lease in Unix microseconds.
  pub lease_until_us: u64,
  /// Last LSN acknowledged by the subscriber.
  pub confirmed_flush_lsn: u64,
  /// Commit timestamp encoded by `confirmed_flush_lsn`.
  pub confirmed_commit_ts: u64,
  /// Oldest WAL position still needed; equals the creation point here.
  pub restart_lsn: u64,
  /// Snapshot timestamp exported for the initial `COPY`.
  pub snapshot_ts: u64,
  /// Whether two-phase commit messages were negotiated.
  pub two_phase: bool,
  /// Whether the slot survives failover (always true in this cluster store).
  pub failover: bool,
  /// Whether the slot is temporary; temporary slots are still durable so a
  /// `SO_REUSEPORT` hand-off cannot lose the position mid-sync.
  pub temporary: bool,
}

impl SlotState {
  /// Builds a new slot at `consistent_point`.
  #[must_use]
  pub fn new(name: &str, plugin: &str, consistent_point: u64) -> Self {
    let commit_ts = LsnTsoCodec::lsn_to_commit_ts(consistent_point).unwrap_or(0);
    Self {
      name: name.to_owned(),
      plugin: plugin.to_owned(),
      slot_id: slot_id(name),
      lease_epoch: 0,
      lease_owner: 0,
      lease_until_us: 0,
      confirmed_flush_lsn: consistent_point,
      confirmed_commit_ts: commit_ts,
      restart_lsn: consistent_point,
      snapshot_ts: 0,
      two_phase: false,
      failover: false,
      temporary: false,
    }
  }

  /// Acquires the slot lease, bumping the fencing epoch.
  ///
  /// A live lease held by a different owner is rejected; the same owner simply
  /// bumps the epoch, which fences every stream that predates this connection.
  pub fn acquire(&mut self, owner: u64, now_us: u64, ttl_us: u64) -> Result<()> {
    if self.lease_owner != 0 && self.lease_owner != owner && self.lease_until_us > now_us {
      return Err(Error::SlotInUse(self.name.clone()));
    }
    self.lease_epoch = self.lease_epoch.saturating_add(1);
    self.lease_owner = owner;
    self.lease_until_us = now_us.saturating_add(ttl_us);
    Ok(())
  }

  /// Extends the lease of the current owner.
  pub fn renew(&mut self, epoch: u64, now_us: u64, ttl_us: u64) -> Result<()> {
    self.check_epoch(epoch)?;
    self.lease_until_us = now_us.saturating_add(ttl_us);
    Ok(())
  }

  /// Rejects a stream whose epoch has been superseded.
  pub fn check_epoch(&self, epoch: u64) -> Result<()> {
    if self.lease_epoch != epoch {
      return Err(Error::LeaseFenced(
        self.name.clone(),
        epoch,
        self.lease_epoch,
      ));
    }
    Ok(())
  }

  /// Releases the lease without discarding the confirmed position.
  pub fn release(&mut self) {
    self.lease_owner = 0;
    self.lease_until_us = 0;
  }

  /// Whether a live lease exists at `now_us`.
  #[inline]
  pub fn is_live(&self, now_us: u64) -> bool {
    self.lease_owner != 0 && self.lease_until_us > now_us
  }

  /// Records a subscriber acknowledgement.
  ///
  /// `flush_lsn` must not move backwards; the larger of the old and new value
  /// wins so a duplicated or reordered status frame is harmless.
  pub fn acknowledge(&mut self, flush_lsn: u64) -> Result<()> {
    if flush_lsn < self.confirmed_flush_lsn {
      return Ok(());
    }
    let commit_ts = LsnTsoCodec::lsn_to_commit_ts(flush_lsn)?;
    self.confirmed_flush_lsn = flush_lsn;
    self.confirmed_commit_ts = self.confirmed_commit_ts.max(commit_ts);
    Ok(())
  }

  /// Confirmed flush position rendered in PostgreSQL `pg_lsn` form.
  pub fn confirmed_text(&self) -> String {
    lsn_text(self.confirmed_flush_lsn)
  }

  /// Encodes the row value.
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(SLOT_FIXED_LEN + self.name.len() + self.plugin.len());
    out.push(SLOT_FORMAT);
    for value in [
      self.slot_id,
      self.lease_epoch,
      self.lease_owner,
      self.lease_until_us,
      self.confirmed_flush_lsn,
      self.confirmed_commit_ts,
      self.restart_lsn,
      self.snapshot_ts,
    ] {
      out.extend_from_slice(&value.to_be_bytes());
    }
    push_str(&mut out, &self.name);
    push_str(&mut out, &self.plugin);
    let flag =
      u8::from(self.two_phase) | (u8::from(self.failover) << 1) | (u8::from(self.temporary) << 2);
    out.push(flag);
    out
  }

  /// Decodes a persisted row value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let mut r = Reader::new(raw);
    if r.u8()? != SLOT_FORMAT {
      return Err(Error::Corrupt("slot format"));
    }
    let slot_id = r.u64()?;
    let lease_epoch = r.u64()?;
    let lease_owner = r.u64()?;
    let lease_until_us = r.u64()?;
    let confirmed_flush_lsn = r.u64()?;
    let confirmed_commit_ts = r.u64()?;
    let restart_lsn = r.u64()?;
    let snapshot_ts = r.u64()?;
    let name = r.string()?;
    let plugin = r.string()?;
    let flag = r.u8()?;
    if r.remaining() != 0 {
      return Err(Error::Corrupt("slot trailing bytes"));
    }
    Ok(Self {
      name,
      plugin,
      slot_id,
      lease_epoch,
      lease_owner,
      lease_until_us,
      confirmed_flush_lsn,
      confirmed_commit_ts,
      restart_lsn,
      snapshot_ts,
      two_phase: flag & 0x01 != 0,
      failover: flag & 0x02 != 0,
      temporary: flag & 0x04 != 0,
    })
  }
}

/// Stable slot identity hashed from its name.
#[inline]
pub fn slot_id(name: &str) -> u64 {
  hash64(name.as_bytes())
}

/// Catalog key of one slot.
#[inline]
pub fn slot_key(tenant_id: u64, db_id: u64, name: &str) -> Vec<u8> {
  repl_slot_key(tenant_id, db_id, slot_id(name))
}

/// Namespaced PD `ServiceSafePointV2` identifier of one slot.
///
/// Delegates to the shared `engine/cdc` scheme so the keyspace and engine
/// prefix keeps two keyspaces, or two engines of one keyspace, from
/// overwriting each other's service safe point.
pub fn service_id(keyspace_id: u32, slot_id: u64) -> Vec<u8> {
  anydb_cdc::service_id_wide(keyspace_id, EngineKind::Pg, slot_id)
}

/// Safe point requested from PD for a confirmed flush position.
///
/// One timestamp below the confirmed commit protects the historical snapshot
/// and `OldValue` reads that the slot may still need.
#[inline]
pub fn safe_point(confirmed_commit_ts: u64) -> u64 {
  confirmed_commit_ts.saturating_sub(1)
}

fn push_str(out: &mut Vec<u8>, text: &str) {
  let len = u16::try_from(text.len()).unwrap_or(u16::MAX);
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(&text.as_bytes()[..usize::from(len)]);
}

/// Minimal big-endian reader for persisted slot rows.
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
      .ok_or(Error::Corrupt("slot length overflow"))?;
    let chunk = self
      .raw
      .get(self.pos..end)
      .ok_or(Error::Corrupt("slot truncated"))?;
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
      .map_err(|_| Error::Corrupt("slot u16"))?;
    Ok(u16::from_be_bytes(chunk))
  }

  fn u64(&mut self) -> Result<u64> {
    let chunk: [u8; 8] = self
      .take(8)?
      .try_into()
      .map_err(|_| Error::Corrupt("slot u64"))?;
    Ok(u64::from_be_bytes(chunk))
  }

  fn string(&mut self) -> Result<String> {
    let len = usize::from(self.u16()?);
    let raw = self.take(len)?;
    from_utf8(raw)
      .map(str::to_owned)
      .map_err(|_| Error::Corrupt("slot utf8"))
  }

  const fn remaining(&self) -> usize {
    self.raw.len() - self.pos
  }
}
