//! Per-database durable epoch-tagged 32-bit write transaction-id allocator.
//!
//! PostgreSQL reserves transaction identifiers `0..=2` (invalid, bootstrap and
//! frozen). Rather than truncating a 64-bit TSO (which wraps every 16384 ms),
//! each `(org_id, db_id)` database owns one durable watermark row in
//! `SYS_AUTOID` under [`crate::AUTOID_KIND_TXID`], storing a fixed 29-byte
//! versioned, scoped and CRC32-protected frame containing only the granted
//! batch count `epoch`. The next unallocated transaction identifier is derived
//! strictly as `FIRST_NORMAL_TXID + TXID_BATCH_SIZE * epoch`. Each compute core
//! caches disjoint unconsumed batch tails in a lock-free `RefCell`, so
//! steady-state writes never touch the control plane per transaction or per row.
//!
//! When fewer than one batch remains before `u32::MAX` (or `epoch` would
//! overflow), allocation fails loudly with [`Error::TxIdExhausted`] instead of
//! wrapping back into reserved or potentially live transaction identifiers.

use std::{
  cell::RefCell,
  time::{Duration, Instant},
};

use anydb_base::{TimeoutBudget, crc32};
use anydb_kv::{GetReq, KvClient, KvError, MutationEntry, ReadMode};
use anydb_kv_proto::kvrpcpb::Assertion;
use hio::time::sleep;
use hipstr::LocalHipStr;

use crate::{
  Error, Result, commit_mutation_li_at, is_cas_conflict, txid_watermark_key,
};

/// Smallest normal PostgreSQL-compatible write transaction identifier.
///
/// Identifiers `0` (invalid), `1` (bootstrap) and `2` (frozen) are reserved.
pub const FIRST_NORMAL_TXID: u32 = 3;

/// Fixed number of transaction identifiers reserved per TiKV CAS round trip.
pub const TXID_BATCH_SIZE: u64 = 4096;

/// Format version byte of durable transaction-id watermark frames.
const TXID_WATERMARK_VERSION: u8 = 1;

/// Exact byte length of one durable scoped watermark frame:
/// `version(1) | org_id(8) | db_id(8) | epoch(8) | crc32(4)`.
pub const TXID_WATERMARK_LEN: usize = 1 + 8 + 8 + 8 + 4;

/// Exclusive upper bound of the 32-bit transaction identifier space.
const TXID_SPACE_END: u64 = (u32::MAX as u64) + 1;

/// Maximum CAS retry rounds when contending on one database's watermark row.
const MAX_CAS_ROUND: usize = 64;

/// Initial backoff between CAS conflict retries.
const CAS_BACKOFF_BASE_MS: u64 = 1;

/// Maximum backoff between CAS conflict retries.
const CAS_BACKOFF_MAX_MS: u64 = 32;

/// Metrics label attached to durable write transaction-id reservations.
const REQUEST_SOURCE: &str = "internal_txid";

/// Durable per-database write transaction-id watermark.
///
/// Only the granted batch count is persisted together with format version,
/// owning `(org_id, db_id)` scope and a CRC32 checksum. The next transaction id
/// is always derived from `epoch`, preventing independent corruption of the id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxIdWatermark {
  /// Org owning this watermark row.
  pub org_id: u64,
  /// Database owning this watermark row.
  pub db_id: u64,
  /// Strictly increasing count of granted [`TXID_BATCH_SIZE`] batches.
  pub epoch: u64,
}

impl TxIdWatermark {
  /// Derives the next unallocated 32-bit transaction identifier as
  /// `FIRST_NORMAL_TXID + epoch * TXID_BATCH_SIZE`, bounded by `TXID_SPACE_END`.
  #[inline]
  pub fn next_xid(self) -> Option<u64> {
    let offset = self.epoch.checked_mul(TXID_BATCH_SIZE)?;
    let next = u64::from(FIRST_NORMAL_TXID).checked_add(offset)?;
    (next <= TXID_SPACE_END).then_some(next)
  }

  /// Encodes `(version, org_id, db_id, epoch, crc32)` into 29 big-endian bytes.
  #[inline]
  pub fn encode(self) -> [u8; TXID_WATERMARK_LEN] {
    let org = self.org_id.to_be_bytes();
    let db = self.db_id.to_be_bytes();
    let epoch = self.epoch.to_be_bytes();
    let mut out = [0u8; TXID_WATERMARK_LEN];
    out[0] = TXID_WATERMARK_VERSION;
    out[1..9].copy_from_slice(&org);
    out[9..17].copy_from_slice(&db);
    out[17..25].copy_from_slice(&epoch);
    let checksum = crc32(&out[..25]).to_be_bytes();
    out[25..29].copy_from_slice(&checksum);
    out
  }

  /// Decodes a durable watermark, verifying length, version, checksum, scope
  /// and derived transaction-id bounds.
  pub fn decode(raw: &[u8], expected_org_id: u64, expected_db_id: u64) -> Result<Self> {
    if raw.len() != TXID_WATERMARK_LEN {
      return Err(Error::CorruptValue);
    }
    let (body, crc_raw) = raw.split_last_chunk::<4>().ok_or(Error::CorruptValue)?;
    if crc32(body) != u32::from_be_bytes(*crc_raw) {
      return Err(Error::CorruptValue);
    }
    let (&version, rest) = body.split_first().ok_or(Error::CorruptValue)?;
    if version != TXID_WATERMARK_VERSION {
      return Err(Error::CorruptValue);
    }
    let (org_raw, rest) = rest.split_first_chunk::<8>().ok_or(Error::CorruptValue)?;
    let (db_raw, epoch_raw) = rest.split_first_chunk::<8>().ok_or(Error::CorruptValue)?;
    let (epoch_raw, _) = epoch_raw.split_first_chunk::<8>().ok_or(Error::CorruptValue)?;
    let org_id = u64::from_be_bytes(*org_raw);
    let db_id = u64::from_be_bytes(*db_raw);
    let epoch = u64::from_be_bytes(*epoch_raw);
    if org_id != expected_org_id || db_id != expected_db_id || epoch == 0 {
      return Err(Error::CorruptValue);
    }
    let wm = Self {
      org_id,
      db_id,
      epoch,
    };
    if wm.next_xid().is_none() {
      return Err(Error::CorruptValue);
    }
    Ok(wm)
  }
}

/// Core-local disjoint range `[cur, end)` already persisted in TiKV.
#[derive(Debug, Clone, Copy)]
struct LocalRange {
  cur: u64,
  end: u64,
}

/// Core-local cache of disjoint unconsumed `[cur, end)` ranges.
///
/// Ranges are kept sorted descending by `cur` so [`Self::take`] consumes the
/// lowest identifiers from the back in O(1) while concurrent refills on the
/// same core preserve every unconsumed tail.
#[derive(Debug, Default)]
struct LocalPool {
  range_li: Vec<LocalRange>,
}

impl LocalPool {
  /// Hands out the next identifier from the lowest cached range without touching KV.
  fn take(&mut self) -> Option<u32> {
    let range = self.range_li.last_mut()?;
    let assigned = range.cur;
    range.cur += 1;
    if range.cur >= range.end {
      self.range_li.pop();
    }
    u32::try_from(assigned).ok()
  }

  /// Inserts a newly granted tail range without discarding any cached range.
  fn merge_tail(&mut self, start: u64, end: u64) {
    if start >= end {
      return;
    }
    let insert_idx = self.range_li.partition_point(|range| range.cur > start);
    self.range_li.insert(insert_idx, LocalRange { cur: start, end });
  }
}

/// Per-core, per-database batch allocator for durable 32-bit write transaction ids.
///
/// The allocator uses `RefCell` instead of atomics or mutexes because each core
/// runs on its own single-threaded runtime and owns one `Rc<TxIdAllocator>` per
/// `(org_id, db_id)` domain.
pub struct TxIdAllocator<B: KvClient + Clone + 'static> {
  backend: B,
  org_id: u64,
  db_id: u64,
  key: Vec<u8>,
  budget: TimeoutBudget,
  local: RefCell<LocalPool>,
}

impl<B: KvClient + Clone + 'static> TxIdAllocator<B> {
  /// Builds an allocator with the fixed [`TXID_BATCH_SIZE`].
  pub fn new(backend: B, org_id: u64, db_id: u64) -> Self {
    Self {
      backend,
      org_id,
      db_id,
      key: txid_watermark_key(org_id, db_id),
      budget: TimeoutBudget::empty(),
      local: RefCell::new(LocalPool::default()),
    }
  }

  /// Overrides the default deadline budget used by [`Self::alloc`].
  #[inline]
  pub fn with_budget(mut self, budget: TimeoutBudget) -> Self {
    self.budget = budget;
    self
  }

  /// Org owning this database domain.
  #[inline]
  pub const fn org_id(&self) -> u64 {
    self.org_id
  }

  /// Database owning this transaction-id watermark.
  #[inline]
  pub const fn db_id(&self) -> u64 {
    self.db_id
  }

  /// Encoded durable watermark key in `SYS_AUTOID`.
  #[inline]
  pub fn key(&self) -> &[u8] {
    &self.key
  }

  /// Allocates from the core-local cached range without issuing any RPC.
  #[inline]
  pub fn try_alloc_local(&self) -> Option<u32> {
    self.local.borrow_mut().take()
  }

  /// Allocates one unique normal write transaction identifier (`>= FIRST_NORMAL_TXID`).
  pub async fn alloc(&self) -> Result<u32> {
    self.alloc_with_budget(self.budget).await
  }

  /// Allocates one unique normal write transaction identifier under `budget`.
  ///
  /// The fast path bumps the core-local cursor with zero RPCs. Only when the
  /// cached batch is exhausted does this issue an optimistic TiKV CAS to claim
  /// the next disjoint batch.
  pub async fn alloc_with_budget(&self, budget: TimeoutBudget) -> Result<u32> {
    if let Some(xid) = self.try_alloc_local() {
      return Ok(xid);
    }
    let (batch_start, batch_end) = self.reserve_batch(budget).await?;
    let assigned = u32::try_from(batch_start).map_err(|_| Error::TxIdExhausted {
      org_id: self.org_id,
      db_id: self.db_id,
      epoch: 0,
      next_xid: batch_start,
    })?;
    // Install only the unused tail so two concurrent refills on the same core
    // preserve every unconsumed identifier without ever reusing the leader.
    if let Some(tail_start) = batch_start.checked_add(1) {
      self.local.borrow_mut().merge_tail(tail_start, batch_end);
    }
    Ok(assigned)
  }

  /// Reserves one disjoint `[start, end)` batch through TiKV optimistic CAS.
  async fn reserve_batch(&self, budget: TimeoutBudget) -> Result<(u64, u64)> {
    for attempt in 0..MAX_CAS_ROUND {
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(Error::Kv(KvError::Timeout(kind)));
      }
      let start_ts = self.backend.tso().await?;
      let raw_opt = self
        .backend
        .get(GetReq {
          key_li: vec![self.key.clone()],
          ts: start_ts,
          mode: ReadMode::Leader,
          budget,
          now: Instant::now(),
          request_source: Some(LocalHipStr::from(REQUEST_SOURCE)),
        })
        .await?
        .into_iter()
        .next()
        .flatten();
      let (seen, prev) = match raw_opt {
        Some(raw) => (true, TxIdWatermark::decode(&raw, self.org_id, self.db_id)?),
        None => (
          false,
          TxIdWatermark {
            org_id: self.org_id,
            db_id: self.db_id,
            epoch: 0,
          },
        ),
      };
      let prev_next_xid = prev.next_xid().ok_or(Error::TxIdExhausted {
        org_id: self.org_id,
        db_id: self.db_id,
        epoch: prev.epoch,
        next_xid: TXID_SPACE_END,
      })?;
      let remaining = TXID_SPACE_END.saturating_sub(prev_next_xid);
      if prev_next_xid > u64::from(u32::MAX) || remaining < TXID_BATCH_SIZE {
        return Err(Error::TxIdExhausted {
          org_id: self.org_id,
          db_id: self.db_id,
          epoch: prev.epoch,
          next_xid: prev_next_xid,
        });
      }
      let next_epoch = prev.epoch.checked_add(1).ok_or(Error::TxIdExhausted {
        org_id: self.org_id,
        db_id: self.db_id,
        epoch: prev.epoch,
        next_xid: prev_next_xid,
      })?;
      let next = TxIdWatermark {
        org_id: self.org_id,
        db_id: self.db_id,
        epoch: next_epoch,
      };
      let end = next.next_xid().ok_or(Error::TxIdExhausted {
        org_id: self.org_id,
        db_id: self.db_id,
        epoch: prev.epoch,
        next_xid: prev_next_xid,
      })?;
      let assertion = if seen {
        Assertion::Exist
      } else {
        Assertion::NotExist
      };
      let mutation = MutationEntry::put(&self.key, &next.encode()).with_assertion(assertion);
      match commit_mutation_li_at(
        &self.backend,
        start_ts,
        vec![mutation],
        &self.key,
        budget,
        REQUEST_SOURCE,
      )
      .await
      {
        Ok(_) => return Ok((prev_next_xid, end)),
        Err(err) if is_cas_conflict(&err) && attempt + 1 < MAX_CAS_ROUND => {
          let shift = (attempt as u32).min(5);
          let delay_ms = CAS_BACKOFF_BASE_MS.saturating_mul(1_u64 << shift).min(CAS_BACKOFF_MAX_MS);
          sleep(Duration::from_millis(delay_ms)).await;
        }
        Err(err) => return Err(Error::Kv(err)),
      }
    }
    Err(Error::Kv(KvError::Conflict))
  }
}
