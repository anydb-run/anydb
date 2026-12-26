//! Per-database durable epoch-tagged 64-bit write transaction-id allocator.
//!
//! PostgreSQL reserves transaction identifiers `0..=2` (invalid, bootstrap and
//! frozen). Each `(org_id, db_id)` database stores a minimal `epoch: u64`
//! watermark row in `SYS_AUTOID` under [`crate::AUTOID_KIND_TXID`], relying on
//! the KV key `txid_watermark_key(org_id, db_id)` for scope and on the KV/LSM
//! layer for block integrity. The next unallocated 64-bit identifier is derived
//! strictly as `FIRST_NORMAL_TXID + TXID_BATCH_SIZE * epoch` with no 32-bit
//! wraparound or exhaustion cap.

use std::{cell::RefCell, time::Duration};

use anydb_base::TimeoutBudget;
use anydb_spi_kv::{KvErr, KvStore, KvTxn, WriteCond};
use hio_exec::sleep;

use crate::{
  CatalogMutation, Error, Result, codec::decode_icode, commit_txn_mutations, is_cas_conflict,
  txid_watermark_key,
};

/// Smallest normal PostgreSQL-compatible write transaction identifier.
///
/// Identifiers `0` (invalid), `1` (bootstrap) and `2` (frozen) are reserved.
pub const FIRST_NORMAL_TXID: u64 = 3;

/// Fixed number of transaction identifiers reserved per KV CAS round trip.
pub const TXID_BATCH_SIZE: u64 = 4096;

/// Maximum CAS retry rounds when contending on one database's watermark row.
const MAX_CAS_ROUND: usize = 64;

/// Initial backoff between CAS conflict retries.
const CAS_BACKOFF_BASE_MS: u64 = 1;

/// Maximum backoff between CAS conflict retries.
const CAS_BACKOFF_MAX_MS: u64 = 32;

/// Durable per-database write transaction-id watermark (`epoch: u64`).
///
/// Scope `(org_id, db_id)` lives in the KV key and integrity protection lives
/// in the underlying KV/LSM layer, avoiding duplicate scope or CRC fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct TxIdWatermark {
  /// Strictly increasing count of granted [`TXID_BATCH_SIZE`] batches.
  pub epoch: u64,
}

impl TxIdWatermark {
  /// Derives the next unallocated 64-bit transaction identifier as
  /// `FIRST_NORMAL_TXID + epoch * TXID_BATCH_SIZE`.
  #[inline]
  pub fn next_xid(self) -> Option<u64> {
    let offset = self.epoch.checked_mul(TXID_BATCH_SIZE)?;
    FIRST_NORMAL_TXID.checked_add(offset)
  }

  /// Encodes `epoch` using canonical `icode` framing.
  #[inline]
  pub fn encode(self) -> Vec<u8> {
    icode::encode(&self)
  }

  /// Decodes a durable watermark, rejecting empty/corrupt payloads, zero epoch, and `u64` overflow.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let wm: Self = decode_icode(raw)?;
    if wm.epoch == 0 {
      return Err(Error::CorruptValue);
    }
    if wm.next_xid().is_none() {
      return Err(Error::CorruptValue);
    }
    Ok(wm)
  }
}

/// Core-local disjoint range `[cur, end)` already persisted in KV.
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
  fn take(&mut self) -> Option<u64> {
    let range = self.range_li.last_mut()?;
    let assigned = range.cur;
    range.cur = range.cur.saturating_add(1);
    if range.cur >= range.end {
      self.range_li.pop();
    }
    Some(assigned)
  }

  /// Inserts a newly granted tail range without discarding any cached range.
  fn merge_tail(&mut self, start: u64, end: u64) {
    if start >= end {
      return;
    }
    let insert_idx = self.range_li.partition_point(|range| range.cur > start);
    self
      .range_li
      .insert(insert_idx, LocalRange { cur: start, end });
  }
}

/// Per-core, per-database batch allocator for durable 64-bit write transaction ids.
///
/// The allocator uses `RefCell` instead of atomics or mutexes because each core
/// runs on its own single-threaded runtime and owns one `Rc<TxIdAllocator>` per
/// `(org_id, db_id)` domain.
pub struct TxIdAllocator<B: KvStore> {
  backend: B,
  org_id: u64,
  db_id: u64,
  key: Vec<u8>,
  budget: TimeoutBudget,
  local: RefCell<LocalPool>,
}

fn txid_u64_overflow() -> Error {
  Error::Wire(anydb_base::Error::LimitExceeded(
    "write transaction id u64 overflow",
  ))
}

impl<B: KvStore> TxIdAllocator<B> {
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
  pub fn try_alloc_local(&self) -> Option<u64> {
    self.local.borrow_mut().take()
  }

  /// Allocates one unique normal 64-bit write transaction identifier (`>= FIRST_NORMAL_TXID`).
  pub async fn alloc(&self) -> Result<u64> {
    self.alloc_with_budget(self.budget).await
  }

  /// Allocates one unique normal 64-bit write transaction identifier under `budget`.
  ///
  /// The fast path bumps the core-local cursor with zero RPCs. Only when the
  /// cached batch is exhausted does this issue an optimistic KV CAS to claim
  /// the next disjoint batch.
  pub async fn alloc_with_budget(&self, budget: TimeoutBudget) -> Result<u64> {
    if let Some(xid) = self.try_alloc_local() {
      return Ok(xid);
    }
    let (batch_start, batch_end) = self.reserve_batch(budget).await?;
    // Install only the unused tail so two concurrent refills on the same core
    // preserve every unconsumed identifier without ever reusing the leader.
    if let Some(tail_start) = batch_start.checked_add(1) {
      self.local.borrow_mut().merge_tail(tail_start, batch_end);
    }
    Ok(batch_start)
  }

  /// Reserves one disjoint `[start, end)` batch through optimistic MVCC CAS.
  async fn reserve_batch(&self, budget: TimeoutBudget) -> Result<(u64, u64)> {
    for attempt in 0..MAX_CAS_ROUND {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self.backend.begin(deadline).await?;
      let raw_opt = txn.get(&self.key, deadline).await?;
      let (seen, prev) = match raw_opt {
        Some(raw) => (true, TxIdWatermark::decode(&raw)?),
        None => (false, TxIdWatermark { epoch: 0 }),
      };
      let prev_next_xid = prev.next_xid().ok_or_else(txid_u64_overflow)?;
      let next_epoch = prev.epoch.checked_add(1).ok_or_else(txid_u64_overflow)?;
      let next = TxIdWatermark { epoch: next_epoch };
      let end = next.next_xid().ok_or_else(txid_u64_overflow)?;
      let cond = if seen {
        WriteCond::IfPresent
      } else {
        WriteCond::IfAbsent
      };
      let mutation = CatalogMutation::put(&self.key, &next.encode()).with_cond(cond);
      match commit_txn_mutations(&self.backend, txn, vec![mutation], budget).await {
        Ok(_) => return Ok((prev_next_xid, end)),
        Err(Error::Kv(err)) if is_cas_conflict(&err) && attempt + 1 < MAX_CAS_ROUND => {
          let shift = (attempt as u32).min(5);
          let delay_ms = CAS_BACKOFF_BASE_MS
            .saturating_mul(1_u64 << shift)
            .min(CAS_BACKOFF_MAX_MS);
          sleep(Duration::from_millis(delay_ms)).await;
        }
        Err(err) => return Err(err),
      }
    }
    Err(Error::Kv(KvErr::Conflict))
  }
}
