//! Sharded per-org DDL queue with a table-scoped scheduler lock.
//!
//! One `SYS_DDL_JOB` shard keeps only active jobs under `b'j'`; a finished or
//! failed job moves to the `b'a'` archive prefix, so a terminal row can never
//! block the head of the active queue. The scheduler lock itself is keyed by
//! `(org, database, table)`: two different tables never exclude each other,
//! even when they hash onto the same queue shard, and the same table is served
//! in queue order.
//!
//! A worker claims a table through a process-unique owner identifier and a TSO
//! expiry, and a job is claimed by a transactional `Pending -> Running`
//! compare-and-set.

mod archive;
mod codec;
mod lease;
mod lock;

use core::ptr::eq;
use std::{cell::RefCell, future::Future};

use anydb_base::{KeyRange as BaseKeyRange, LeaseOwnerId, TimeoutBudget, strinc, tso_physical_ms};
use anydb_catalog::{CatalogMutation, DdlLease, SYS_DDL_JOB, ddl_shard_lease_key, is_cas_conflict};
use anydb_kv_spi::{KeyRange, KvStore, KvTxn, WriteCond};
use anydb_tuple::{TABLE_PREFIX, encode_i64};
pub use codec::{AddColumnJobSpec, AddColumnMode, DdlJob, DdlJobState, DdlKind, JobCheckpoint};
use ihash::{HashSet, HashSetExt, hash64};
pub use lock::TableLease;

use crate::error::{
  Error, Result, budget_deadline, commit_ddl_txn_mutations, hlc_to_tso_u64,
};

/// Default number of independent org shards.
pub const DEFAULT_DDL_SHARD_CNT: u16 = 64;
/// Largest supported shard count.
pub const MAX_DDL_SHARD_CNT: u16 = 1_024;
/// Default distributed shard lease in milliseconds.
pub const DEFAULT_DDL_LEASE_MS: u64 = 5_000;

/// Row marker of one active DDL job.
const ACTIVE_TAG: u8 = b'j';
/// Row marker of one archived DDL job.
const ARCHIVE_TAG: u8 = b'a';
/// Row marker of one per-table scheduler lock.
const TABLE_LOCK_TAG: u8 = b'l';
/// Row marker of one per-table active `ADD COLUMN` job pointer.
const ADD_COL_PTR_TAG: u8 = b'c';
/// Record marker shared with the catalog layout.
const RECORD_MARKER: [u8; 2] = *b"_r";
/// Fixed number of jobs read per page.
const JOB_PAGE: u32 = 256;
/// Offset of the row marker inside a record key.
const RECORD_TAG_POS: usize = 1 + 8 + 2;
/// Smallest raw payload one active-job page returns before yielding.
const ACTIVE_PAGE_MIN_BYTES: usize = 1;

/// One bounded page of active jobs of a shard.
pub struct ActiveJobPage {
  /// Jobs decoded from this page; corrupt rows are skipped.
  pub job_li: Vec<DdlJob>,
  /// Cursor to pass to the next call, or `None` at the end of the shard.
  pub next: Option<Vec<u8>>,
}

/// Durable scheduler lease of one job, either a queue shard or one table.
///
/// Both forms share the same transactional fence contract: the caller commits
/// the returned mutations in the transaction that read the lease row, so a
/// takeover committed before the read rejects the batch and one committed after
/// the read conflicts on the lease row.
pub trait JobFence<B: KvStore> {
  /// Queue shard of the job this lease serves.
  fn shard(&self) -> u16;

  /// Builds the same-transaction fence by reading the durable lease through `txn`.
  fn fence_mutation_li<'a>(
    &'a self,
    txn: &'a B::Txn,
    ts: u64,
    renew: bool,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Vec<CatalogMutation>>> + 'a;
}

/// Deterministic shard of one org.
pub fn shard_of(org_id: u64, shard_cnt: u16) -> u16 {
  let shard_cnt = u64::from(shard_cnt.max(1));
  (hash64(&org_id.to_be_bytes()) % shard_cnt) as u16
}

/// Key of one active job row ordered by `(shard, job_id, org_id)`.
pub(crate) fn active_key(shard: u16, job_id: u64, org_id: u64) -> Vec<u8> {
  let mut out = shard_prefix(ACTIVE_TAG, shard);
  out.reserve(16);
  out.extend_from_slice(&job_id.to_be_bytes());
  out.extend_from_slice(&org_id.to_be_bytes());
  out
}

/// Key of the durable scheduler lock of one table.
///
/// Exposed so health checks and regression tests can assert that a finished
/// DDL call removed its lock row instead of leaving it to expire.
pub fn table_lock_key(org_id: u64, db_id: u64, table_id: u64) -> Vec<u8> {
  let mut out = record_prefix(TABLE_LOCK_TAG);
  out.reserve(24);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&db_id.to_be_bytes());
  out.extend_from_slice(&table_id.to_be_bytes());
  out
}

/// Key of the active `ADD COLUMN` job pointer for one table.
pub(crate) fn add_col_ptr_key(org_id: u64, db_id: u64, table_id: u64) -> Vec<u8> {
  let mut out = record_prefix(ADD_COL_PTR_TAG);
  out.reserve(24);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&db_id.to_be_bytes());
  out.extend_from_slice(&table_id.to_be_bytes());
  out
}

/// Prefix of one shard under the supplied row marker.
fn shard_prefix(tag: u8, shard: u16) -> Vec<u8> {
  let mut out = record_prefix(tag);
  out.reserve(2);
  out.extend_from_slice(&shard.to_be_bytes());
  out
}

/// Prefix shared by every row of one `SYS_DDL_JOB` record class.
fn record_prefix(tag: u8) -> Vec<u8> {
  let mut out = Vec::with_capacity(14);
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(SYS_DDL_JOB));
  out.extend_from_slice(&RECORD_MARKER);
  out.push(tag);
  out
}

/// Range covering every active job of one shard.
pub(crate) fn active_range(shard: u16) -> BaseKeyRange {
  prefix_range(shard_prefix(ACTIVE_TAG, shard))
}

/// Range covering every archived job of one shard.
pub(crate) fn archive_range(shard: u16) -> BaseKeyRange {
  prefix_range(shard_prefix(ARCHIVE_TAG, shard))
}

/// Builds the half-open range of one key prefix.
fn prefix_range(prefix: Vec<u8>) -> BaseKeyRange {
  match strinc(&prefix) {
    Some(end) => BaseKeyRange::new(&prefix, end),
    None => BaseKeyRange::prefix_range(&prefix),
  }
}

/// Identity of one table-scoped scheduler lock.
pub(crate) type TableSlot = (u64, u64, u64);

/// One shard leased by a worker.
pub struct ShardLease<'a, B: KvStore> {
  queue: &'a DdlQueue<B>,
  shard: u16,
  lease_epoch: u64,
}

impl<B: KvStore> ShardLease<'_, B> {
  /// Leased shard identifier.
  #[inline]
  pub const fn shard(&self) -> u16 {
    self.shard
  }

  /// Epoch this worker acquired from the durable shard lease.
  #[inline]
  pub const fn lease_epoch(&self) -> u64 {
    self.lease_epoch
  }

  /// Re-reads `SYS_DDL_LEASE` and checks that this worker still owns the shard.
  ///
  /// This is a read-only snapshot check: it detects a takeover committed
  /// before the read but neither extends the TTL nor fences one that commits
  /// afterwards, and it deliberately accepts an expired row whose owner and
  /// epoch are still this worker's. Use [`Self::renew`] when the lease must
  /// stay usable, and [`Self::fence_mutation_li`] when a later write must not
  /// escape the check.
  pub async fn validate(&self, budget: TimeoutBudget) -> Result<()> {
    self.queue.assert_lease(self, budget).await
  }

  /// Builds the same-transaction fence of this lease inside `txn` at `ts`.
  pub(crate) async fn fence_mutation_li(
    &self,
    txn: &B::Txn,
    ts: u64,
    renew: bool,
    budget: TimeoutBudget,
  ) -> Result<Vec<CatalogMutation>> {
    self
      .queue
      .lease_fence_mutation_li(self, txn, ts, renew, budget)
      .await
  }

  /// Extends the durable lease when less than half of its TTL remains.
  pub async fn renew(&self, budget: TimeoutBudget) -> Result<()> {
    self.queue.renew_lease(self, budget).await
  }
}

impl<B: KvStore> JobFence<B> for ShardLease<'_, B> {
  #[inline]
  fn shard(&self) -> u16 {
    self.shard
  }

  async fn fence_mutation_li<'a>(
    &'a self,
    txn: &'a B::Txn,
    ts: u64,
    renew: bool,
    budget: TimeoutBudget,
  ) -> Result<Vec<CatalogMutation>> {
    ShardLease::fence_mutation_li(self, txn, ts, renew, budget).await
  }
}

impl<B: KvStore> Drop for ShardLease<'_, B> {
  fn drop(&mut self) {
    self.queue.busy.borrow_mut().remove(&self.shard);
  }
}

/// Sharded DDL queue bound to one backend.
pub struct DdlQueue<B: KvStore> {
  backend: B,
  shard_cnt: u16,
  owner_id: LeaseOwnerId,
  lease_ttl_ms: u64,
  busy: RefCell<HashSet<u16>>,
  /// Tables this process currently locks, keyed by identity.
  pub(crate) table_busy: RefCell<HashSet<TableSlot>>,
}

impl<B: KvStore> DdlQueue<B> {
  /// Creates a queue with an explicit shard count and global lease identity.
  pub fn new(
    backend: B,
    shard_cnt: u16,
    owner_id: LeaseOwnerId,
    lease_ttl_ms: u64,
  ) -> Result<Self> {
    if shard_cnt == 0 || shard_cnt > MAX_DDL_SHARD_CNT {
      return Err(Error::BadShardCount);
    }
    if lease_ttl_ms == 0 {
      return Err(Error::InvalidTable("DDL lease ttl must be positive"));
    }
    Ok(Self {
      backend,
      shard_cnt,
      owner_id,
      lease_ttl_ms,
      busy: RefCell::new(HashSet::new()),
      table_busy: RefCell::new(HashSet::new()),
    })
  }

  /// Number of independent shards.
  #[inline]
  pub const fn shard_cnt(&self) -> u16 {
    self.shard_cnt
  }

  /// Shard serving one org.
  #[inline]
  pub fn shard_of(&self, org_id: u64) -> u16 {
    shard_of(org_id, self.shard_cnt)
  }

  /// Persists one new job in its org shard under a held scheduler lease.
  ///
  /// The lease check, its optional renewal and the job row share one
  /// transaction, so a takeover committed between the check and the write
  /// conflicts instead of letting a fenced worker inject a job.
  pub async fn submit<L: JobFence<B>>(
    &self,
    job: &DdlJob,
    lease: &L,
    budget: TimeoutBudget,
  ) -> Result<u16> {
    let shard = self.shard_of(job.org_id);
    if shard != lease.shard() {
      return Err(Error::LeaseLost);
    }
    let deadline = budget_deadline(budget)?;
    let txn = self.backend.begin(deadline).await?;
    let ts = match hlc_to_tso_u64(txn.start_ts()) {
      Ok(ts) => ts,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let mut mutation_li = match lease.fence_mutation_li(&txn, ts, true, budget).await {
      Ok(li) => li,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let encoded = match job.encode() {
      Ok(raw) => raw,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let key = active_key(shard, job.job_id, job.org_id);
    mutation_li.push(CatalogMutation::put(&key, &encoded).with_cond(WriteCond::IfAbsent));
    if job.kind == DdlKind::AddColumn {
      let ptr_key = add_col_ptr_key(job.org_id, job.db_id, job.table_id);
      mutation_li.push(
        CatalogMutation::put(&ptr_key, &job.job_id.to_be_bytes())
          .with_cond(WriteCond::IfAbsent),
      );
    }
    match commit_ddl_txn_mutations(&self.backend, txn, mutation_li, budget).await {
      Ok(_) => Ok(shard),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Err(Error::LeaseLost),
      Err(err) => Err(err),
    }
  }

  /// Claims the first active job of one shard as `Running`.
  ///
  /// The claim reads and commits in the same transaction, so two workers that
  /// raced on the same head row cannot both observe `Pending`.
  pub async fn next(&self, shard: u16, budget: TimeoutBudget) -> Result<Option<DdlJob>> {
    let deadline = budget_deadline(budget)?;
    let txn = self.backend.begin(deadline).await?;
    let (begin, end) = active_range(shard).to_kv_bounds();
    let pair_li = match txn.scan(&KeyRange::forward(begin, end, 1), deadline).await {
      Ok(li) => li,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    let Some(first) = pair_li.into_iter().next() else {
      let _ = txn.rollback().await;
      return Ok(None);
    };
    let mut job = match DdlJob::decode(&first.val) {
      Ok(job) => job,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    if job.state == DdlJobState::Pending {
      job.state = DdlJobState::Running;
      let encoded = match job.encode() {
        Ok(raw) => raw,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      match commit_ddl_txn_mutations(
        &self.backend,
        txn,
        vec![CatalogMutation::put(&first.key, &encoded).with_cond(WriteCond::IfPresent)],
        budget,
      )
      .await
      {
        Ok(_) => {}
        Err(Error::Kv(err)) if is_cas_conflict(&err) => return Ok(None),
        Err(err) => return Err(err),
      }
    } else {
      let _ = txn.rollback().await;
    }
    Ok(Some(job))
  }

  /// Loads every active job of one shard in queue order.
  pub async fn pending(&self, shard: u16, budget: TimeoutBudget) -> Result<Vec<DdlJob>> {
    self.scan_job_li(active_range(shard), budget).await
  }

  /// Reads one bounded page of active jobs of one shard.
  ///
  /// The page stops on either the row limit or the raw-byte budget, so a
  /// recovery pass never materializes a whole shard in one allocation. A
  /// corrupt row is skipped instead of pinning the head of the shard.
  pub async fn active_page(
    &self,
    shard: u16,
    after: Option<&[u8]>,
    max_bytes: usize,
    budget: TimeoutBudget,
  ) -> Result<ActiveJobPage> {
    self
      .scan_active_page(active_range(shard), after, max_bytes, budget)
      .await
  }

  /// Reads one bounded page of active jobs across every shard using a single
  /// snapshot and a single `record_prefix(ACTIVE_TAG)` range scan.
  pub async fn active_all_page(
    &self,
    after: Option<&[u8]>,
    max_bytes: usize,
    budget: TimeoutBudget,
  ) -> Result<ActiveJobPage> {
    let range = prefix_range(record_prefix(ACTIVE_TAG));
    self
      .scan_active_page(range, after, max_bytes, budget)
      .await
  }

  /// Shared bounded scanner for active DDL job pages.
  async fn scan_active_page(
    &self,
    range: BaseKeyRange,
    after: Option<&[u8]>,
    max_bytes: usize,
    budget: TimeoutBudget,
  ) -> Result<ActiveJobPage> {
    let (range_begin, end) = range.to_kv_bounds();
    let begin = after.map(<[u8]>::to_vec).unwrap_or(range_begin);
    let deadline = budget_deadline(budget)?;
    let txn = self.backend.begin(deadline).await?;
    let pair_li = match txn
      .scan(&KeyRange::forward(begin, end, JOB_PAGE as usize), deadline)
      .await
    {
      Ok(li) => {
        let _ = txn.rollback().await;
        li
      }
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    let full_page = pair_li.len() == JOB_PAGE as usize;
    let max_bytes = max_bytes.max(ACTIVE_PAGE_MIN_BYTES);
    let mut job_li = Vec::new();
    let mut byte_cnt = 0usize;
    let mut last_key = None;
    let mut stopped = false;
    for pair in &pair_li {
      if !job_li.is_empty() && byte_cnt.saturating_add(pair.val.len()) > max_bytes {
        stopped = true;
        break;
      }
      byte_cnt = byte_cnt.saturating_add(pair.val.len());
      last_key = Some(pair.key.clone());
      match DdlJob::decode(&pair.val) {
        Ok(job) => job_li.push(job),
        Err(err) => log::warn!("DDL recovery skipped a corrupt active row: {err}"),
      }
    }
    let next = if stopped || full_page {
      last_key.map(|mut key| {
        key.push(0);
        key
      })
    } else {
      None
    };
    Ok(ActiveJobPage { job_li, next })
  }

  /// Claims one specific active job for the current shard owner.
  ///
  /// Returns `None` when the row disappeared or another worker already moved
  /// it to a terminal state.
  pub async fn claim<L: JobFence<B>>(
    &self,
    job: &DdlJob,
    lease: &L,
    budget: TimeoutBudget,
  ) -> Result<Option<DdlJob>> {
    let shard = self.shard_of(job.org_id);
    if shard != lease.shard() {
      return Err(Error::LeaseLost);
    }
    let deadline = budget_deadline(budget)?;
    let txn = self.backend.begin(deadline).await?;
    let ts = match hlc_to_tso_u64(txn.start_ts()) {
      Ok(ts) => ts,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let key = active_key(shard, job.job_id, job.org_id);
    let raw = match txn.get(&key, deadline).await {
      Ok(raw) => raw,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    let Some(raw) = raw else {
      let _ = txn.rollback().await;
      return Ok(None);
    };
    let mut current = match DdlJob::decode(&raw) {
      Ok(cur) => cur,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    if current.state.is_terminal() || current.job_id != job.job_id {
      let _ = txn.rollback().await;
      return Ok(None);
    }
    if current.state == DdlJobState::Pending {
      current.state = DdlJobState::Running;
      let mut mutation_li = match lease.fence_mutation_li(&txn, ts, true, budget).await {
        Ok(li) => li,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      let encoded = match current.encode() {
        Ok(raw) => raw,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      mutation_li
        .push(CatalogMutation::put(&key, &encoded).with_cond(WriteCond::IfPresent));
      match commit_ddl_txn_mutations(&self.backend, txn, mutation_li, budget).await {
        Ok(_) => {}
        Err(Error::Kv(err)) if is_cas_conflict(&err) => return Ok(None),
        Err(err) => return Err(err),
      }
    } else {
      let _ = txn.rollback().await;
    }
    Ok(Some(current))
  }

  /// Loads every archived job of one shard in queue order.
  pub async fn history(&self, shard: u16, budget: TimeoutBudget) -> Result<Vec<DdlJob>> {
    self.scan_job_li(archive_range(shard), budget).await
  }

  /// Persists the resumable cursor of one running job.
  ///
  /// The lease check, an optional renewal and the cursor write share one
  /// transaction. A long backfill checkpoints every few batches instead of on
  /// every write batch, so the data path itself carries no cross-shard lock
  /// and no extra CAS.
  pub async fn checkpoint<L: JobFence<B>>(
    &self,
    job: &DdlJob,
    lease: &L,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if self.shard_of(job.org_id) != lease.shard() {
      return Err(Error::LeaseLost);
    }
    let deadline = budget_deadline(budget)?;
    let txn = self.backend.begin(deadline).await?;
    let ts = match hlc_to_tso_u64(txn.start_ts()) {
      Ok(ts) => ts,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let mut mutation_li = match lease.fence_mutation_li(&txn, ts, true, budget).await {
      Ok(li) => li,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let encoded = match job.encode() {
      Ok(raw) => raw,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let key = active_key(lease.shard(), job.job_id, job.org_id);
    mutation_li.push(CatalogMutation::put(&key, &encoded).with_cond(WriteCond::IfPresent));
    match commit_ddl_txn_mutations(&self.backend, txn, mutation_li, budget).await {
      Ok(_) => Ok(()),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Err(Error::LeaseLost),
      Err(err) => Err(err),
    }
  }

  /// Re-reads the durable lease at a fresh snapshot and checks its owner.
  ///
  /// Read-only: it does not extend the TTL, does not fence a takeover that
  /// commits after the read, and accepts an expired row whose owner and epoch
  /// are still this worker's. A caller that needs a usable lease must renew
  /// it, and one that must fence a later write must include
  /// [`ShardLease::fence_mutation_li`] in that write's transaction.
  async fn assert_lease(&self, lease: &ShardLease<'_, B>, budget: TimeoutBudget) -> Result<()> {
    if !eq(lease.queue, self) {
      return Err(Error::LeaseLost);
    }
    let deadline = budget_deadline(budget)?;
    let txn = self.backend.begin(deadline).await?;
    let current = match self.read_lease_in_txn(&txn, lease.shard, deadline).await {
      Ok(val) => {
        let _ = txn.rollback().await;
        val
      }
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let Some(current) = current else {
      return Err(Error::LeaseLost);
    };
    // The row is still ours while no takeover committed: an expired owner can
    // finish or renew, and a real takeover is detected by the changed owner or
    // bumped epoch. This is what keeps a final slow batch from failing the
    // archive/validation of work that nobody else claimed.
    if current.owner_id != self.owner_id || current.lease_epoch != lease.lease_epoch {
      return Err(Error::LeaseLost);
    }
    Ok(())
  }

  /// Extends this worker's durable lease when less than half its TTL remains.
  ///
  /// The epoch is preserved, so every job fenced on it keeps working. The read
  /// and the write share one transaction, and the write asserts existence: a
  /// worker that already lost the shard conflicts instead of stealing it back.
  async fn renew_lease(&self, lease: &ShardLease<'_, B>, budget: TimeoutBudget) -> Result<()> {
    if !eq(lease.queue, self) {
      return Err(Error::LeaseLost);
    }
    let key = ddl_shard_lease_key(lease.shard);
    let deadline = budget_deadline(budget)?;
    let txn = self.backend.begin(deadline).await?;
    let ts = match hlc_to_tso_u64(txn.start_ts()) {
      Ok(ts) => ts,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let now_ms = tso_physical_ms(ts);
    let current = match self.read_lease_in_txn(&txn, lease.shard, deadline).await {
      Ok(val) => val,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let Some(current) = current else {
      let _ = txn.rollback().await;
      return Err(Error::LeaseLost);
    };
    // An expired row still owned by this epoch is renewable; a committed
    // takeover always changes the owner or bumps the epoch and is rejected
    // here, so the extension cannot steal a shard another worker now owns.
    if current.owner_id != self.owner_id || current.lease_epoch != lease.lease_epoch {
      let _ = txn.rollback().await;
      return Err(Error::LeaseLost);
    }
    if current.expire_ts_ms.saturating_sub(now_ms) > self.lease_ttl_ms / 2 {
      let _ = txn.rollback().await;
      return Ok(());
    }
    let next = DdlLease {
      expire_ts_ms: now_ms.saturating_add(self.lease_ttl_ms),
      ..current
    };
    match commit_ddl_txn_mutations(
      &self.backend,
      txn,
      vec![CatalogMutation::put(&key, &next.encode()).with_cond(WriteCond::IfPresent)],
      budget,
    )
    .await
    {
      Ok(_) => Ok(()),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Err(Error::LeaseLost),
      Err(err) => Err(err),
    }
  }

  /// Pages through every job of one range.
  ///
  /// One transaction pins every page to the same snapshot, so a page boundary
  /// cannot skip a job committed between two pages and the caller sees a
  /// consistent queue instead of a mix of snapshots.
  async fn scan_job_li(&self, range: BaseKeyRange, budget: TimeoutBudget) -> Result<Vec<DdlJob>> {
    let (begin, end) = range.to_kv_bounds();
    let deadline = budget_deadline(budget)?;
    let txn = self.backend.begin(deadline).await?;
    let mut cursor = begin;
    let mut out = Vec::new();
    loop {
      let pair_li = match txn
        .scan(
          &KeyRange::forward(cursor.clone(), end.clone(), JOB_PAGE as usize),
          deadline,
        )
        .await
      {
        Ok(li) => li,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err.into());
        }
      };
      let Some(last) = pair_li.last().map(|pair| pair.key.clone()) else {
        break;
      };
      let full_page = pair_li.len() == JOB_PAGE as usize;
      for pair in pair_li {
        match DdlJob::decode(&pair.val) {
          Ok(job) => out.push(job),
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err);
          }
        }
      }
      if !full_page {
        break;
      }
      let mut next = last;
      next.push(0);
      if !end.is_empty() && next >= end {
        break;
      }
      cursor = next;
    }
    let _ = txn.rollback().await;
    Ok(out)
  }
}
