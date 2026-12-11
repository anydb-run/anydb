//! Sharded per-tenant DDL queue with a distributed shard lease.
//!
//! One `SYS_DDL_JOB` shard keeps only active jobs under `b'j'`; a finished or
//! failed job moves to the `b'a'` archive prefix, so a terminal row can never
//! block the head of the active queue. A worker claims a shard through a
//! process-unique owner identifier and a PD TSO expiry, and a job is claimed by
//! a transactional `Pending -> Running` compare-and-set.

mod lease;

use core::ptr::eq;
use std::{cell::RefCell, time::Instant};

use anydb_base::{KeyRange, LeaseOwnerId, TimeoutBudget, strinc, tso_physical_ms};
use anydb_catalog::{DdlLease, SYS_DDL_JOB, is_cas_conflict};
use anydb_kv::{KvClient, KvError, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_tuple::{TABLE_PREFIX, encode_i64};
use ihash::{HashSet, HashSetExt, hash64};

use crate::error::{Error, Result};

/// Default number of independent tenant shards.
pub const DEFAULT_DDL_SHARD_CNT: u16 = 64;
/// Largest supported shard count.
pub const MAX_DDL_SHARD_CNT: u16 = 1_024;
/// Default distributed shard lease in milliseconds.
pub const DEFAULT_DDL_LEASE_MS: u64 = 5_000;

/// Row marker of one active DDL job.
const ACTIVE_TAG: u8 = b'j';
/// Row marker of one archived DDL job.
const ARCHIVE_TAG: u8 = b'a';
/// Record marker shared with the catalog layout.
const RECORD_MARKER: [u8; 2] = *b"_r";
/// Fixed number of jobs read per page.
const JOB_PAGE: u32 = 256;

/// Operation requested by one DDL job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum DdlKind {
  /// Create a table and publish its descriptor.
  #[default]
  CreateTable = 0,
  /// Alter a table descriptor.
  AlterTable = 1,
  /// Swap the physical table id or scope.
  TruncateTable = 2,
  /// Detach the table descriptor and schedule its ranges.
  DropTable = 3,
  /// Build a secondary index.
  CreateIndex = 4,
  /// Drop a secondary index.
  DropIndex = 5,
  /// Restore one table to a prior timestamp.
  FlashbackTable = 6,
}

impl DdlKind {
  /// Decodes the on-disk discriminant.
  pub fn from_u8(raw: u8) -> Result<Self> {
    Ok(match raw {
      0 => Self::CreateTable,
      1 => Self::AlterTable,
      2 => Self::TruncateTable,
      3 => Self::DropTable,
      4 => Self::CreateIndex,
      5 => Self::DropIndex,
      6 => Self::FlashbackTable,
      _ => return Err(Error::InvalidJob("unknown DDL kind")),
    })
  }
}

/// Lifecycle of one queued job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum DdlJobState {
  /// Waiting for its shard worker.
  #[default]
  Pending = 0,
  /// Currently executing.
  Running = 1,
  /// Finished successfully.
  Done = 2,
  /// Finished with an error and kept in the archive.
  Failed = 3,
}

impl DdlJobState {
  /// Decodes the on-disk discriminant.
  pub fn from_u8(raw: u8) -> Result<Self> {
    Ok(match raw {
      0 => Self::Pending,
      1 => Self::Running,
      2 => Self::Done,
      3 => Self::Failed,
      _ => return Err(Error::InvalidJob("unknown DDL state")),
    })
  }

  /// Whether the job no longer occupies the active queue.
  #[inline]
  pub const fn is_terminal(self) -> bool {
    matches!(self, Self::Done | Self::Failed)
  }
}

/// Durable resumable cursor of one DDL job.
///
/// A crashed worker leaves the cursor it last committed, so the next worker
/// resumes the scan instead of rewriting the prefix a second time.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct JobCheckpoint {
  /// Object the job operates on, such as an index identifier.
  pub object_id: u64,
  /// Logical key the next scan starts from; empty starts at the prefix.
  pub cursor: Vec<u8>,
  /// Rows applied before `cursor`.
  pub applied_n: u64,
}

impl JobCheckpoint {
  /// Fixed body before the variable cursor tail.
  const FIXED_LEN: usize = 8 + 8 + 4;

  /// Encodes the checkpoint into a job payload.
  pub fn encode(&self) -> Result<Vec<u8>> {
    let cursor_len = u32::try_from(self.cursor.len())
      .map_err(|_| Error::InvalidJob("DDL checkpoint cursor too long"))?;
    let mut out = Vec::with_capacity(Self::FIXED_LEN + self.cursor.len());
    out.extend_from_slice(&self.object_id.to_be_bytes());
    out.extend_from_slice(&self.applied_n.to_be_bytes());
    out.extend_from_slice(&cursor_len.to_be_bytes());
    out.extend_from_slice(&self.cursor);
    Ok(out)
  }

  /// Decodes a job payload into a checkpoint.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let mut reader = Cursor::new(raw);
    let object_id = reader.u64()?;
    let applied_n = reader.u64()?;
    let cursor_len = reader.u32()? as usize;
    let cursor = reader.take(cursor_len)?.to_vec();
    if !reader.is_empty() {
      return Err(Error::InvalidJob("trailing DDL checkpoint bytes"));
    }
    Ok(Self {
      object_id,
      applied_n,
      cursor,
    })
  }
}

/// One queued DDL operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DdlJob {
  /// Monotonic job identifier allocated from `SYS_AUTOID`.
  pub job_id: u64,
  /// Tenant owning the object.
  pub tenant_id: u64,
  /// Database owning the object.
  pub db_id: u64,
  /// Schema owning the object.
  pub schema_id: u64,
  /// Logical table identifier.
  pub table_id: u64,
  /// Requested operation.
  pub kind: DdlKind,
  /// Lifecycle state.
  pub state: DdlJobState,
  /// Opaque operation payload, normally one [`JobCheckpoint`].
  pub payload: Vec<u8>,
}

impl DdlJob {
  /// Builds a pending job.
  pub fn new(
    job_id: u64,
    tenant_id: u64,
    db_id: u64,
    schema_id: u64,
    table_id: u64,
    kind: DdlKind,
  ) -> Self {
    Self {
      job_id,
      tenant_id,
      db_id,
      schema_id,
      table_id,
      kind,
      state: DdlJobState::Pending,
      payload: Vec::new(),
    }
  }

  /// Encodes the job value.
  pub fn encode(&self) -> Result<Vec<u8>> {
    let payload_len =
      u32::try_from(self.payload.len()).map_err(|_| Error::InvalidJob("payload too large"))?;
    // Five fixed u64 fields (40), two tags (2), one length (4).
    let mut out = Vec::with_capacity(46 + self.payload.len());
    out.extend_from_slice(&self.job_id.to_be_bytes());
    out.extend_from_slice(&self.tenant_id.to_be_bytes());
    out.extend_from_slice(&self.db_id.to_be_bytes());
    out.extend_from_slice(&self.schema_id.to_be_bytes());
    out.extend_from_slice(&self.table_id.to_be_bytes());
    out.push(self.kind as u8);
    out.push(self.state as u8);
    out.extend_from_slice(&payload_len.to_be_bytes());
    out.extend_from_slice(&self.payload);
    Ok(out)
  }

  /// Decodes a job value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let mut cursor = Cursor::new(raw);
    let job_id = cursor.u64()?;
    let tenant_id = cursor.u64()?;
    let db_id = cursor.u64()?;
    let schema_id = cursor.u64()?;
    let table_id = cursor.u64()?;
    let kind = DdlKind::from_u8(cursor.u8()?)?;
    let state = DdlJobState::from_u8(cursor.u8()?)?;
    let len = cursor.u32()? as usize;
    let payload = cursor.take(len)?.to_vec();
    if !cursor.is_empty() {
      return Err(Error::InvalidJob("trailing bytes"));
    }
    Ok(Self {
      job_id,
      tenant_id,
      db_id,
      schema_id,
      table_id,
      kind,
      state,
      payload,
    })
  }

  /// Decodes the durable resumable cursor of this job.
  pub fn checkpoint(&self) -> Result<JobCheckpoint> {
    JobCheckpoint::decode(&self.payload)
  }

  /// Replaces the durable resumable cursor of this job.
  pub fn set_checkpoint(&mut self, checkpoint: &JobCheckpoint) -> Result<()> {
    self.payload = checkpoint.encode()?;
    Ok(())
  }
}

/// Deterministic shard of one tenant.
pub fn shard_of(tenant_id: u64, shard_cnt: u16) -> u16 {
  let shard_cnt = u64::from(shard_cnt.max(1));
  (hash64(&tenant_id.to_be_bytes()) % shard_cnt) as u16
}

/// Key of one active job row ordered by `(shard, job_id, tenant_id)`.
pub(crate) fn active_key(shard: u16, job_id: u64, tenant_id: u64) -> Vec<u8> {
  let mut out = shard_prefix(ACTIVE_TAG, shard);
  out.reserve(16);
  out.extend_from_slice(&job_id.to_be_bytes());
  out.extend_from_slice(&tenant_id.to_be_bytes());
  out
}

/// Key of one archived job row.
pub(crate) fn archive_key(shard: u16, job_id: u64, tenant_id: u64) -> Vec<u8> {
  let mut out = shard_prefix(ARCHIVE_TAG, shard);
  out.reserve(16);
  out.extend_from_slice(&job_id.to_be_bytes());
  out.extend_from_slice(&tenant_id.to_be_bytes());
  out
}

/// Prefix of one shard under the supplied row marker.
fn shard_prefix(tag: u8, shard: u16) -> Vec<u8> {
  let mut out = Vec::with_capacity(14);
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(SYS_DDL_JOB));
  out.extend_from_slice(&RECORD_MARKER);
  out.push(tag);
  out.extend_from_slice(&shard.to_be_bytes());
  out
}

/// Range covering every active job of one shard.
pub(crate) fn active_range(shard: u16) -> KeyRange {
  prefix_range(shard_prefix(ACTIVE_TAG, shard))
}

/// Range covering every archived job of one shard.
pub(crate) fn archive_range(shard: u16) -> KeyRange {
  prefix_range(shard_prefix(ARCHIVE_TAG, shard))
}

/// Builds the half-open range of one key prefix.
fn prefix_range(prefix: Vec<u8>) -> KeyRange {
  match strinc(&prefix) {
    Some(end) => KeyRange::new(&prefix, end),
    None => KeyRange::prefix_range(&prefix),
  }
}

/// One shard leased by a worker.
pub struct ShardLease<'a, B: KvClient> {
  queue: &'a DdlQueue<B>,
  shard: u16,
  lease_epoch: u64,
}

impl<B: KvClient> ShardLease<'_, B> {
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

  /// Builds the same-transaction fence of this lease at `ts`.
  pub(crate) async fn fence_mutation_li(
    &self,
    ts: u64,
    renew: bool,
    budget: TimeoutBudget,
  ) -> Result<Vec<MutationEntry>> {
    self
      .queue
      .lease_fence_mutation_li(self, ts, renew, budget)
      .await
  }

  /// Extends the durable lease when less than half of its TTL remains.
  pub async fn renew(&self, budget: TimeoutBudget) -> Result<()> {
    self.queue.renew_lease(self, budget).await
  }
}

impl<B: KvClient> Drop for ShardLease<'_, B> {
  fn drop(&mut self) {
    self.queue.busy.borrow_mut().remove(&self.shard);
  }
}

/// Sharded DDL queue bound to one backend.
pub struct DdlQueue<B: KvClient> {
  backend: B,
  shard_cnt: u16,
  owner_id: LeaseOwnerId,
  lease_ttl_ms: u64,
  busy: RefCell<HashSet<u16>>,
}

impl<B: KvClient> DdlQueue<B> {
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
    })
  }

  /// Number of independent shards.
  #[inline]
  pub const fn shard_cnt(&self) -> u16 {
    self.shard_cnt
  }

  /// Shard serving one tenant.
  #[inline]
  pub fn shard_of(&self, tenant_id: u64) -> u16 {
    shard_of(tenant_id, self.shard_cnt)
  }

  /// Persists one new job in its tenant shard under a held shard lease.
  ///
  /// The lease check, its optional renewal and the job row share one TSO and
  /// one transaction, so a takeover committed between the check and the write
  /// conflicts instead of letting a fenced worker inject a job.
  pub async fn submit(
    &self,
    job: &DdlJob,
    lease: &ShardLease<'_, B>,
    budget: TimeoutBudget,
  ) -> Result<u16> {
    let shard = self.shard_of(job.tenant_id);
    if shard != lease.shard {
      return Err(Error::LeaseLost);
    }
    let ts = self.backend.tso().await?;
    let mut mutation_li = self
      .lease_fence_mutation_li(lease, ts, true, budget)
      .await?;
    let key = active_key(shard, job.job_id, job.tenant_id);
    mutation_li.push(MutationEntry::put(&key, &job.encode()?).with_assertion(Assertion::NotExist));
    match commit_mutation_li_at(&self.backend, mutation_li, ts, budget).await {
      Ok(_) => Ok(shard),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Err(Error::LeaseLost),
      Err(err) => Err(err),
    }
  }

  /// Claims the first active job of one shard as `Running`.
  ///
  /// The claim reads and prewrites at the same timestamp, so two workers that
  /// raced on the same head row cannot both observe `Pending`.
  pub async fn next(&self, shard: u16, budget: TimeoutBudget) -> Result<Option<DdlJob>> {
    let ts = self.backend.tso().await?;
    let pair_li = self
      .scan_range_at(active_range(shard), 1, ts, budget)
      .await?;
    let Some((key, raw)) = pair_li.into_iter().next() else {
      return Ok(None);
    };
    let mut job = DdlJob::decode(&raw)?;
    if job.state == DdlJobState::Pending {
      job.state = DdlJobState::Running;
      match commit_mutation_li_at(
        &self.backend,
        vec![MutationEntry::put(&key, &job.encode()?).with_assertion(Assertion::Exist)],
        ts,
        budget,
      )
      .await
      {
        Ok(_) => {}
        Err(Error::Kv(err)) if is_cas_conflict(&err) => return Ok(None),
        Err(err) => return Err(err),
      }
    }
    Ok(Some(job))
  }

  /// Loads every active job of one shard in queue order.
  pub async fn pending(&self, shard: u16, budget: TimeoutBudget) -> Result<Vec<DdlJob>> {
    self.scan_job_li(active_range(shard), budget).await
  }

  /// Loads every archived job of one shard in queue order.
  pub async fn history(&self, shard: u16, budget: TimeoutBudget) -> Result<Vec<DdlJob>> {
    self.scan_job_li(archive_range(shard), budget).await
  }

  /// Persists the resumable cursor of one running job.
  ///
  /// The lease check, an optional renewal and the cursor write share one TSO
  /// and one transaction, so a periodic checkpoint costs one round trip instead
  /// of three. Long online builds therefore never let the default five-second
  /// lease expire while they are still making progress.
  pub async fn checkpoint(
    &self,
    job: &DdlJob,
    lease: &ShardLease<'_, B>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if self.shard_of(job.tenant_id) != lease.shard {
      return Err(Error::LeaseLost);
    }
    let ts = self.backend.tso().await?;
    let mut mutation_li = self
      .lease_fence_mutation_li(lease, ts, true, budget)
      .await?;
    let key = active_key(lease.shard, job.job_id, job.tenant_id);
    mutation_li.push(MutationEntry::put(&key, &job.encode()?).with_assertion(Assertion::Exist));
    match commit_mutation_li_at(&self.backend, mutation_li, ts, budget).await {
      Ok(_) => Ok(()),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Err(Error::LeaseLost),
      Err(err) => Err(err),
    }
  }

  /// Archives one job after its terminal state was published.
  ///
  /// The lease is fenced in the same transaction as the move, so a worker
  /// whose shard was taken over cannot archive a job the new owner resumed.
  pub async fn archive(
    &self,
    job: &DdlJob,
    lease: &ShardLease<'_, B>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let shard = self.shard_of(job.tenant_id);
    if shard != lease.shard {
      return Err(Error::LeaseLost);
    }
    let ts = self.backend.tso().await?;
    let mut mutation_li = self
      .lease_fence_mutation_li(lease, ts, false, budget)
      .await?;
    let active = active_key(shard, job.job_id, job.tenant_id);
    let archive = archive_key(shard, job.job_id, job.tenant_id);
    let mut terminal = job.clone();
    if !terminal.state.is_terminal() {
      terminal.state = DdlJobState::Done;
    }
    mutation_li.push(MutationEntry::delete(&active).with_assertion(Assertion::Exist));
    mutation_li
      .push(MutationEntry::put(&archive, &terminal.encode()?).with_assertion(Assertion::NotExist));
    match commit_mutation_li_at(&self.backend, mutation_li, ts, budget).await {
      Ok(_) => Ok(()),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Err(Error::LeaseLost),
      Err(err) => Err(err),
    }
  }

  /// Re-reads the durable lease at a fresh timestamp and checks its owner.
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
    let ts = self.backend.tso().await?;
    let Some(current) = self.read_lease(lease.shard, ts, budget).await? else {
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
  /// and the write share one timestamp, and the write asserts existence: a
  /// worker that already lost the shard conflicts instead of stealing it back.
  async fn renew_lease(&self, lease: &ShardLease<'_, B>, budget: TimeoutBudget) -> Result<()> {
    if !eq(lease.queue, self) {
      return Err(Error::LeaseLost);
    }
    let key = anydb_catalog::ddl_shard_lease_key(lease.shard);
    let ts = self.backend.tso().await?;
    let now_ms = tso_physical_ms(ts);
    let Some(current) = self.read_lease(lease.shard, ts, budget).await? else {
      return Err(Error::LeaseLost);
    };
    // An expired row still owned by this epoch is renewable; a committed
    // takeover always changes the owner or bumps the epoch and is rejected
    // here, so the extension cannot steal a shard another worker now owns.
    if current.owner_id != self.owner_id || current.lease_epoch != lease.lease_epoch {
      return Err(Error::LeaseLost);
    }
    if current.expire_ts_ms.saturating_sub(now_ms) > self.lease_ttl_ms / 2 {
      return Ok(());
    }
    let next = DdlLease {
      expire_ts_ms: now_ms.saturating_add(self.lease_ttl_ms),
      ..current
    };
    match commit_mutation_li_at(
      &self.backend,
      vec![MutationEntry::put(&key, &next.encode()).with_assertion(Assertion::Exist)],
      ts,
      budget,
    )
    .await
    {
      Ok(_) => Ok(()),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Err(Error::LeaseLost),
      Err(err) => Err(err),
    }
  }

  /// Scans one range at an explicit snapshot timestamp.
  async fn scan_range_at(
    &self,
    range: KeyRange,
    limit: u32,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let begin = range.begin.as_key().map(<[u8]>::to_vec).unwrap_or_default();
    let end = range.end.as_key().map(<[u8]>::to_vec).unwrap_or_default();
    Ok(
      self
        .backend
        .scan(ScanReq {
          begin,
          end,
          limit,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: crate::INTERNAL_DDL_SOURCE,
          budget,
          now: Instant::now(),
        })
        .await?,
    )
  }

  /// Pages through every job of one range.
  async fn scan_job_li(&self, range: KeyRange, budget: TimeoutBudget) -> Result<Vec<DdlJob>> {
    let begin = range.begin.as_key().map(<[u8]>::to_vec).unwrap_or_default();
    let end = range.end.as_key().map(<[u8]>::to_vec).unwrap_or_default();
    let mut cursor = begin;
    let mut out = Vec::new();
    loop {
      let ts = self.backend.tso().await?;
      let pair_li = self
        .backend
        .scan(ScanReq {
          begin: cursor.clone(),
          end: end.clone(),
          limit: JOB_PAGE,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: crate::INTERNAL_DDL_SOURCE,
          budget,
          now: Instant::now(),
        })
        .await?;
      let Some(last) = pair_li.last().map(|(key, _)| key.clone()) else {
        break;
      };
      let full_page = pair_li.len() == JOB_PAGE as usize;
      for (_, raw) in pair_li {
        out.push(DdlJob::decode(&raw)?);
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
    Ok(out)
  }
}

/// Commits mutations computed from the snapshot at `start_ts`.
pub(crate) async fn commit_mutation_li_at<B: KvClient>(
  backend: &B,
  mutation_li: Vec<MutationEntry>,
  start_ts: u64,
  budget: TimeoutBudget,
) -> Result<u64> {
  let Some(primary) = mutation_li.first().map(|entry| entry.key.clone()) else {
    return Ok(backend.tso().await?);
  };
  anydb_catalog::commit_mutation_li_at(
    backend,
    start_ts,
    mutation_li,
    &primary,
    budget,
    "internal_ddl",
  )
  .await
  .map_err(into_error)
}

/// Maps a storage-client failure into the DDL error surface.
fn into_error(err: KvError) -> Error {
  Error::Kv(err)
}

/// Bounds-checked reader over a job value.
struct Cursor<'a> {
  raw: &'a [u8],
  pos: usize,
}

impl<'a> Cursor<'a> {
  fn new(raw: &'a [u8]) -> Self {
    Self { raw, pos: 0 }
  }

  fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self
      .pos
      .checked_add(len)
      .ok_or(Error::InvalidJob("length"))?;
    let raw = self
      .raw
      .get(self.pos..end)
      .ok_or(Error::InvalidJob("truncated"))?;
    self.pos = end;
    Ok(raw)
  }

  fn u8(&mut self) -> Result<u8> {
    Ok(self.take(1)?[0])
  }

  fn u32(&mut self) -> Result<u32> {
    let raw = self.take(4)?;
    let mut buf = [0_u8; 4];
    buf.copy_from_slice(raw);
    Ok(u32::from_be_bytes(buf))
  }

  fn u64(&mut self) -> Result<u64> {
    let raw = self.take(8)?;
    let mut buf = [0_u8; 8];
    buf.copy_from_slice(raw);
    Ok(u64::from_be_bytes(buf))
  }

  fn is_empty(&self) -> bool {
    self.pos == self.raw.len()
  }
}
