//! Sharded per-tenant DDL queue.
//!
//! `DdlJob` rows live in `SYS_DDL_JOB`, partitioned by `hash64(tenant_id)` into
//! independent shards. Two tenants on different shards drain their queues with
//! separate keys, so no global lock or hot row exists.

use std::{cell::RefCell, time::Instant};

use anydb_base::{KeyRange, TimeoutBudget, strinc};
use anydb_kv::{
  CommitReq, DEFAULT_LOCK_TTL_MS, KvClient, MutationEntry, PrewriteReq, ReadMode, RollbackReq,
  ScanReq,
};
use anydb_tuple::{TABLE_PREFIX, encode_i64};
use hipstr::LocalHipStr;
use ihash::{HashSet, HashSetExt, hash64};

use crate::error::{Error, Result};

/// System table holding the sharded DDL queue.
pub const SYS_DDL_JOB: i64 = 8;
/// Default number of independent tenant shards.
pub const DEFAULT_DDL_SHARD_CNT: u16 = 64;
/// Largest supported shard count.
pub const MAX_DDL_SHARD_CNT: u16 = 1_024;

/// Row marker of one DDL job.
const JOB_ROW_TAG: u8 = b'j';
/// Record marker shared with the catalog layout.
const RECORD_MARKER: [u8; 2] = *b"_r";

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
  /// Finished with an error and left for inspection.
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
}

/// One queued DDL operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DdlJob {
  /// Monotonic job identifier.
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
  /// Opaque operation payload.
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
    let mut out = Vec::with_capacity(41 + self.payload.len());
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
}

/// Deterministic shard of one tenant.
pub fn shard_of(tenant_id: u64, shard_cnt: u16) -> u16 {
  let shard_cnt = u64::from(shard_cnt.max(1));
  (hash64(&tenant_id.to_be_bytes()) % shard_cnt) as u16
}

/// Key of one DDL job row.
pub fn job_key(shard: u16, tenant_id: u64, job_id: u64) -> Vec<u8> {
  let mut out = shard_prefix(shard);
  out.extend_from_slice(&tenant_id.to_be_bytes());
  out.extend_from_slice(&job_id.to_be_bytes());
  out
}

/// Prefix covering every job of one shard.
pub fn shard_prefix(shard: u16) -> Vec<u8> {
  let mut out = Vec::with_capacity(11 + 1 + 2);
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(SYS_DDL_JOB));
  out.extend_from_slice(&RECORD_MARKER);
  out.push(JOB_ROW_TAG);
  out.extend_from_slice(&shard.to_be_bytes());
  out
}

/// Range covering every job of one shard.
pub fn shard_range(shard: u16) -> KeyRange {
  let prefix = shard_prefix(shard);
  match strinc(&prefix) {
    Some(end) => KeyRange::new(&prefix, end),
    None => KeyRange::prefix_range(&prefix),
  }
}

/// One shard leased by a worker.
pub struct ShardLease<'a, B: KvClient> {
  queue: &'a DdlQueue<B>,
  shard: u16,
}

impl<B: KvClient> ShardLease<'_, B> {
  /// Leased shard identifier.
  #[inline]
  pub const fn shard(&self) -> u16 {
    self.shard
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
  busy: RefCell<HashSet<u16>>,
}

impl<B: KvClient> DdlQueue<B> {
  /// Creates a queue with an explicit shard count.
  pub fn new(backend: B, shard_cnt: u16) -> Result<Self> {
    if shard_cnt == 0 || shard_cnt > MAX_DDL_SHARD_CNT {
      return Err(Error::BadShardCount);
    }
    Ok(Self {
      backend,
      shard_cnt,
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

  /// Persists one job in its tenant shard.
  pub async fn submit(&self, job: &DdlJob) -> Result<u16> {
    let shard = self.shard_of(job.tenant_id);
    let key = job_key(shard, job.tenant_id, job.job_id);
    commit_mutation_li(
      &self.backend,
      vec![MutationEntry::put(&key, &job.encode()?)],
      TimeoutBudget::empty(),
    )
    .await?;
    Ok(shard)
  }

  /// Loads the first pending job of one shard.
  pub async fn next(&self, shard: u16) -> Result<Option<DdlJob>> {
    Ok(self.scan_shard(shard, 1).await?.into_iter().next())
  }

  /// Loads every job of one shard in key order.
  pub async fn pending(&self, shard: u16) -> Result<Vec<DdlJob>> {
    self.scan_shard(shard, u32::MAX).await
  }

  /// Removes one finished job.
  pub async fn complete(&self, job: &DdlJob) -> Result<()> {
    let shard = self.shard_of(job.tenant_id);
    let key = job_key(shard, job.tenant_id, job.job_id);
    commit_mutation_li(
      &self.backend,
      vec![MutationEntry::delete(&key)],
      TimeoutBudget::empty(),
    )
    .await?;
    Ok(())
  }

  /// Leases one shard for a worker without blocking another shard.
  pub fn try_lease(&self, shard: u16) -> Option<ShardLease<'_, B>> {
    if shard >= self.shard_cnt {
      return None;
    }
    if self.busy.borrow_mut().insert(shard) {
      Some(ShardLease { queue: self, shard })
    } else {
      None
    }
  }

  /// Whether a shard is currently leased.
  pub fn is_busy(&self, shard: u16) -> bool {
    self.busy.borrow().contains(&shard)
  }

  /// Scans one shard prefix.
  async fn scan_shard(&self, shard: u16, limit: u32) -> Result<Vec<DdlJob>> {
    if shard >= self.shard_cnt {
      return Err(Error::BadShardCount);
    }
    let range = shard_range(shard);
    let begin = range.begin.as_key().map(<[u8]>::to_vec).unwrap_or_default();
    let end = range.end.as_key().map(<[u8]>::to_vec).unwrap_or_default();
    let now = Instant::now();
    let ts = self.backend.tso().await?;
    let pair_li = self
      .backend
      .scan(ScanReq {
        begin,
        end,
        limit,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: LocalHipStr::from("internal_ddl"),
        budget: TimeoutBudget::empty(),
        now,
      })
      .await?;
    let mut out = Vec::with_capacity(pair_li.len());
    for (_, value) in pair_li {
      out.push(DdlJob::decode(&value)?);
    }
    Ok(out)
  }
}

/// Commits one batch of logical mutations and returns the commit timestamp.
///
/// Every catalog DDL mutation goes through this helper, so the metadata row and
/// the catalog epoch share one TiKV commit timestamp with any data mutations of
/// the same transaction.
pub(crate) async fn commit_mutation_li<B: KvClient>(
  backend: &B,
  mutation_li: Vec<MutationEntry>,
  budget: TimeoutBudget,
) -> Result<u64> {
  if mutation_li.is_empty() {
    return Ok(backend.tso().await?);
  }
  let start_ts = backend.tso().await?;
  commit_mutation_li_at(backend, mutation_li, start_ts, budget).await
}

/// Commits mutations that were computed from the snapshot at `start_ts`.
///
/// Reusing the scan timestamp makes concurrent DML between the scan and the
/// prewrite surface as `KvError::Conflict` instead of being silently
/// overwritten.
pub(crate) async fn commit_mutation_li_at<B: KvClient>(
  backend: &B,
  mutation_li: Vec<MutationEntry>,
  start_ts: u64,
  budget: TimeoutBudget,
) -> Result<u64> {
  let Some(primary) = mutation_li.first().map(|entry| entry.key.clone()) else {
    return Ok(backend.tso().await?);
  };
  let key_li: Vec<Vec<u8>> = mutation_li.iter().map(|entry| entry.key.clone()).collect();
  let txn_size = key_li.len() as u64;
  let now = Instant::now();
  let prewrite = match backend
    .prewrite(PrewriteReq {
      mutation_li,
      primary: primary.clone(),
      secondary_li: Vec::new(),
      start_ts,
      lock_ttl: DEFAULT_LOCK_TTL_MS,
      txn_size,
      min_commit_ts: 0,
      try_one_pc: true,
      use_async_commit: false,
      max_commit_ts: 0,
      for_update_ts: 0,
      txn_source: 0,
      budget,
      now,
      request_source: Some("internal_ddl".into()),
    })
    .await
  {
    Ok(prewrite) => prewrite,
    Err(err) => {
      rollback_key_li(backend, &key_li, start_ts, budget, now).await;
      return Err(err.into());
    }
  };
  // One-phase commit already applied the batch at `one_pc_commit_ts`.
  if prewrite.one_pc_commit_ts != 0 {
    return Ok(prewrite.one_pc_commit_ts);
  }
  let commit_ts = match backend.tso().await {
    Ok(ts) => ts.max(prewrite.min_commit_ts),
    Err(err) => {
      rollback_key_li(backend, &key_li, start_ts, budget, now).await;
      return Err(err.into());
    }
  };
  let commit = backend
    .commit(CommitReq {
      key_li: key_li.clone(),
      start_ts,
      commit_ts,
      primary,
      budget,
      now: Instant::now(),
      request_source: Some("internal_ddl".into()),
    })
    .await;
  if commit.is_err() {
    rollback_key_li(backend, &key_li, start_ts, budget, now).await;
  }
  commit?;
  Ok(commit_ts)
}

/// Persists one DDL job row in the default tenant shard.
pub(crate) async fn put_job<B: KvClient>(
  backend: &B,
  job: &DdlJob,
  budget: TimeoutBudget,
) -> Result<()> {
  let shard = shard_of(job.tenant_id, DEFAULT_DDL_SHARD_CNT);
  let key = job_key(shard, job.tenant_id, job.job_id);
  commit_mutation_li(
    backend,
    vec![MutationEntry::put(&key, &job.encode()?)],
    budget,
  )
  .await?;
  Ok(())
}

/// Best-effort release of the locks of one failed metadata transaction.
async fn rollback_key_li<B: KvClient>(
  backend: &B,
  key_li: &[Vec<u8>],
  start_ts: u64,
  budget: TimeoutBudget,
  now: Instant,
) {
  let _ = backend
    .rollback(RollbackReq {
      key_li: key_li.to_vec(),
      start_ts,
      for_update_ts: 0,
      budget,
      now,
    })
    .await;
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
