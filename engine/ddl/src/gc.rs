//! Range GC gated behind the PD 9 transaction safe point.
//!
//! A `TRUNCATE` or `DROP` only records the ranges that became unreachable and
//! returns; no SST is touched. A per-keyspace [`GcCoordinator`] installs a GC
//! barrier, advances the transaction safe point and drains a task only after
//! the resulting safe points passed the drop timestamp, so no reader or
//! replication slot can still observe it.

use std::time::Instant;

use anydb_base::{KeyBound, KeyRange, ScopeId, TimeoutBudget};
use anydb_catalog::{Catalog, FIRST_USER_PHYS_TABLE_ID, GcLease, gc_task_key, gc_task_prefix};
use anydb_kv::{GcBound, GcCoordinator, GcPd, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_store::{index_scope_range, row_scope_range};
use anydb_tuple::{TABLE_PREFIX, decode_i64, encode_i64};

use crate::{
  error::{Error, Result},
  job::commit_mutation_li,
};

/// One half-open logical range.
pub type GcRange = (Vec<u8>, Vec<u8>);

/// Smallest key strictly above every key starting with `prefix`.
///
/// Returns `None` only when every byte is `0xFF`, so `i64::MAX` never
/// overflows: its table prefix still has the leading `b't'` to increment.
pub fn prefix_next(prefix: &[u8]) -> Option<Vec<u8>> {
  let pos = prefix.iter().rposition(|byte| *byte != u8::MAX)?;
  let mut next = prefix[..=pos].to_vec();
  next[pos] += 1;
  Some(next)
}

/// Range `[b't' || encode_i64(table_id), prefix_next(...))` of one table.
///
/// The range covers records and every secondary index because both live below
/// the same table prefix. The last possible table ends at `b'u'`.
pub fn table_range(phys_table_id: i64) -> GcRange {
  let mut start = Vec::with_capacity(9);
  start.push(TABLE_PREFIX);
  start.extend_from_slice(&encode_i64(phys_table_id));
  let end = prefix_next(&start).unwrap_or_else(|| vec![TABLE_PREFIX + 1]);
  (start, end)
}

/// Row and index ranges of one Mode A scope.
pub fn scope_range_li(phys_table_id: i64, scope_id: u64, index_id_li: &[i64]) -> Vec<GcRange> {
  let mut out = Vec::with_capacity(1 + index_id_li.len());
  out.push(range_pair(&row_scope_range(
    phys_table_id,
    Some(ScopeId::new(scope_id)),
  )));
  for &index_id in index_id_li {
    out.push(range_pair(&index_scope_range(
      phys_table_id,
      index_id,
      Some(ScopeId::new(scope_id)),
    )));
  }
  out
}

/// Row and index ranges of one Mode B physical table.
pub fn physical_range_li(phys_table_id: i64, index_id_li: &[i64]) -> Vec<GcRange> {
  let mut out = Vec::with_capacity(1 + index_id_li.len());
  out.push(table_range(phys_table_id));
  for &index_id in index_id_li {
    out.push(range_pair(&index_scope_range(
      phys_table_id,
      index_id,
      None,
    )));
  }
  out
}

/// Validates a logical range before it can reach `unsafe_destroy_range`.
///
/// The backend repeats this guard; checking here keeps an invalid task out of
/// the queue entirely.
pub fn validate_range(start: &[u8], end: &[u8], min_phys_table_id: i64) -> Result<()> {
  if start.is_empty() || end.is_empty() || start >= end {
    return Err(Error::UnsafeRange("range must be a non-empty interval"));
  }
  // Every table key starts with `b't'`; `b'u'` is the first byte above the
  // whole table namespace. A larger bound would escape the guard below.
  if end > [TABLE_PREFIX + 1].as_slice() {
    return Err(Error::UnsafeRange("range end escapes the table namespace"));
  }
  let raw = start
    .strip_prefix(&[TABLE_PREFIX])
    .ok_or(Error::UnsafeRange("range does not start at a table"))?;
  let table = decode_i64(raw).map_err(|_| Error::UnsafeRange("malformed table key"))?;
  if table < min_phys_table_id {
    return Err(Error::UnsafeRange("range touches a reserved table"));
  }
  Ok(())
}

/// Magic header for persisted `SYS_GC_TASK` rows.
const GC_TASK_MAGIC: [u8; 4] = *b"GCTK";
/// Current persisted `SYS_GC_TASK` format version.
const GC_TASK_VERSION: u8 = 1;

/// One deferred range destruction task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcTask {
  /// Monotonic task identifier.
  pub task_id: u64,
  /// Tenant that owned the dropped object.
  pub tenant_id: u64,
  /// Commit timestamp of the catalog mutation that orphaned the ranges.
  pub drop_ts: u64,
  /// Physical table or shared template identifier.
  pub phys_table_id: i64,
  /// Mode A scope that became unreachable, when applicable.
  pub scope_id: Option<u64>,
  /// Logical ranges to destroy.
  pub range_li: Vec<GcRange>,
}

impl GcTask {
  /// Serializes one GC task for durable storage in `SYS_GC_TASK`.
  pub fn encode(&self) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(48);
    out.extend_from_slice(&GC_TASK_MAGIC);
    out.push(GC_TASK_VERSION);
    out.extend_from_slice(&self.task_id.to_le_bytes());
    out.extend_from_slice(&self.tenant_id.to_le_bytes());
    out.extend_from_slice(&self.drop_ts.to_le_bytes());
    out.extend_from_slice(&self.phys_table_id.to_le_bytes());
    match self.scope_id {
      Some(scope) => {
        out.push(1);
        out.extend_from_slice(&scope.to_le_bytes());
      }
      None => out.push(0),
    }
    let range_cnt =
      u32::try_from(self.range_li.len()).map_err(|_| Error::InvalidJob("too many GC ranges"))?;
    out.extend_from_slice(&range_cnt.to_le_bytes());
    for (start, end) in &self.range_li {
      let start_len =
        u32::try_from(start.len()).map_err(|_| Error::InvalidJob("GC start key too long"))?;
      let end_len =
        u32::try_from(end.len()).map_err(|_| Error::InvalidJob("GC end key too long"))?;
      out.extend_from_slice(&start_len.to_le_bytes());
      out.extend_from_slice(start);
      out.extend_from_slice(&end_len.to_le_bytes());
      out.extend_from_slice(end);
    }
    Ok(out)
  }

  /// Decodes one persisted `SYS_GC_TASK` row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() < 5 || raw[..4] != GC_TASK_MAGIC || raw[4] != GC_TASK_VERSION {
      return Err(Error::InvalidJob("malformed GC task header"));
    }
    let mut rest = &raw[5..];
    let take_u32 = |buf: &mut &[u8]| -> Result<u32> {
      let bytes: [u8; 4] = buf
        .get(..4)
        .ok_or(Error::InvalidJob("truncated GC task"))?
        .try_into()
        .map_err(|_| Error::InvalidJob("truncated GC task"))?;
      *buf = &buf[4..];
      Ok(u32::from_le_bytes(bytes))
    };
    let take_u64 = |buf: &mut &[u8]| -> Result<u64> {
      let bytes: [u8; 8] = buf
        .get(..8)
        .ok_or(Error::InvalidJob("truncated GC task"))?
        .try_into()
        .map_err(|_| Error::InvalidJob("truncated GC task"))?;
      *buf = &buf[8..];
      Ok(u64::from_le_bytes(bytes))
    };
    let task_id = take_u64(&mut rest)?;
    let tenant_id = take_u64(&mut rest)?;
    let drop_ts = take_u64(&mut rest)?;
    let phys_table_id = i64::from_le_bytes(take_u64(&mut rest)?.to_le_bytes());
    let has_scope = *rest
      .first()
      .ok_or(Error::InvalidJob("truncated GC task scope"))?;
    rest = &rest[1..];
    let scope_id = match has_scope {
      0 => None,
      1 => Some(take_u64(&mut rest)?),
      _ => return Err(Error::InvalidJob("invalid GC task scope tag")),
    };
    let range_cnt = take_u32(&mut rest)? as usize;
    let mut range_li = Vec::with_capacity(range_cnt.min(64));
    for _ in 0..range_cnt {
      let start_len = take_u32(&mut rest)? as usize;
      let start = rest
        .get(..start_len)
        .ok_or(Error::InvalidJob("truncated GC start key"))?
        .to_vec();
      rest = &rest[start_len..];
      let end_len = take_u32(&mut rest)? as usize;
      let end = rest
        .get(..end_len)
        .ok_or(Error::InvalidJob("truncated GC end key"))?
        .to_vec();
      rest = &rest[end_len..];
      range_li.push((start, end));
    }
    if !rest.is_empty() {
      return Err(Error::InvalidJob("trailing GC task bytes"));
    }
    Ok(Self {
      task_id,
      tenant_id,
      drop_ts,
      phys_table_id,
      scope_id,
      range_li,
    })
  }
}

/// Low-priority GC task queue.
#[derive(Debug, Clone, Default)]
pub struct GcQueue {
  task_li: Vec<GcTask>,
  next_id: u64,
  last_safe_point: u64,
}

impl GcQueue {
  /// Creates an empty queue.
  pub fn new() -> Self {
    Self::default()
  }

  /// Latest observed GC safe point applied during [`Self::drain`].
  #[inline]
  pub const fn last_safe_point(&self) -> u64 {
    self.last_safe_point
  }

  /// Reserves the next local monotonic task identifier and validates `range_li`.
  pub fn prepare_task(
    &mut self,
    tenant_id: u64,
    drop_ts: u64,
    phys_table_id: i64,
    scope_id: Option<u64>,
    range_li: Vec<GcRange>,
  ) -> Result<GcTask> {
    for (start, end) in &range_li {
      validate_range(start, end, FIRST_USER_PHYS_TABLE_ID)?;
    }
    self.next_id = self.next_id.saturating_add(1);
    Ok(GcTask {
      task_id: self.next_id,
      tenant_id,
      drop_ts,
      phys_table_id,
      scope_id,
      range_li,
    })
  }

  /// Records a task that was already committed atomically into `SYS_GC_TASK`.
  pub fn record_persisted(&mut self, task: GcTask) {
    self.next_id = self.next_id.max(task.task_id);
    if !self
      .task_li
      .iter()
      .any(|existing| existing.tenant_id == task.tenant_id && existing.task_id == task.task_id)
    {
      self.task_li.push(task);
    }
  }

  /// Enqueues one task after validating every range.
  pub fn enqueue(
    &mut self,
    tenant_id: u64,
    drop_ts: u64,
    phys_table_id: i64,
    scope_id: Option<u64>,
    range_li: Vec<GcRange>,
  ) -> Result<u64> {
    let task = self.prepare_task(tenant_id, drop_ts, phys_table_id, scope_id, range_li)?;
    let task_id = task.task_id;
    self.task_li.push(task);
    Ok(task_id)
  }

  /// Reloads every durable `SYS_GC_TASK` row into the local queue after restart.
  pub async fn load<B: KvClient>(&mut self, backend: &B) -> Result<usize> {
    let begin = gc_task_prefix();
    let end = prefix_next(&begin).unwrap_or_else(|| vec![TABLE_PREFIX + 1]);
    let ts = backend.tso().await?;
    let pair_li = backend
      .scan(ScanReq {
        begin,
        end,
        limit: u32::MAX,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: "internal_ddl".into(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    let mut loaded = 0;
    for (_, raw) in pair_li {
      let task = GcTask::decode(&raw)?;
      self.next_id = self.next_id.max(task.task_id);
      if !self
        .task_li
        .iter()
        .any(|existing| existing.tenant_id == task.tenant_id && existing.task_id == task.task_id)
      {
        self.task_li.push(task);
        loaded += 1;
      }
    }
    Ok(loaded)
  }

  /// Tasks still waiting for the safe point.
  #[inline]
  pub fn pending(&self) -> &[GcTask] {
    &self.task_li
  }

  /// Number of queued tasks.
  #[inline]
  pub fn len(&self) -> usize {
    self.task_li.len()
  }

  /// Whether no task is queued.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.task_li.is_empty()
  }

  /// Destroys every task whose `drop_ts` the safe point already passed.
  ///
  /// Returns the number of ranges destroyed. Ineligible tasks stay queued, so
  /// calling this before the safe point advances is a no-op.
  pub async fn drain<B: KvClient>(
    &mut self,
    coordinator: &GcCoordinator,
    backend: &B,
    safe_point: GcBound,
  ) -> Result<usize> {
    self.last_safe_point = self.last_safe_point.max(safe_point.gc_safe_point);
    let mut done = 0;
    let mut index = 0;
    while index < self.task_li.len() {
      let task = &self.task_li[index];
      if !safe_point.allows_destroy(task.drop_ts) {
        index += 1;
        continue;
      }
      let drop_ts = task.drop_ts;
      // Remove only after the destruction succeeded, so a transport failure
      // leaves the task queued for the next coordinator tick.
      coordinator
        .drain_destroy(backend, safe_point, drop_ts, &task.range_li)
        .await?;
      let key = gc_task_key(task.tenant_id, task.task_id);
      commit_mutation_li(
        backend,
        vec![MutationEntry::delete(&key)],
        TimeoutBudget::empty(),
      )
      .await?;
      done += self.task_li[index].range_li.len();
      self.task_li.remove(index);
    }
    Ok(done)
  }

  /// Acquires or renews the per-keyspace `SYS_GC_LEASE`.
  ///
  /// Only the lease holder calls [`GcCoordinator::advance`]. A live lease owned
  /// by another core is never stolen; an expired lease is fenced with a higher
  /// `lease_epoch`. The write is a transactional compare-and-set over the lease
  /// row the caller observed, so two cores that race on an expired lease cannot
  /// both install themselves as the new owner.
  pub async fn acquire_lease<B: KvClient>(
    catalog: &Catalog<B>,
    keyspace_id: u32,
    owner_core: u32,
    lease_epoch: u64,
    now_ts: u64,
    ttl_ms: u64,
  ) -> Result<bool> {
    let current = catalog.get_gc_lease(keyspace_id).await?;
    let next_epoch = match current {
      Some(lease) if lease.is_live(now_ts) && lease.owner_core != owner_core => return Ok(false),
      Some(lease) => lease.lease_epoch.max(lease_epoch).saturating_add(1),
      None => lease_epoch.max(1),
    };
    let next = GcLease {
      owner_core,
      lease_epoch: next_epoch,
      expire_ts: now_ts.saturating_add(ttl_ms),
    };
    Ok(
      catalog
        .compare_and_put_gc_lease(keyspace_id, current.as_ref(), next)
        .await?,
    )
  }

  /// Whether `owner_core` currently holds a live lease.
  pub async fn lease_held<B: KvClient>(
    catalog: &Catalog<B>,
    keyspace_id: u32,
    owner_core: u32,
    now_ts: u64,
  ) -> Result<bool> {
    Ok(
      catalog
        .get_gc_lease(keyspace_id)
        .await?
        .is_some_and(|lease| lease.is_live(now_ts) && lease.owner_core == owner_core),
    )
  }

  /// Advances the safe points through `pd` and then drains eligible tasks.
  pub async fn advance_and_drain<P: GcPd, B: KvClient>(
    &mut self,
    coordinator: &GcCoordinator,
    pd: &P,
    backend: &B,
    policy: GcAdvance,
  ) -> Result<usize> {
    let safe_point = coordinator
      .advance(pd, policy.lease_held, policy.candidate, policy.ttl)
      .await?;
    self.drain(coordinator, backend, safe_point).await
  }
}

/// Inputs of one safe-point advancement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcAdvance {
  /// Whether this core currently holds the `SYS_GC_LEASE` lease.
  pub lease_held: bool,
  /// Candidate safe point, normally the oldest live transaction timestamp.
  pub candidate: u64,
  /// GC barrier lease in seconds.
  pub ttl: i64,
}

/// Converts a range into the inclusive start and exclusive end scans take.
pub(crate) fn range_pair(range: &KeyRange) -> GcRange {
  let begin = match &range.begin {
    KeyBound::Included(key) => key.clone(),
    KeyBound::Excluded(key) => successor(key),
    KeyBound::Unbounded => Vec::new(),
  };
  let end = match &range.end {
    KeyBound::Included(key) => successor(key),
    KeyBound::Excluded(key) => key.clone(),
    KeyBound::Unbounded => Vec::new(),
  };
  (begin, end)
}

/// Smallest byte string strictly above `key`, used to make a bound exclusive.
fn successor(key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(key.len().saturating_add(1));
  out.extend_from_slice(key);
  out.push(0);
  out
}
