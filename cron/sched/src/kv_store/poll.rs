//! Per-tenant transactions for due jobs and expired run leases.

use std::{cell::Cell, collections::BTreeMap};

use anydb_spi_cron::{CronClaimReq, CronErr, CronJobMeta, CronResult, CronRunRecord};
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_rel::{
  IndexRange, KeyTag, RelErr, RelKey, ShardKey, index_range_bounds, non_unique_index_key,
  prefix_upper, row_to_job, row_to_run, try_encode_spi_key_col,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{Datum, IndexId, TableId, TenantId};
use ordkey::{decode_i64_arr, decode_u64_arr, next_key};

use super::{KvCronStore, keep_earliest};
use crate::{
  codec::{check_job_contract, is_lease_conflict, map_rel_err},
  discovery::retire_expired_orphans,
  kv_rel::{
    CronKvTxn, IDX_JOB_DUE, IDX_RUN_STATE_LEASE, JobRowKey, RUN_STATE_ORPHANED, RUN_STATE_RUNNING,
    RunRowKey, range_job_due_latest, range_run_state_lease_latest,
  },
};

pub(super) type ExpiredKey = (u64, u64, u64, i64);

#[derive(Clone, Copy, Default)]
pub(super) struct ExpiredCursor {
  pub(super) after: Option<ExpiredKey>,
  pub(super) next: Option<ExpiredKey>,
}

impl ExpiredCursor {
  pub(super) fn rank(&self, key: ExpiredKey) -> (bool, ExpiredKey) {
    (self.after.is_some_and(|after| key <= after), key)
  }

  // A failed takeover and a locked scan page can both require a retry.
  // Advance to the first such key in the suffix, then wrap once exhausted.
  pub(super) fn resume_after(&mut self, key: ExpiredKey) {
    if self.after.is_none_or(|after| key > after) && self.next.is_none_or(|next| key < next) {
      self.next = Some(key);
    }
  }
}

#[derive(Clone, Copy)]
struct IndexTarget {
  table: TableId,
  index: IndexId,
  fixed: bool,
}

// The non-unique handle disambiguates equal times in one tenant. Use the
// relation codec for both single-column and composite primary keys.
fn split_index(
  range: &IndexRange,
  target: IndexTarget,
  tenant: u64,
  (time, tid): (Datum<'_>, u64),
  pk: &impl RelKey,
) -> CronResult<Option<Vec<u8>>> {
  let mut key = range.start.clone();
  try_encode_spi_key_col(&[time], &mut key).map_err(map_rel_err)?;
  if tenant < tid {
    key = prefix_upper(&key).map_err(map_rel_err)?;
  } else if tenant == tid {
    let shard = range.shard.as_slice();
    let physical = non_unique_index_key(
      true,
      shard,
      target.table,
      target.index,
      target.fixed,
      (&key, pk.to_handle().as_slice()),
    )
    .map_err(map_rel_err)?;
    let (prefix, _) = index_range_bounds(
      true,
      shard,
      target.table,
      target.index,
      (false, target.fixed),
      (&[], &[]),
    )
    .map_err(map_rel_err)?;
    let suffix = physical
      .as_slice()
      .strip_prefix(prefix.as_slice())
      .ok_or_else(|| CronErr::Store("invalid cron index prefix".into()))?;
    key = next_key(suffix);
  }
  Ok((key < range.end).then_some(key))
}

fn index_time(key: &[u8], tag: KeyTag) -> CronResult<[u8; 8]> {
  let Some((prefix, time)) = key.split_last_chunk::<8>() else {
    return Err(CronErr::Store("truncated cron index key".into()));
  };
  if prefix.last() != Some(&(tag as u8)) {
    return Err(CronErr::Store("invalid cron time tag".into()));
  }
  Ok(*time)
}

type DueKey = (i64, u64, u64);

fn due_key(job: &CronJobMeta) -> DueKey {
  (job.next_fire_sec, job.tenant_id.get(), job.job_id.get())
}

// A locked claim and a duplicate can occupy separate pages. Both need to
// advance the cursor so a later candidate eventually reaches the scheduler.
#[derive(Clone, Copy, Default)]
pub(super) enum DueCursor {
  #[default]
  Start,
  PageEnd(DueKey),
  Resume(DueKey),
}

impl DueCursor {
  pub(super) fn on_skipped_claim(self, req: &CronClaimReq) -> Self {
    match self {
      Self::PageEnd(key) if (req.fire_sec, req.tenant_id.get(), req.job_id.get()) <= key => {
        Self::Resume(key)
      }
      _ => self,
    }
  }
}

pub(super) struct DuePage {
  now_sec: i64,
  limit: usize,
  after: Option<DueKey>,
  job: BTreeMap<(bool, DueKey), CronJobMeta>,
  blocked: Option<(bool, DueKey)>,
}

impl DuePage {
  pub(super) fn new(now_sec: i64, limit: usize, cursor: DueCursor) -> Self {
    let after = match cursor {
      DueCursor::Resume(key) => Some(key),
      _ => None,
    };
    Self {
      now_sec,
      limit,
      after,
      job: BTreeMap::new(),
      blocked: None,
    }
  }

  fn split(&self, tenant: u64, range: &IndexRange) -> CronResult<Option<Vec<u8>>> {
    let Some((sec, tid, job_id)) = self.after else {
      return Ok(None);
    };
    split_index(
      range,
      IndexTarget {
        table: sys_table_id::CRON_JOB,
        index: IDX_JOB_DUE,
        fixed: true,
      },
      tenant,
      (Datum::Int8(sec), tid),
      &JobRowKey {
        tenant_id: tid,
        job_id,
      },
    )
  }

  fn record_lock(&mut self, key: &[u8], pk: &JobRowKey) -> CronResult<()> {
    let key = (
      decode_i64_arr(index_time(key, KeyTag::Int8)?),
      pk.tenant_id,
      pk.job_id,
    );
    let rank = self.rank(key);
    if self.blocked.is_none_or(|prior| rank < prior) {
      self.blocked = Some(rank);
    }
    Ok(())
  }

  fn rank(&self, key: DueKey) -> (bool, DueKey) {
    (self.after.is_some_and(|end| key <= end), key)
  }

  fn push(&mut self, job: CronJobMeta) {
    // Keep previously visited candidates as fallback without rereading any key.
    let rank = self.rank(due_key(&job));
    keep_earliest(&mut self.job, self.limit, rank, job);
  }

  async fn read_band<S: KvStore>(
    &mut self,
    txn: &CronKvTxn<'_, S>,
    tenant_id: TenantId,
    range: &IndexRange,
  ) -> CronResult<usize> {
    let hit_li = txn.range_job_due(range).await.map_err(map_rel_err)?;
    let count = hit_li.len();
    for (key, handle) in hit_li {
      let mut pk = JobRowKey::decode(handle.as_slice()).map_err(map_rel_err)?;
      pk.tenant_id = tenant_id.get();
      match txn.get_job(&pk).await.map_err(map_rel_err) {
        Ok(Some(row)) if row.enabled && row.next_fire_sec <= self.now_sec => {
          self.push(row_to_job(&row).and_then(check_job_contract)?)
        }
        Ok(_) => {}
        Err(CronErr::KeyLocked) => self.record_lock(&key, &pk)?,
        Err(err) => return Err(err),
      }
    }
    Ok(count)
  }

  pub(super) fn finish(
    self,
    cursor: &Cell<DueCursor>,
    scan_locked: bool,
  ) -> CronResult<Vec<CronJobMeta>> {
    let mut job_li: Vec<_> = self.job.into_values().collect();
    if let Some(end) = self.after {
      // Restore the global execution order across the wrap point.
      let split = job_li.partition_point(|job| due_key(job) > end);
      job_li.rotate_left(split);
    }
    if job_li.len() == self.limit
      && let Some(last) = job_li.last()
    {
      let key = due_key(last);
      cursor.set(if let Some(blocked) = self.blocked {
        // A locked primary row used up a tenant's scan slot before it
        // reached the merge. Do not jump over its unseen successors.
        let end = (self.after.is_some_and(|after| key <= after), key);
        DueCursor::Resume(blocked.min(end).1)
      } else {
        DueCursor::PageEnd(key)
      });
    } else if let Some((_, key)) = self.blocked {
      cursor.set(DueCursor::Resume(key));
    }
    if job_li.is_empty() && (scan_locked || self.blocked.is_some()) {
      return Err(CronErr::KeyLocked);
    }
    Ok(job_li)
  }
}

impl<S: KvStore + Clone> KvCronStore<S> {
  pub(super) async fn poll_due_tenant(
    &self,
    tenant_id: TenantId,
    page: &mut DuePage,
  ) -> CronResult<()> {
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut start = Vec::new();
    try_encode_spi_key_col(
      &[Datum::Uint8(tenant_id.get()), Datum::Bool(true)],
      &mut start,
    )
    .map_err(map_rel_err)?;
    let end = if let Some(next_sec) = page.now_sec.checked_add(1) {
      let mut buf = Vec::new();
      try_encode_spi_key_col(
        &[
          Datum::Uint8(tenant_id.get()),
          Datum::Bool(true),
          Datum::Int8(next_sec),
        ],
        &mut buf,
      )
      .map_err(map_rel_err)?;
      buf
    } else {
      ordkey::prefix_end(&start)
        .ok_or_else(|| CronErr::Store(Box::from("invalid due scan upper bound")))?
    };
    let mut range = IndexRange::forward(shard, start, end, page.limit);
    let split = page.split(tenant_id.get(), &range)?;

    // Skip the transaction when no due candidate is visible at LATEST.
    let mut probe = IndexRange::forward(
      range.shard.clone(),
      range.start.clone(),
      range.end.clone(),
      1,
    );
    if let Some(split) = &split {
      probe.start.clone_from(split);
    }
    let mut probe_li = range_job_due_latest(&self.kv, &probe)
      .await
      .map_err(map_rel_err)?;
    if probe_li.is_empty()
      && let Some(split) = &split
    {
      probe.start.clone_from(&range.start);
      probe.end.clone_from(split);
      probe_li = range_job_due_latest(&self.kv, &probe)
        .await
        .map_err(map_rel_err)?;
    }
    if probe_li.is_empty() {
      return Ok(());
    }

    let txn = CronKvTxn::begin(&self.kv).await.map_err(map_rel_err)?;
    let read = async {
      if let Some(split) = &split {
        let tail = IndexRange::forward(
          range.shard.clone(),
          split.clone(),
          range.end.clone(),
          range.limit,
        );
        let fetched = page.read_band(&txn, tenant_id, &tail).await?;
        range.limit -= fetched;
        range.end = split.clone();
      }
      if range.limit > 0 {
        page.read_band(&txn, tenant_id, &range).await?;
      }
      Ok(())
    }
    .await;
    txn.rollback().await.map_err(map_rel_err)?;
    read
  }

  pub(super) async fn poll_expired_run_tenant(
    &self,
    tenant_id: TenantId,
    now_ms: u64,
    limit: usize,
    batch_limit: usize,
    cursor: &mut ExpiredCursor,
  ) -> CronResult<Vec<(u64, CronRunRecord)>> {
    retire_expired_orphans(self, tenant_id, now_ms, batch_limit).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut start = Vec::new();
    try_encode_spi_key_col(
      &[
        Datum::Uint8(tenant_id.get()),
        Datum::Uint1(RUN_STATE_RUNNING),
      ],
      &mut start,
    )
    .map_err(map_rel_err)?;
    let end = if let Some(next_ms) = now_ms.checked_add(1) {
      let mut buf = Vec::new();
      try_encode_spi_key_col(
        &[
          Datum::Uint8(tenant_id.get()),
          Datum::Uint1(RUN_STATE_RUNNING),
          Datum::Uint8(next_ms),
        ],
        &mut buf,
      )
      .map_err(map_rel_err)?;
      buf
    } else {
      ordkey::prefix_end(&start)
        .ok_or_else(|| CronErr::Store(Box::from("invalid expired scan upper bound")))?
    };

    let range = IndexRange::forward(shard, start, end, batch_limit);
    let split = if let Some((ms, tid, job_id, fire_sec)) = cursor.after {
      split_index(
        &range,
        IndexTarget {
          table: sys_table_id::CRON_RUN,
          index: IDX_RUN_STATE_LEASE,
          fixed: false,
        },
        tenant_id.get(),
        (Datum::Uint8(ms), tid),
        &RunRowKey {
          tenant_id: tid,
          job_id,
          fire_sec,
        },
      )?
    } else {
      None
    };

    // Skip the write transaction entirely when no expired lease is visible at LATEST.
    let mut probe = range.clone();
    if let Some(split) = &split {
      probe.start.clone_from(split);
    }
    let mut probe_li = range_run_state_lease_latest(&self.kv, &probe)
      .await
      .map_err(map_rel_err)?;
    if probe_li.is_empty()
      && let Some(split) = &split
    {
      probe.start.clone_from(&range.start);
      probe.end.clone_from(split);
      probe_li = range_run_state_lease_latest(&self.kv, &probe)
        .await
        .map_err(map_rel_err)?;
    }
    if probe_li.is_empty() {
      return Ok(Vec::new());
    }

    let mut conflict_attempt = 0usize;
    loop {
      let mut txn = CronKvTxn::begin(&self.kv).await.map_err(map_rel_err)?;
      let mut band = range.clone();
      if let Some(split) = &split {
        band.start.clone_from(split);
      }
      let mut hit_li = txn
        .range_run_state_lease(&band)
        .await
        .map_err(map_rel_err)?;
      if hit_li.is_empty()
        && let Some(split) = &split
      {
        band.start.clone_from(&range.start);
        band.end.clone_from(split);
        hit_li = txn
          .range_run_state_lease(&band)
          .await
          .map_err(map_rel_err)?;
      }
      let fetched = hit_li.len();
      let mut tenant_expired: Vec<(u64, CronRunRecord)> = Vec::new();
      let mut mutated = false;
      let mut locked = false;
      let mut locked_end = None;
      for (i, (key, handle)) in hit_li.into_iter().enumerate() {
        let mut pk = RunRowKey::decode(handle.as_slice()).map_err(map_rel_err)?;
        pk.tenant_id = tenant_id.get();
        let read = async {
          let Some(row) = txn.get_run(&pk).await? else {
            return Ok(None);
          };
          if row.state != RUN_STATE_RUNNING || row.lease_until_ms > now_ms {
            return Ok(None);
          }
          let is_live = txn
            .get_job(&JobRowKey {
              tenant_id: tenant_id.get(),
              job_id: row.job_id,
            })
            .await?
            .is_some();
          Ok(Some((row, is_live)))
        }
        .await;
        let (mut row, is_live) = match read.map_err(map_rel_err) {
          Ok(Some(row)) => row,
          Ok(None) => continue,
          Err(CronErr::KeyLocked) => {
            locked = true;
            if i + 1 == batch_limit {
              let ms = decode_u64_arr(index_time(&key, KeyTag::Uint8)?);
              locked_end = Some((ms, pk.tenant_id, pk.job_id, pk.fire_sec));
            }
            continue;
          }
          Err(err) => return Err(err),
        };
        if is_live {
          let lease_ms = row.lease_until_ms;
          tenant_expired.push((lease_ms, row_to_run(&row)?));
          if tenant_expired.len() >= limit {
            break;
          }
        } else {
          // Transition orphan expired run to terminal RUN_STATE_ORPHANED inside the same txn so it
          // leaves the Running slice of IDX_RUN_STATE_LEASE without deleting history.
          row.state = RUN_STATE_ORPHANED;
          row.finished_sec = now_ms.saturating_div(1000).min(i64::MAX as u64) as i64;
          row.lease_until_ms = 0;
          if row.err_msg.is_none() {
            row.err_msg = Some(String::from("orphaned"));
          }
          if row.return_message.is_empty() {
            row.return_message = String::from("orphaned");
          }
          txn.put_run(&row).await.map_err(map_rel_err)?;
          mutated = true;
        }
      }
      if mutated {
        match txn.commit().await {
          Ok(_) => {
            if tenant_expired.len() < limit && fetched == batch_limit {
              conflict_attempt = 0;
              continue;
            }
          }
          Err(RelErr::Kv(kv)) if matches!(kv.as_ref(), KvErr::KeyLocked) => {
            return Err(CronErr::KeyLocked);
          }
          Err(err) if is_lease_conflict(&err) && conflict_attempt < 3 => {
            conflict_attempt += 1;
            continue;
          }
          Err(err) if is_lease_conflict(&err) => return Ok(Vec::new()),
          Err(err) => return Err(map_rel_err(err)),
        }
      } else {
        txn.rollback().await.map_err(map_rel_err)?;
      }
      if locked && tenant_expired.is_empty() {
        // Select the earliest exhausted page so no blocked tenant can make
        // us jump over another tenant's unread lease. Wrap after the suffix.
        if let Some(end) = locked_end {
          cursor.resume_after(end);
        }
        return Err(CronErr::KeyLocked);
      }
      return Ok(tenant_expired);
    }
  }
}
