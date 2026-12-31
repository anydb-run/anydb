//! S3 bucket incarnation stock reconciliation and orphaned rollup retirement.

use core::result::Result as CoreResult;
use std::collections::VecDeque;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use anydb_obj_s3::{
  ObjectCurrentRecord, ObjectVersionRecord,
  key::{
    OBJ_OBJECT_CURRENT, OBJ_OBJECT_VERSION, OBJ_PREFIX, ObjKey as S3ObjKey, bucket_object_range,
    decode_obj_key,
  },
};
use anydb_rel_sys::USAGE_ROLLUP_SCHEMA;
use anydb_s3_gateway::USAGE_HOUR_MS;
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_rel::{colocated_tenant_row_prefix, rel_colocated_domain_range};
use anydb_spi_type::{DeadlineMs, EngineId, TenantId};
use anydb_tenant::{ResourceRecord, TenantPlane};
use anydb_usage::{
  BucketIncarnationReport, Error as UsageError, GRANULARITY_LIFETIME, SUBJECT_DB, UsageCtx,
  UsageTarget, decode_usage_rollup_row, parse_colocated_usage_key, usage_rollup_key,
};
use hio_sync::AbortToken;
use ihash::{HashMap, HashSet};

/// Maximum KV rows fetched per bucket-stock scan page.
const SCAN_PAGE_CNT: usize = 256;
/// Maximum colocated rows fetched per rollup sweep page.
const SWEEP_PAGE_CNT: usize = 256;
/// Overhead bytes billed per live S3 object version alongside its key length.
const OBJECT_META_OVERHEAD_BYTE: u64 = 64;
/// Rollup granularity slot storing metadata bytes and the bucket incarnation.
const GRANULARITY_META_EXTRA: u8 = 4;

/// Target S3 bucket incarnation and hour bucket for usage retirement.
pub(super) struct RetireBucketTarget {
  pub(super) tenant_id: TenantId,
  pub(super) bucket_id: u64,
  pub(super) incarnation: u64,
  pub(super) hour_ts: u64,
}

/// Retires one S3 bucket incarnation through the shared usage store.
pub(super) async fn retire_bucket_usage<B: KvStore + Clone + 'static>(
  kv: &B,
  target: RetireBucketTarget,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> CoreResult<bool, UsageError> {
  let store = super::build_s3_usage_store(kv.clone());
  store
    .retire_bucket_incarnation(
      UsageCtx {
        target: UsageTarget::Engine(EngineId::S3),
        org_id: OrgId::new(target.tenant_id.get()),
        budget,
        abort,
      },
      DatabaseId::new(target.bucket_id),
      target.incarnation,
      target.hour_ts,
    )
    .await
}

/// Reconciles active S3 bucket stock and retires orphaned bucket rollups.
pub(super) async fn reconcile_s3_buckets_once<B: KvStore + Clone + 'static>(
  kv: &B,
  now_ms: u64,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> CoreResult<usize, UsageError> {
  if abort.is_aborted() {
    return Err(UsageError::Canceled);
  }
  let _deadline = budget
    .effective_deadline_checked()
    .map_err(UsageError::Base)?;
  let plane = match TenantPlane::new(kv.clone()) {
    Ok(plane) => plane,
    Err(err) => {
      log::debug!("s3 usage reconcile skipped: tenant plane unavailable: {err}");
      return Ok(0);
    }
  };
  let resource_li = discover_s3_resources(&plane, budget, abort).await?;
  let mut reconciled: HashSet<u64> = HashSet::default();
  let mut count = 0usize;
  for (tenant_id, res) in resource_li {
    ensure_live(budget, abort)?;
    let applied = reconcile_active_bucket(
      kv,
      ActiveBucketTarget {
        tenant_id,
        bucket_id: res.resource_id,
        incarnation: res.incarnation,
        now_ms,
      },
      budget,
      abort,
    )
    .await?;
    reconciled.insert(res.resource_id);
    if applied {
      count = count.saturating_add(1);
    }
  }
  let swept = sweep_rollup_rows(&plane, kv, &mut reconciled, now_ms, budget, abort).await?;
  Ok(count.saturating_add(swept))
}

fn ensure_live(
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> CoreResult<Option<DeadlineMs>, UsageError> {
  if abort.is_aborted() {
    return Err(UsageError::Canceled);
  }
  budget
    .effective_deadline_checked()
    .map_err(UsageError::Base)
}

fn object_meta_unit(key: &str) -> u64 {
  u64::try_from(key.len())
    .unwrap_or(u64::MAX)
    .saturating_add(OBJECT_META_OVERHEAD_BYTE)
}

fn object_version_bucket_range(bucket_id: u64) -> (Vec<u8>, Vec<u8>) {
  let (mut start, mut end) = bucket_object_range(bucket_id);
  start[1] = OBJ_OBJECT_VERSION;
  if end.len() >= 2 && end[0] == OBJ_PREFIX && end[1] == OBJ_OBJECT_CURRENT {
    end[1] = OBJ_OBJECT_VERSION;
  } else {
    end = vec![OBJ_PREFIX, OBJ_OBJECT_VERSION + 1];
  }
  (start, end)
}

async fn scan_bucket_pages<T: KvTxn>(
  txn: &T,
  range: (Vec<u8>, Vec<u8>),
  deadline: Option<DeadlineMs>,
  mut on_pair: impl FnMut(&[u8], &[u8]) -> CoreResult<(), UsageError>,
) -> CoreResult<(), UsageError> {
  let (mut lower, upper) = range;
  loop {
    if lower >= upper {
      break;
    }
    let mut batch = txn
      .scan(
        &KeyRange::forward(lower, upper.clone(), SCAN_PAGE_CNT),
        deadline,
      )
      .await
      .map_err(UsageError::Kv)?;
    let full_page = batch.len() == SCAN_PAGE_CNT;
    for pair in &batch {
      on_pair(&pair.key, &pair.val)?;
    }
    if !full_page {
      break;
    }
    let Some(mut last) = batch.pop() else {
      break;
    };
    last.key.push(0);
    lower = last.key;
  }
  Ok(())
}

async fn scan_bucket_stock<T: KvTxn>(
  txn: &T,
  bucket_id: u64,
  deadline: Option<DeadlineMs>,
) -> CoreResult<(u64, u64, u64), UsageError> {
  let mut data_byte = 0u64;
  let mut meta_byte = 0u64;
  let mut obj_cnt = 0u64;
  let (probe_lower, probe_upper) = object_version_bucket_range(bucket_id);
  let has_versions = !txn
    .scan(&KeyRange::forward(probe_lower, probe_upper, 1), deadline)
    .await
    .map_err(UsageError::Kv)?
    .is_empty();
  let mut current_versions: HashMap<String, u64> = HashMap::default();
  scan_bucket_pages(
    txn,
    bucket_object_range(bucket_id),
    deadline,
    |raw_key, raw_val| {
      let Ok(S3ObjKey::ObjectCurrent {
        bucket_id: bid,
        key,
      }) = decode_obj_key(raw_key)
      else {
        return Ok(());
      };
      if bid != bucket_id {
        return Ok(());
      }
      let cur: ObjectCurrentRecord =
        icode::decode(raw_val).map_err(|_| UsageError::CorruptValue)?;
      if (cur.flags & ObjectCurrentRecord::OBJECT_FLAG_IS_TOMBSTONE) != 0 {
        return Ok(());
      }
      data_byte = data_byte.saturating_add(cur.size_byte);
      meta_byte = meta_byte.saturating_add(object_meta_unit(&key));
      obj_cnt = obj_cnt.saturating_add(1);
      if has_versions {
        current_versions.insert(key, cur.version_seq);
      }
      Ok(())
    },
  )
  .await?;
  if has_versions {
    scan_bucket_pages(
      txn,
      object_version_bucket_range(bucket_id),
      deadline,
      |raw_key, raw_val| {
        let Ok(S3ObjKey::ObjectVersion {
          bucket_id: bid,
          key,
          seq,
          ..
        }) = decode_obj_key(raw_key)
        else {
          return Ok(());
        };
        if bid != bucket_id {
          return Ok(());
        }
        let ver: ObjectVersionRecord =
          icode::decode(raw_val).map_err(|_| UsageError::CorruptValue)?;
        if (ver.flags & ObjectVersionRecord::OBJECT_FLAG_IS_TOMBSTONE) != 0 {
          return Ok(());
        }
        if current_versions.get(&key) == Some(&seq) {
          return Ok(());
        }
        data_byte = data_byte.saturating_add(ver.size_byte);
        meta_byte = meta_byte.saturating_add(object_meta_unit(&key));
        obj_cnt = obj_cnt.saturating_add(1);
        Ok(())
      },
    )
    .await?;
  }
  Ok((data_byte, meta_byte, obj_cnt))
}

struct ActiveBucketTarget {
  tenant_id: TenantId,
  bucket_id: u64,
  incarnation: u64,
  now_ms: u64,
}

async fn reconcile_active_bucket<B: KvStore + Clone + 'static>(
  kv: &B,
  target: ActiveBucketTarget,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> CoreResult<bool, UsageError> {
  let deadline = ensure_live(budget, abort)?;
  let txn = kv.begin(deadline).await.map_err(UsageError::Kv)?;
  let scan = scan_bucket_stock(&txn, target.bucket_id, deadline).await;
  let rollback = txn.rollback().await;
  let (data_byte, meta_byte, obj_cnt) = scan?;
  rollback.map_err(UsageError::Kv)?;
  let store = super::build_s3_usage_store(kv.clone());
  let outcome = store
    .reconcile_bucket_incarnation(
      UsageCtx {
        target: UsageTarget::Engine(EngineId::S3),
        org_id: OrgId::new(target.tenant_id.get()),
        budget,
        abort,
      },
      BucketIncarnationReport {
        bucket_id: DatabaseId::new(target.bucket_id),
        incarnation: target.incarnation,
        as_of_hour: target.now_ms / USAGE_HOUR_MS,
        data_byte,
        meta_byte,
        obj_cnt,
      },
    )
    .await?;
  Ok(outcome.applied)
}

async fn discover_s3_resources<B: KvStore + Clone + 'static>(
  plane: &TenantPlane<B>,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> CoreResult<Vec<(TenantId, ResourceRecord)>, UsageError> {
  let mut out = Vec::new();
  let mut visited: HashSet<u64> = HashSet::default();
  let mut queue = VecDeque::new();
  visited.insert(TenantId::ROOT.get());
  queue.push_back(TenantId::ROOT);
  while let Some(tid) = queue.pop_front() {
    let deadline = ensure_live(budget, abort)?;
    match plane.children_of_with_deadline(tid, deadline).await {
      Ok(child_li) => {
        for child in child_li {
          if visited.insert(child.get()) {
            queue.push_back(child);
          }
        }
      }
      Err(err) => {
        ensure_live(budget, abort)?;
        log::debug!(
          "s3 usage reconcile skipped tenant children tenant_id={}: {err}",
          tid.get()
        );
      }
    }
    let deadline = ensure_live(budget, abort)?;
    let resource_li = match plane.resources_of_with_deadline(tid, deadline).await {
      Ok(li) => li,
      Err(err) => {
        ensure_live(budget, abort)?;
        log::debug!(
          "s3 usage reconcile skipped tenant resources tenant_id={}: {err}",
          tid.get()
        );
        continue;
      }
    };
    for res in resource_li {
      if res.engine_id == EngineId::S3.get() && res.resource_id != 0 && res.incarnation != 0 {
        out.push((tid, res));
      }
    }
  }
  Ok(out)
}

fn tenant_rollup_start(tenant_id: u64) -> Vec<u8> {
  colocated_tenant_row_prefix(tenant_id, USAGE_ROLLUP_SCHEMA.table_id)
}

fn next_sweep_cursor(last_key: &[u8]) -> Vec<u8> {
  let Some((tenant_id, table_id, tag)) = parse_colocated_usage_key(last_key) else {
    let mut next = last_key.to_vec();
    next.push(0);
    return next;
  };
  if table_id < USAGE_ROLLUP_SCHEMA.table_id {
    return tenant_rollup_start(tenant_id);
  }
  if table_id == USAGE_ROLLUP_SCHEMA.table_id && tag <= b'r' {
    let mut next = last_key.to_vec();
    next.push(0);
    return next;
  }
  match tenant_id.checked_add(1) {
    Some(next_tenant) => tenant_rollup_start(next_tenant),
    None => rel_colocated_domain_range().1,
  }
}

async fn sweep_rollup_rows<B: KvStore + Clone + 'static>(
  plane: &TenantPlane<B>,
  kv: &B,
  reconciled: &mut HashSet<u64>,
  now_ms: u64,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> CoreResult<usize, UsageError> {
  let mut count = 0usize;
  let (mut cursor, end) = rel_colocated_domain_range();
  loop {
    ensure_live(budget, abort)?;
    if cursor.as_slice() >= end.as_slice() {
      break;
    }
    let deadline = budget
      .effective_deadline_checked()
      .map_err(UsageError::Base)?;
    let pairs = kv
      .scan(
        &KeyRange::forward(cursor.clone(), end.clone(), SWEEP_PAGE_CNT),
        None,
        deadline,
      )
      .await
      .map_err(UsageError::Kv)?;
    if pairs.is_empty() {
      break;
    }
    let full_page = pairs.len() == SWEEP_PAGE_CNT;
    for pair in &pairs {
      let Some((tenant_id, table_id, tag)) = parse_colocated_usage_key(&pair.key) else {
        continue;
      };
      if table_id != USAGE_ROLLUP_SCHEMA.table_id || tag != b'r' {
        continue;
      }
      let row = match decode_usage_rollup_row(&pair.key, &pair.val) {
        Ok(row) => row,
        Err(err) => {
          log::warn!("s3 usage reconcile skipped corrupt usage rollup row: {err}");
          continue;
        }
      };
      if row.tenant_id != tenant_id
        || row.subject_kind != SUBJECT_DB
        || row.engine_id != EngineId::S3.get()
        || row.subject_id == 0
        || row.granularity != GRANULARITY_LIFETIME
        || row.out_byte != u64::MAX
      {
        continue;
      }
      let Some(tid) = TenantId::new(tenant_id) else {
        continue;
      };
      let deadline = ensure_live(budget, abort)?;
      match plane
        .get_resource_with_deadline(tid, row.subject_id, deadline)
        .await
      {
        Ok(None) => {
          if retire_orphaned_rollup(kv, tid, row.subject_id, now_ms, budget, abort).await? {
            count = count.saturating_add(1);
          }
        }
        Ok(Some(res)) => {
          if res.engine_id == EngineId::S3.get()
            && res.resource_id != 0
            && res.incarnation != 0
            && !reconciled.contains(&res.resource_id)
          {
            let applied = reconcile_active_bucket(
              kv,
              ActiveBucketTarget {
                tenant_id: tid,
                bucket_id: res.resource_id,
                incarnation: res.incarnation,
                now_ms,
              },
              budget,
              abort,
            )
            .await?;
            reconciled.insert(res.resource_id);
            if applied {
              count = count.saturating_add(1);
            }
          }
        }
        Err(err) => {
          ensure_live(budget, abort)?;
          log::debug!(
            "s3 usage reconcile skipped resource lookup tenant_id={} bucket_id={}: {err}",
            tenant_id,
            row.subject_id
          );
        }
      }
    }
    if !full_page {
      break;
    }
    let Some(last) = pairs.last() else {
      break;
    };
    cursor = next_sweep_cursor(&last.key);
  }
  Ok(count)
}

async fn retire_orphaned_rollup<B: KvStore + Clone + 'static>(
  kv: &B,
  tenant_id: TenantId,
  bucket_id: u64,
  now_ms: u64,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> CoreResult<bool, UsageError> {
  ensure_live(budget, abort)?;
  let deadline = budget
    .effective_deadline_checked()
    .map_err(UsageError::Base)?;
  let mut incarnation = 1u64;
  for granularity in [GRANULARITY_META_EXTRA, GRANULARITY_LIFETIME + 1] {
    let key = usage_rollup_key(
      tenant_id.get(),
      SUBJECT_DB,
      bucket_id,
      EngineId::S3.get(),
      granularity,
      0,
    );
    let raw = kv
      .get(key.as_slice(), None, deadline)
      .await
      .map_err(UsageError::Kv)?;
    let Some(raw) = raw else {
      continue;
    };
    let extra = match decode_usage_rollup_row(key.as_slice(), &raw) {
      Ok(row) => row,
      Err(err) => {
        log::warn!(
          "s3 usage reconcile skipped corrupt companion row tenant_id={} bucket_id={bucket_id}: {err}",
          tenant_id.get()
        );
        continue;
      }
    };
    incarnation = extra.req_cnt.max(1);
    break;
  }
  let store = super::build_s3_usage_store(kv.clone());
  let ctx = UsageCtx {
    target: UsageTarget::Engine(EngineId::S3),
    org_id: OrgId::new(tenant_id.get()),
    budget,
    abort,
  };
  store
    .retire_bucket_incarnation(
      ctx,
      DatabaseId::new(bucket_id),
      incarnation,
      now_ms / USAGE_HOUR_MS,
    )
    .await
}
