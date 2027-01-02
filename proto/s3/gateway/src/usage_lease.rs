//! KV-backed quota credit leases, ledger inflight coordination, and R03 usage row persistence.

#[cfg(feature = "test-support")]
use core::cell::Cell;
use core::{pin::pin, slice::from_ref};
use std::rc::Rc;

pub use anydb_obj_s3::key::OBJ_QUOTA_LEASE;
use anydb_obj_s3::key::quota_lease_key;
use anydb_rel_sys::{
  USAGE_DELTA_SCHEMA, USAGE_META_DELTA_SCHEMA, UsageDeltaRow, UsageMetaDeltaRow,
};
use anydb_spi_kv::{CdcSource, KeyVersion, KvErr, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_rel::{
  RelKey, RelRow, RowBuilder, RowKeyAad, SpiRowCodec, TableSchema, static_row_aad_key,
  static_row_key,
};
use anydb_spi_type::{KeyspaceId, RowScratch};
use hio::sync::Notify;
use icode::{Decode, Encode};

use crate::{
  auth::now_ms as wall_now_ms,
  bucket_cfg::CFG_QUOTA,
  error::{S3ErrCode, S3Error, S3Result},
  meta::{bucket_cfg_key, decode_cfg_exact, push_unique_fence},
  usage_acc::{
    QuotaLeaseGrant, QuotaScopeKey, S3BucketQuotaCfg, S3QuotaLeaseSpi, S3UsageFlushEntry,
  },
  usage_ops::scan_bucket_quota_usage_at_kv,
  usage_quota::{S3QuotaLedger, apply_signed},
};

/// Lifetime of one credit lease slice in epoch milliseconds.
pub const QUOTA_LEASE_TTL_MS: u64 = 30_000;
/// Minimum byte credit granted per lease slice.
const LEASE_CHUNK_BYTES: u64 = 64 * 1024;
/// Minimum object credit granted per lease slice.
const LEASE_CHUNK_OBJS: u64 = 8;
/// Bounded CAS retries for lease record mutations.
const LEASE_CAS_RETRIES: usize = 16;
/// Maximum rows written per blind-overwrite KV batch.
const S3_USAGE_WRITE_CHUNK: usize = 64;
/// Bounded CAS retries for R03 usage delta row accumulation.
const USAGE_CAS_RETRIES: usize = 32;
/// Chunk-level CAS attempts before falling back to per-entry CAS on contention.
const USAGE_CHUNK_CAS_ATTEMPTS: usize = 4;
/// Error diagnostic returned when usage row CAS retries are exhausted.
const USAGE_CAS_CONTENTION_ERR: &str = "s3 usage batch CAS contention";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Encode, Decode)]
struct PersistedLeaseGrant {
  epoch: u64,
  granted_bytes: u64,
  granted_objs: u64,
  expires_at_ms: u64,
}

#[derive(Debug, Clone, Default, Encode, Decode)]
struct QuotaLeaseRecord {
  next_epoch: u64,
  active_grants: Vec<PersistedLeaseGrant>,
  // Baseline from the last live-usage scan. Adding it to the active grants keeps
  // `observed_committed + granted` equal to live usage plus unspent local credit.
  observed_committed_bytes: u64,
  observed_committed_objs: u64,
}

#[derive(Default)]
pub(crate) struct SeedInflight {
  pub(crate) invalidated: bool,
  pub(crate) commits: Vec<(KeyVersion, i64, i64)>,
  pub(crate) pending_mp_commits: Vec<(KeyVersion, i64)>,
  pub(crate) notify: Rc<Notify>,
}

/// RAII guard waking waiting tasks if a cold-bucket seed scan aborts or drops.
pub struct SeedGuard<L: S3QuotaLeaseSpi + 'static> {
  ledger: Rc<S3QuotaLedger<L>>,
  key: QuotaScopeKey,
  done: bool,
}

impl<L: S3QuotaLeaseSpi + 'static> Drop for SeedGuard<L> {
  fn drop(&mut self) {
    if !self.done {
      self.ledger.abort_seed(self.key);
    }
  }
}

impl<L: S3QuotaLeaseSpi + 'static> S3QuotaLedger<L> {
  /// Returns `true` if a cold-bucket seed scan is currently in flight for `key`.
  #[must_use]
  pub fn is_seeding(&self, key: QuotaScopeKey) -> bool {
    self.state.borrow().seeding.contains_key(&key)
  }

  /// Waits asynchronously until the active seed scan for `key` finishes.
  pub async fn wait_seeding(&self, key: QuotaScopeKey) {
    loop {
      let Some(notify) = ({
        let st = self.state.borrow();
        st.seeding
          .get(&key)
          .map(|inflight| Rc::clone(&inflight.notify))
      }) else {
        return;
      };
      let mut wait = pin!(notify.notified());
      let ready = {
        let st = self.state.borrow();
        let Some(inflight) = st.seeding.get(&key) else {
          return;
        };
        if !Rc::ptr_eq(&inflight.notify, &notify) {
          true
        } else {
          wait.as_mut().enable()
        }
      };
      if ready {
        continue;
      }
      wait.await;
    }
  }

  /// Starts the single cold scan for this bucket.
  pub fn begin_seed(self: &Rc<Self>, key: QuotaScopeKey) -> SeedGuard<L> {
    self
      .state
      .borrow_mut()
      .seeding
      .insert(key, SeedInflight::default());
    SeedGuard {
      ledger: Rc::clone(self),
      key,
      done: false,
    }
  }

  /// Discard scans invalidated by a concurrent policy change.
  pub fn complete_seed(
    &self,
    guard: SeedGuard<L>,
    cfg: Option<S3BucketQuotaCfg>,
    snapshot_ts: KeyVersion,
    scanned_bytes: u64,
    scanned_objs: u64,
  ) {
    self.complete_seed_with_mp(guard, cfg, snapshot_ts, scanned_bytes, scanned_objs, 0);
  }

  pub(crate) fn complete_seed_with_mp(
    &self,
    mut guard: SeedGuard<L>,
    cfg: Option<S3BucketQuotaCfg>,
    snapshot_ts: KeyVersion,
    scanned_bytes: u64,
    scanned_objs: u64,
    scanned_pending_mp: u64,
  ) {
    guard.done = true;
    let notify = {
      let mut st = self.state.borrow_mut();
      let Some(inflight) = st.seeding.remove(&guard.key) else {
        return;
      };
      if !inflight.invalidated && cfg.is_some_and(|q| q.incarnation == guard.key.incarnation) {
        let (db, dobj) = inflight
          .commits
          .iter()
          .filter(|(ts, ..)| *ts > snapshot_ts)
          .fold((0i64, 0i64), |(acc_b, acc_o), &(_, b, o)| {
            (acc_b.saturating_add(b), acc_o.saturating_add(o))
          });
        let dpending = inflight
          .pending_mp_commits
          .iter()
          .filter(|(ts, _)| *ts > snapshot_ts)
          .fold(0i64, |acc, &(_, d)| acc.saturating_add(d));
        let final_b = apply_signed(scanned_bytes, db);
        let final_o = apply_signed(scanned_objs, dobj);
        let final_pending = apply_signed(scanned_pending_mp, dpending);
        st.install_with_mp(guard.key, final_b, final_o, final_pending, snapshot_ts);
      }
      inflight.notify
    };
    notify.notify_waiter_li();
  }

  fn abort_seed(&self, key: QuotaScopeKey) {
    let notify = self
      .state
      .borrow_mut()
      .seeding
      .remove(&key)
      .map(|inflight| inflight.notify);
    if let Some(notify) = notify {
      notify.notify_waiter_li();
    }
  }
}

/// Static-table KV row emitted for one flushed S3 usage entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3UsageKvRow {
  /// Raw KV key bytes in `ordkey` order.
  pub key: Vec<u8>,
  /// Raw `SROW` encoded static-table row bytes.
  pub val: Vec<u8>,
}

/// Encodes one flushed usage entry into its `usage_delta` and `usage_meta_delta` KV rows.
pub fn encode_s3_usage_kv_rows(
  entry: &S3UsageFlushEntry,
  node_id: u64,
  boot_epoch: u64,
) -> S3Result<[S3UsageKvRow; 2]> {
  let delta = entry.to_usage_delta_row();
  let meta = entry.to_usage_meta_delta_row(node_id, boot_epoch);
  Ok([
    S3UsageKvRow {
      key: rel_static_row_key::<UsageDeltaRow>(&USAGE_DELTA_SCHEMA, &delta.key())?,
      val: encode_rel_row(&delta)?,
    },
    S3UsageKvRow {
      key: rel_static_row_key::<UsageMetaDeltaRow>(&USAGE_META_DELTA_SCHEMA, &meta.key())?,
      val: encode_rel_row(&meta)?,
    },
  ])
}

/// Sorts `rows` by key and persists them with chunked blind overwrites.
pub async fn write_s3_usage_kv_rows<B: KvStore>(kv: &B, rows: &mut [S3UsageKvRow]) -> S3Result<()> {
  if rows.is_empty() {
    return Ok(());
  }
  rows.sort_by(|left, right| left.key.cmp(&right.key));
  for chunk in rows.chunks(S3_USAGE_WRITE_CHUNK) {
    let mut fence_li = Vec::with_capacity(1);
    let mut item_li = Vec::with_capacity(chunk.len());
    for row in chunk {
      push_unique_fence(kv, &mut fence_li, &row.key)?;
      item_li.push(WriteItem {
        key: row.key.clone(),
        op: WriteOp::Put(row.val.clone()),
        cond: WriteCond::None,
      });
    }
    kv.write_batch(&fence_li, &item_li, None).await?;
  }
  Ok(())
}

/// Accumulates folded S3 usage deltas into R03 `usage_delta` and `usage_meta_delta`
/// rows using optimistic CAS read-modify-write so concurrent cores and nodes never
/// overwrite each other's deltas on shared primary keys.
pub async fn accumulate_s3_usage_kv_rows<B: KvStore>(
  kv: &B,
  entries: &[S3UsageFlushEntry],
  node_id: u64,
  boot_epoch: u64,
) -> S3Result<()> {
  if entries.is_empty() {
    return Ok(());
  }
  let chunk_entries = (S3_USAGE_WRITE_CHUNK / 2).max(1);
  for chunk in entries.chunks(chunk_entries) {
    if chunk.len() == 1 {
      if !accumulate_usage_chunk_cas(kv, chunk, node_id, boot_epoch, USAGE_CAS_RETRIES).await? {
        return Err(S3Error::new(
          S3ErrCode::ServiceUnavailable,
          USAGE_CAS_CONTENTION_ERR,
        ));
      }
      continue;
    }
    if !accumulate_usage_chunk_cas(kv, chunk, node_id, boot_epoch, USAGE_CHUNK_CAS_ATTEMPTS).await?
    {
      for entry in chunk {
        let single = from_ref(entry);
        if !accumulate_usage_chunk_cas(kv, single, node_id, boot_epoch, USAGE_CAS_RETRIES).await? {
          return Err(S3Error::new(
            S3ErrCode::ServiceUnavailable,
            USAGE_CAS_CONTENTION_ERR,
          ));
        }
      }
    }
  }
  Ok(())
}

async fn accumulate_usage_chunk_cas<B: KvStore>(
  kv: &B,
  entries: &[S3UsageFlushEntry],
  node_id: u64,
  boot_epoch: u64,
  max_attempts: usize,
) -> S3Result<bool> {
  for _ in 0..max_attempts {
    let mut pending_items: Vec<(Vec<u8>, Vec<u8>, WriteCond)> =
      Vec::with_capacity(entries.len() * 2);
    for entry in entries {
      if entry.counters.is_zero() {
        continue;
      }
      let delta = entry.to_usage_delta_row();
      let delta_key = rel_static_row_key::<UsageDeltaRow>(&USAGE_DELTA_SCHEMA, &delta.key())?;
      let (delta_val, delta_cond) = match kv.get_versioned(&delta_key, None, None).await? {
        Some(cur) => {
          let existing: UsageDeltaRow = decode_rel_row(&delta_key, &cur.val)?;
          let merged = UsageDeltaRow {
            obj_cnt: existing.obj_cnt.saturating_add(delta.obj_cnt),
            byte_cnt: existing.byte_cnt.saturating_add(delta.byte_cnt),
            req_cnt: existing.req_cnt.saturating_add(delta.req_cnt),
            in_byte: existing.in_byte.saturating_add(delta.in_byte),
            out_byte: existing.out_byte.saturating_add(delta.out_byte),
            ..existing
          };
          (encode_rel_row(&merged)?, WriteCond::IfVersion(cur.version))
        }
        None => (encode_rel_row(&delta)?, WriteCond::IfAbsent),
      };
      pending_items.push((delta_key, delta_val, delta_cond));

      let meta = entry.to_usage_meta_delta_row(node_id, boot_epoch);
      let meta_key =
        rel_static_row_key::<UsageMetaDeltaRow>(&USAGE_META_DELTA_SCHEMA, &meta.key())?;
      let (meta_val, meta_cond) = match kv.get_versioned(&meta_key, None, None).await? {
        Some(cur) => {
          let existing: UsageMetaDeltaRow = decode_rel_row(&meta_key, &cur.val)?;
          let merged = UsageMetaDeltaRow {
            byte_cnt: existing.byte_cnt.saturating_add(meta.byte_cnt),
            obj_cnt: existing.obj_cnt.saturating_add(meta.obj_cnt),
            ..existing
          };
          (encode_rel_row(&merged)?, WriteCond::IfVersion(cur.version))
        }
        None => (encode_rel_row(&meta)?, WriteCond::IfAbsent),
      };
      pending_items.push((meta_key, meta_val, meta_cond));
    }
    if pending_items.is_empty() {
      return Ok(true);
    }
    pending_items.sort_by(|left, right| left.0.cmp(&right.0));
    let mut fence_li = Vec::with_capacity(1);
    let mut item_li = Vec::with_capacity(pending_items.len());
    for (key, val, cond) in pending_items {
      push_unique_fence(kv, &mut fence_li, &key)?;
      item_li.push(WriteItem {
        key,
        op: WriteOp::Put(val),
        cond,
      });
    }
    match kv.write_batch(&fence_li, &item_li, None).await {
      Ok(_) => return Ok(true),
      Err(KvErr::VersionMismatch | KvErr::KeyNotFound | KvErr::AlreadyExists | KvErr::Conflict) => {
        continue;
      }
      Err(err) => return Err(err.into()),
    }
  }
  Ok(false)
}

fn rel_static_row_key<R: RelRow>(schema: &TableSchema, key: &R::Key) -> S3Result<Vec<u8>> {
  static_row_key::<R>(schema, key)
    .map_err(|_| S3Error::new(S3ErrCode::InternalError, "usage row key overflow"))
}

fn encode_rel_row<R: RelRow>(row: &R) -> S3Result<Vec<u8>> {
  let key = row.key();
  let shard = key.shard_key();
  let handle = key.to_handle();
  let kv_key = static_row_aad_key(R::TABLE, shard.as_slice(), handle.as_slice())
    .map_err(|_| S3Error::new(S3ErrCode::InternalError, "S3 usage row key overflow"))?;
  let mut buf = Vec::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  let mut builder = RowBuilder::new_with_aad(&mut buf, aad);
  row
    .encode(&mut builder)
    .map_err(|_| S3Error::new(S3ErrCode::InternalError, "failed to encode S3 usage row"))?;
  Ok(buf)
}

fn decode_rel_row<R: RelRow>(kv_key: &[u8], raw: &[u8]) -> S3Result<R> {
  let mut scratch = RowScratch::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), kv_key);
  let decoded = SpiRowCodec
    .decode_row_with_aad(&[], raw, &[], &mut scratch, aad)
    .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt S3 usage row"))?;
  R::decode(&decoded).map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt S3 usage row"))
}

/// KV-coordinated quota credit lease coordinator shared across gateway instances.
#[derive(Clone)]
pub struct KvQuotaLease<B: KvStore + CdcSource + Clone + 'static> {
  kv: B,
  #[cfg(feature = "test-support")]
  clock: Option<Rc<Cell<u64>>>,
}

impl<B: KvStore + CdcSource + Clone + 'static> KvQuotaLease<B> {
  /// Creates a coordinator driven by the wall clock.
  #[must_use]
  pub fn new(kv: B) -> Self {
    Self {
      kv,
      #[cfg(feature = "test-support")]
      clock: None,
    }
  }

  /// Creates a coordinator driven by an explicit test clock.
  #[cfg(feature = "test-support")]
  #[must_use]
  pub fn with_clock(kv: B, clock: Rc<Cell<u64>>) -> Self {
    Self {
      kv,
      clock: Some(clock),
    }
  }

  fn lease_key(bucket_id: u64, incarnation: u64) -> Vec<u8> {
    quota_lease_key(bucket_id, incarnation)
  }

  async fn load_quota_cfg(&self, key: QuotaScopeKey) -> S3Result<Option<S3BucketQuotaCfg>> {
    let cfg_key = bucket_cfg_key(key.bucket_id, CFG_QUOTA);
    let Some(raw) = self.kv.get(&cfg_key, None, None).await? else {
      return Ok(None);
    };
    let cfg: S3BucketQuotaCfg = decode_cfg_exact(&raw)
      .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt S3BucketQuotaCfg"))?;
    Ok((cfg.incarnation == key.incarnation).then_some(cfg))
  }

  async fn cas_write(
    &self,
    key: &[u8],
    record: &QuotaLeaseRecord,
    cond: WriteCond,
  ) -> S3Result<bool> {
    let fence = self.kv.shard_fence(key)?;
    let item = WriteItem {
      key: key.to_vec(),
      op: WriteOp::Put(icode::encode(record)),
      cond,
    };
    match self.kv.write_batch(&[fence], &[item], None).await {
      Ok(_) => Ok(true),
      Err(KvErr::VersionMismatch | KvErr::KeyNotFound | KvErr::AlreadyExists | KvErr::Conflict) => {
        Ok(false)
      }
      Err(err) => Err(err.into()),
    }
  }

  async fn release_grant(
    &self,
    key: QuotaScopeKey,
    unused_bytes: u64,
    unused_objs: u64,
    lease_epoch: u64,
  ) -> S3Result<()> {
    let lease_key = Self::lease_key(key.bucket_id, key.incarnation);
    for _ in 0..LEASE_CAS_RETRIES {
      let Some(current) = self.kv.get_versioned(&lease_key, None, None).await? else {
        return Ok(());
      };
      let mut record: QuotaLeaseRecord = decode_cfg_exact(&current.val)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt quota lease record"))?;
      let mut changed = false;
      if let Some(grant) = record
        .active_grants
        .iter_mut()
        .find(|grant| grant.epoch == lease_epoch)
      {
        let next_bytes = grant.granted_bytes.saturating_sub(unused_bytes);
        let next_objs = grant.granted_objs.saturating_sub(unused_objs);
        if next_bytes != grant.granted_bytes || next_objs != grant.granted_objs {
          grant.granted_bytes = next_bytes;
          grant.granted_objs = next_objs;
          changed = true;
        }
      }
      if !changed {
        return Ok(());
      }
      record
        .active_grants
        .retain(|grant| grant.granted_bytes > 0 || grant.granted_objs > 0);
      let cond = WriteCond::IfVersion(current.version);
      if self.cas_write(&lease_key, &record, cond).await? {
        return Ok(());
      }
    }
    Ok(())
  }
}

fn sum_grants(grants: &[PersistedLeaseGrant]) -> (u64, u64) {
  grants.iter().fold((0u64, 0u64), |(bytes, objs), grant| {
    (
      bytes.saturating_add(grant.granted_bytes),
      objs.saturating_add(grant.granted_objs),
    )
  })
}

fn headroom(limit: u64, committed: u64, granted: u64) -> u64 {
  if limit == 0 {
    u64::MAX
  } else {
    limit.saturating_sub(committed.saturating_add(granted))
  }
}

impl<B: KvStore + CdcSource + Clone + 'static> S3QuotaLeaseSpi for KvQuotaLease<B> {
  const USE_LEASES: bool = true;

  async fn acquire_lease(
    &self,
    key: QuotaScopeKey,
    need_bytes: u64,
    need_objs: u64,
    now_ms: u64,
  ) -> S3Result<Option<QuotaLeaseGrant>> {
    let zero = QuotaLeaseGrant {
      granted_bytes: 0,
      granted_objs: 0,
      lease_epoch: 0,
      expires_at_ms: 0,
    };
    if need_bytes == 0 && need_objs == 0 {
      return Ok(Some(zero));
    }
    let Some(cfg) = self.load_quota_cfg(key).await? else {
      return Ok(None);
    };
    let need_b = if cfg.max_logical_bytes > 0 {
      need_bytes
    } else {
      0
    };
    let need_o = if cfg.max_object_count > 0 {
      need_objs
    } else {
      0
    };
    if need_b == 0 && need_o == 0 {
      return Ok(Some(zero));
    }

    let lease_key = Self::lease_key(key.bucket_id, key.incarnation);
    let mut cached_live: Option<(u64, u64)> = None;
    for _ in 0..LEASE_CAS_RETRIES {
      let current = self.kv.get_versioned(&lease_key, None, None).await?;
      let fresh = current.is_none();
      let (mut record, cond) = match &current {
        Some(cur) => (
          decode_cfg_exact::<QuotaLeaseRecord>(&cur.val)
            .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt quota lease record"))?,
          WriteCond::IfVersion(cur.version),
        ),
        None => (QuotaLeaseRecord::default(), WriteCond::IfAbsent),
      };
      let original_committed = (
        record.observed_committed_bytes,
        record.observed_committed_objs,
      );
      let before = record.active_grants.len();
      record
        .active_grants
        .retain(|grant| now_ms < grant.expires_at_ms);
      let reclaimed = record.active_grants.len() < before;
      let (granted_b, granted_o) = sum_grants(&record.active_grants);
      let mut scan = fresh || reclaimed;
      if !scan {
        let avail_b = headroom(
          cfg.max_logical_bytes,
          record.observed_committed_bytes,
          granted_b,
        );
        let avail_o = headroom(
          cfg.max_object_count,
          record.observed_committed_objs,
          granted_o,
        );
        scan = avail_b < need_b || avail_o < need_o;
      }
      if scan {
        let (live_b, live_o) = match cached_live {
          Some(pair) => pair,
          None => {
            let (live_b, live_o, pending_mp_b, _) =
              scan_bucket_quota_usage_at_kv(&self.kv, key.bucket_id).await?;
            let effective_b = live_b.saturating_add(pending_mp_b);
            cached_live = Some((effective_b, live_o));
            (effective_b, live_o)
          }
        };
        record.observed_committed_bytes = live_b;
        record.observed_committed_objs = live_o;
      }
      let avail_b = headroom(
        cfg.max_logical_bytes,
        record.observed_committed_bytes,
        granted_b,
      );
      let avail_o = headroom(
        cfg.max_object_count,
        record.observed_committed_objs,
        granted_o,
      );
      if avail_b < need_b || avail_o < need_o {
        let changed = reclaimed
          || original_committed
            != (
              record.observed_committed_bytes,
              record.observed_committed_objs,
            );
        if changed {
          if self.cas_write(&lease_key, &record, cond).await? {
            return Ok(None);
          }
          continue;
        }
        return Ok(None);
      }
      let slice_b = if cfg.max_logical_bytes == 0 || need_b == 0 {
        0
      } else {
        need_b.max(LEASE_CHUNK_BYTES).min(avail_b)
      };
      let slice_o = if cfg.max_object_count == 0 || need_o == 0 {
        0
      } else {
        need_o.max(LEASE_CHUNK_OBJS).min(avail_o)
      };
      let epoch = record.next_epoch.saturating_add(1);
      let expires_at_ms = now_ms.saturating_add(QUOTA_LEASE_TTL_MS);
      record.next_epoch = epoch;
      record.active_grants.push(PersistedLeaseGrant {
        epoch,
        granted_bytes: slice_b,
        granted_objs: slice_o,
        expires_at_ms,
      });
      if self.cas_write(&lease_key, &record, cond).await? {
        return Ok(Some(QuotaLeaseGrant {
          granted_bytes: slice_b,
          granted_objs: slice_o,
          lease_epoch: epoch,
          expires_at_ms,
        }));
      }
    }
    Err(S3Error::new(
      S3ErrCode::ServiceUnavailable,
      "quota lease record contention",
    ))
  }

  fn release_lease(
    &self,
    key: QuotaScopeKey,
    unused_bytes: u64,
    unused_objs: u64,
    lease_epoch: u64,
  ) {
    if lease_epoch == 0 || (unused_bytes == 0 && unused_objs == 0) {
      return;
    }
    let lease = self.clone();
    let _ = hio::try_spawn_local(async move {
      if let Err(err) = lease
        .release_grant(key, unused_bytes, unused_objs, lease_epoch)
        .await
      {
        log::warn!("s3 quota lease release failed: {}", err.message());
      }
    });
  }

  fn release_committed_free(
    &self,
    _key: QuotaScopeKey,
    _unused_bytes: u64,
    _unused_objs: u64,
    _lease_epoch: u64,
  ) {
    // The distributed lease record rescans live usage, so subtracting committed
    // frees from an active grant would double-count the deletion.
  }

  fn now_ms(&self) -> u64 {
    #[cfg(feature = "test-support")]
    if let Some(clock) = &self.clock {
      return clock.get();
    }
    wall_now_ms()
  }
}
