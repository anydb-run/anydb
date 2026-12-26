//! Shared and isolated table flashback.

use core::{cmp::Ordering, mem::take};
use std::time::Instant;

use anydb_base::{
  KeyRange as BaseKeyRange, LeaseOwnerId, TimeoutBudget, TimeoutKind, hlc_to_tso_u64,
  tso_to_hlc_u64,
};
use anydb_catalog::{
  Catalog, CatalogMutation, LeaseOwnerKind, TableLockAcquire, TableLockHolderId, TableLockScope,
  TableMeta, autoid_table_end, autoid_table_prefix, obj_key,
};
use anydb_cdc::SafePointRegistration;
use anydb_spi_kv::{KeyRange, KvPair, KvStore, KvTxn, WriteCond};
use anydb_spi_type::KeyspaceSlot;
use anydb_store::{row_range, ssi_table_range};
use hio::maybe_yield;
use hio_sync::AbortToken;
use hlc_clock::HlcTs;
use log::warn;

use super::{
  BackfillRange, DdlCall, DdlExecutor, FLASHBACK_COMMIT_BATCH, FLASHBACK_SCAN_PAGE,
  FlashbackOutcome, index_range_li, read_table_at,
  safepoint::{arm_kv_slot, release_kv_slot},
  validate_column_li, validate_table,
};
use crate::{
  error::{Error, Result, commit_ddl_txn_mutations},
  gc::{SafePointPlane, SafePointSet},
};

/// Seconds a flashback barrier pins the GC safe point below its target.
const FLASHBACK_BARRIER_TTL_SEC: i64 = 600;
/// Age at which a running flashback renews its GC barrier.
const FLASHBACK_BARRIER_RENEW_SEC: u64 = 300;
/// Access-exclusive table-lock rank that fences concurrent DML and DDL.
const FLASHBACK_TABLE_LOCK_MODE: u8 = 7;
/// Holder identifier of the single flashback table-lock owner.
const FLASHBACK_TABLE_LOCK_HOLDER: u64 = 0;

/// GC barriers pinning both the data keyspace and the control-plane keyspace
/// in durable KV (`SYS_GC_LEASE`) alongside local [`SafePointPlane`] state.
struct SharedFlashbackBarrier<'a, B: KvStore, P: SafePointPlane> {
  data_backend: &'a B,
  sys_backend: &'a B,
  kv_mirror: SafePointSet,
  safe_point: &'a P,
  keyspace_id: u32,
  data_reg: SafePointRegistration,
  sys: Option<(u32, SafePointRegistration)>,
  target_ts: u64,
  last_renew: Instant,
  data_kv_armed: bool,
  data_local_armed: bool,
  sys_kv_armed: bool,
  sys_local_armed: bool,
}

impl<B: KvStore, P: SafePointPlane> SharedFlashbackBarrier<'_, B, P> {
  /// Renews every held KV and local barrier once its renewal interval elapses.
  async fn renew_if_due(&mut self, budget: TimeoutBudget) -> Result<()> {
    if self.last_renew.elapsed().as_secs() < FLASHBACK_BARRIER_RENEW_SEC {
      return Ok(());
    }
    arm_kv_slot(
      &self.kv_mirror,
      self.data_backend,
      self.safe_point,
      (self.keyspace_id, self.data_reg.service_id()),
      (self.target_ts, FLASHBACK_BARRIER_TTL_SEC),
      budget,
    )
    .await?;
    if let Some((sys_ks, sys_reg)) = &self.sys {
      arm_kv_slot(
        &self.kv_mirror,
        self.sys_backend,
        self.safe_point,
        (*sys_ks, sys_reg.service_id()),
        (self.target_ts, FLASHBACK_BARRIER_TTL_SEC),
        budget,
      )
      .await?;
    }
    self.last_renew = Instant::now();
    Ok(())
  }

  /// Releases all armed KV and local barriers and returns the first error if any fails.
  async fn release(mut self) -> Result<()> {
    let (data_kv_res, data_local_res) = release_kv_slot(
      &self.kv_mirror,
      self.data_backend,
      self.safe_point,
      self.keyspace_id,
      self.data_reg.service_id(),
    )
    .await;
    self.data_kv_armed = data_kv_res.is_err();
    self.data_local_armed = data_local_res.is_err();
    let (sys_kv_res, sys_local_res) = match &self.sys {
      Some((sys_ks, sys_reg)) => {
        let (kv_res, local_res) = release_kv_slot(
          &self.kv_mirror,
          self.sys_backend,
          self.safe_point,
          *sys_ks,
          sys_reg.service_id(),
        )
        .await;
        self.sys_kv_armed = kv_res.is_err();
        self.sys_local_armed = local_res.is_err();
        (kv_res, local_res)
      }
      None => (Ok(()), Ok(())),
    };
    data_kv_res?;
    data_local_res?;
    sys_kv_res?;
    sys_local_res
  }
}

impl<B: KvStore, P: SafePointPlane> Drop for SharedFlashbackBarrier<'_, B, P> {
  fn drop(&mut self) {
    if self.data_kv_armed || self.data_local_armed {
      warn!(
        "flashback data barrier {} was dropped before release (kv_armed={}, local_armed={})",
        self.data_reg.service_id(),
        self.data_kv_armed,
        self.data_local_armed
      );
    }
    if (self.sys_kv_armed || self.sys_local_armed)
      && let Some((_, sys_reg)) = &self.sys
    {
      warn!(
        "flashback sys barrier {} was dropped before release (kv_armed={}, local_armed={})",
        sys_reg.service_id(),
        self.sys_kv_armed,
        self.sys_local_armed
      );
    }
  }
}

impl<B: KvStore + Clone, W: super::LocalWatermarkSource> DdlExecutor<B, W> {
  /// Restores one table with a bounded transactional diff.
  ///
  /// An exclusive durable table lock fences concurrent DML while the diff
  /// runs, and a unique per-call GC barrier pins the transaction safe point
  /// at `target_ts`; the state is re-read to prove the barrier took effect
  /// before any history is touched. The descriptor row is locked in every
  /// batch, so a concurrent DDL conflicts instead of tearing the restored
  /// schema. Mutations commit in bounded batches instead of one unbounded
  /// transaction. `lock_owner` must be a node-owned identity encoded with
  /// `advisory_owner_raw` so a dead node's lock can be reclaimed once its node
  /// lease expires.
  pub async fn flashback_shared<P: SafePointPlane>(
    &self,
    safe_point: &P,
    meta: &TableMeta,
    target_ts: u64,
    lock_owner: LeaseOwnerId,
    call: DdlCall<'_>,
  ) -> Result<FlashbackOutcome> {
    let DdlCall { budget, abort } = call;
    validate_table(meta)?;
    validate_column_li(meta)?;
    if target_ts == 0 {
      return Err(Error::FlashbackRejected(
        "target timestamp must be non-zero",
      ));
    }
    // Acquire the table lock before reading the current snapshot, so every
    // write committed under the lock is either observed by the diff or
    // rejected until the restore finishes.
    let lock =
      SharedTableLock::acquire(self.backend().clone(), meta, lock_owner, budget, abort).await?;
    let result = self
      .run_shared_flashback(safe_point, meta, target_ts, budget, abort)
      .await;
    // Release with an unbounded budget so a cancelled statement cannot leave
    // the durable lock behind.
    let release_result = lock.release(TimeoutBudget::empty()).await;
    match (result, release_result) {
      (Ok(outcome), Ok(())) => Ok(outcome),
      (Ok(_), Err(err)) => Err(err),
      (Err(err), release_result) => {
        if let Err(release_err) = release_result {
          warn!("flashback table lock release failed: {release_err}");
        }
        Err(err)
      }
    }
  }

  /// Runs the barrier and diff while the shared table lock is held.
  async fn run_shared_flashback<P: SafePointPlane>(
    &self,
    safe_point: &P,
    meta: &TableMeta,
    target_ts: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<FlashbackOutcome> {
    let deadline = budget.effective_deadline_checked()?;
    let probe = self.backend().begin(deadline).await?;
    let current_ts = hlc_to_tso_u64(probe.start_ts());
    let _ = probe.rollback().await;
    let current_ts = current_ts?;
    if target_ts >= current_ts {
      return Err(Error::FlashbackRejected(
        "target timestamp is not in the past",
      ));
    }
    let keyspace_id = self.keyspace().id().get();
    let sys_keyspace_id = self.sys_keyspace().id().get();
    let kv_mirror = SafePointSet::new();
    for (ks, ks_backend) in [
      (keyspace_id, self.backend()),
      (sys_keyspace_id, self.sys_backend()),
    ] {
      let local_bound = safe_point.gc_bound(ks)?;
      let kv_bound = kv_mirror.kv_gc_bound(ks_backend, ks, budget).await?;
      if target_ts < local_bound.min() || target_ts < kv_bound.min() {
        return Err(Error::FlashbackRejected(
          "target timestamp is below the GC safe point",
        ));
      }
    }
    // A task identifier makes the barrier unique per call, so two concurrent
    // flashbacks never overwrite each other's protected timestamp.
    let nonce = self.next_task_id(current_ts, budget).await?;
    let data_reg = SafePointRegistration::new(self.keyspace(), KeyspaceSlot::Sys, 0, nonce);
    arm_kv_slot(
      &kv_mirror,
      self.backend(),
      safe_point,
      (keyspace_id, data_reg.service_id()),
      (target_ts, FLASHBACK_BARRIER_TTL_SEC),
      budget,
    )
    .await?;
    let sys = (sys_keyspace_id != keyspace_id).then(|| {
      (
        sys_keyspace_id,
        SafePointRegistration::new(self.sys_keyspace(), KeyspaceSlot::Sys, 0, nonce),
      )
    });
    if let Some((sys_ks, sys_reg)) = &sys
      && let Err(err) = arm_kv_slot(
        &kv_mirror,
        self.sys_backend(),
        safe_point,
        (*sys_ks, sys_reg.service_id()),
        (target_ts, FLASHBACK_BARRIER_TTL_SEC),
        budget,
      )
      .await
    {
      let (kv_rel, local_rel) = release_kv_slot(
        &kv_mirror,
        self.backend(),
        safe_point,
        keyspace_id,
        data_reg.service_id(),
      )
      .await;
      if let Err(release_err) = kv_rel.and(local_rel) {
        warn!("flashback data barrier released after sys arm failure: {release_err}");
      }
      return Err(err);
    }
    let mut barrier = SharedFlashbackBarrier {
      data_backend: self.backend(),
      sys_backend: self.sys_backend(),
      kv_mirror,
      safe_point,
      keyspace_id,
      data_reg,
      sys,
      target_ts,
      last_renew: Instant::now(),
      data_kv_armed: true,
      data_local_armed: true,
      sys_kv_armed: sys_keyspace_id != keyspace_id,
      sys_local_armed: sys_keyspace_id != keyspace_id,
    };
    let mut pin_ok = true;
    for (ks, ks_backend) in [
      (keyspace_id, self.backend()),
      (sys_keyspace_id, self.sys_backend()),
    ] {
      let protected = safe_point.gc_bound(ks)?;
      let kv_protected = barrier
        .kv_mirror
        .kv_gc_bound(ks_backend, ks, budget)
        .await?;
      if protected.txn_safe_point > target_ts
        || protected.min() > target_ts
        || kv_protected.txn_safe_point > target_ts
        || kv_protected.min() > target_ts
      {
        pin_ok = false;
        break;
      }
    }
    if !pin_ok {
      if let Err(err) = barrier.release().await {
        warn!("flashback barrier released without pinning the safe point: {err}");
      }
      return Err(Error::FlashbackRejected(
        "gc barrier did not pin the transaction safe point",
      ));
    }
    let result = self
      .apply_shared_diff(
        &mut barrier,
        SharedDiff {
          meta,
          target_ts,
          current_ts,
          budget,
          abort,
        },
      )
      .await;
    // A barrier that cannot be released keeps the safe point pinned, so the
    // failure is reported instead of being swallowed by the diff result.
    let release_result = barrier.release().await;
    match (result, release_result) {
      (Ok(outcome), Ok(())) => Ok(outcome),
      (Ok(_), Err(err)) => Err(err),
      (Err(err), _) => Err(err),
    }
  }

  /// Streams the row and index diffs and commits them in bounded batches.
  async fn apply_shared_diff<P: SafePointPlane>(
    &self,
    barrier: &mut SharedFlashbackBarrier<'_, B, P>,
    ctx: SharedDiff<'_>,
  ) -> Result<FlashbackOutcome> {
    let SharedDiff {
      meta,
      target_ts,
      current_ts,
      budget,
      abort,
    } = ctx;
    let current_hlc = tso_to_hlc_u64(current_ts);
    let target_hlc = tso_to_hlc_u64(target_ts);
    let (current, _) = self
      .read_table_at(
        (
          meta.org_id.get(),
          meta.db_id.get(),
          meta.schema_id.get(),
          meta.table_id.get(),
        ),
        Some(current_hlc),
        budget,
      )
      .await?
      .ok_or(Error::TableNotFound(meta.table_id.get()))?;
    if current.table_version != meta.table_version
      || current.column_li != meta.column_li
      || current.index_li != meta.index_li
    {
      return Err(Error::FlashbackRejected(
        "table definition changed since the flashback target",
      ));
    }
    // The diff rewrites rows under the current index layout, so the descriptor
    // at the target must match it. A table that did not exist yet at the target
    // has no layout to compare and restores into the current one.
    if let Some((target_meta, ..)) = read_table_at(
      self.backend(),
      (
        meta.org_id.get(),
        meta.db_id.get(),
        meta.schema_id.get(),
        meta.table_id.get(),
      ),
      Some(target_hlc),
      budget,
    )
    .await?
      && (target_meta.table_version != meta.table_version
        || target_meta.column_li != meta.column_li
        || target_meta.index_li != meta.index_li)
    {
      return Err(Error::FlashbackRejected(
        "table structure differs from the flashback target",
      ));
    }
    let obj = obj_key(
      meta.org_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    let mut writer = DiffWriter::new(self.backend(), current_ts, budget, obj, meta.table_version);
    let mut range_li = vec![row_range(meta.phys_table_id)];
    range_li.extend(index_range_li(meta)?);
    range_li.push(ssi_table_range(meta.phys_table_id));
    let autoid_range = BaseKeyRange::new(
      autoid_table_prefix(meta.org_id.get(), meta.db_id.get(), meta.table_id.get()),
      autoid_table_end(meta.org_id.get(), meta.db_id.get(), meta.table_id.get()),
    );
    let mut applied_n = 0;
    let mut deleted_n = 0;
    for range in &range_li {
      let span = range.to_kv_bounds();
      barrier.renew_if_due(budget).await?;
      let (applied, deleted) = self
        .diff_snapshot_chunked(
          &span,
          (target_hlc, current_hlc),
          &mut writer,
          abort,
          barrier,
        )
        .await?;
      applied_n += applied;
      deleted_n += deleted;
    }
    let data_commit_ts = writer.finish().await?;
    // `SYS_AUTOID` lives in the control plane, so its restore uses the system
    // backend while the table rows and indexes above use the data backend.
    let autoid_span = autoid_range.to_kv_bounds();
    let mut autoid_writer = DiffWriter::new_without_guard(self.sys_backend(), current_ts, budget);
    let autoid_before = applied_n + deleted_n;
    barrier.renew_if_due(budget).await?;
    let (applied, deleted) = self
      .diff_snapshot_chunked(
        &autoid_span,
        (target_hlc, current_hlc),
        &mut autoid_writer,
        abort,
        barrier,
      )
      .await?;
    applied_n += applied;
    deleted_n += deleted;
    let autoid_commit_ts = autoid_writer.finish().await?;
    let commit_ts = if applied_n + deleted_n > autoid_before {
      data_commit_ts.max(autoid_commit_ts)
    } else {
      data_commit_ts
    };
    Ok(FlashbackOutcome {
      applied_n,
      deleted_n,
      isolated: false,
      commit_ts,
    })
  }

  /// Streams one key range page-by-page at `target_hlc` versus `current_hlc`.
  async fn diff_snapshot_chunked<P: SafePointPlane>(
    &self,
    span: &BackfillRange,
    hlc_pair: (HlcTs, HlcTs),
    writer: &mut DiffWriter<'_, B>,
    abort: &AbortToken,
    barrier: &mut SharedFlashbackBarrier<'_, B, P>,
  ) -> Result<(usize, usize)> {
    let (target_hlc, current_hlc) = hlc_pair;
    let (begin, end) = (span.0.as_slice(), span.1.as_slice());
    let mut cursor = begin.to_vec();
    let mut applied_n = 0;
    let mut deleted_n = 0;
    loop {
      if abort.is_aborted() {
        return Err(Error::Timeout(TimeoutKind::Statement));
      }
      if let Some(kind) = writer.budget.expired_kind(Instant::now()) {
        return Err(Error::Timeout(kind));
      }
      barrier.renew_if_due(writer.budget).await?;
      let stale_li = scan_at_limit(writer.backend, &cursor, end, target_hlc, writer.budget).await?;
      let current_li =
        scan_at_limit(writer.backend, &cursor, end, current_hlc, writer.budget).await?;
      let page_cap = match (
        stale_li.len() >= FLASHBACK_SCAN_PAGE as usize,
        current_li.len() >= FLASHBACK_SCAN_PAGE as usize,
      ) {
        (true, true) => stale_li
          .last()
          .map(|p| p.key.clone())
          .zip(current_li.last().map(|p| p.key.clone()))
          .map(|(a, b)| a.min(b)),
        (true, false) => stale_li.last().map(|p| p.key.clone()),
        (false, true) => current_li.last().map(|p| p.key.clone()),
        (false, false) => None,
      };
      let mut s_idx = 0;
      let mut c_idx = 0;
      let in_page = |key: &[u8]| page_cap.as_ref().is_none_or(|cap| key <= cap.as_slice());
      while s_idx < stale_li.len() || c_idx < current_li.len() {
        let s_entry = stale_li.get(s_idx).filter(|p| in_page(&p.key));
        let c_entry = current_li.get(c_idx).filter(|p| in_page(&p.key));
        match (s_entry, c_entry) {
          (Some(sp), Some(cp)) => match sp.key.cmp(&cp.key) {
            Ordering::Equal => {
              if sp.val != cp.val {
                writer.put(&sp.key, &sp.val);
                applied_n += 1;
              }
              s_idx += 1;
              c_idx += 1;
            }
            Ordering::Less => {
              writer.put(&sp.key, &sp.val);
              applied_n += 1;
              s_idx += 1;
            }
            Ordering::Greater => {
              writer.delete(&cp.key);
              deleted_n += 1;
              c_idx += 1;
            }
          },
          (Some(sp), None) => {
            writer.put(&sp.key, &sp.val);
            applied_n += 1;
            s_idx += 1;
          }
          (None, Some(cp)) => {
            writer.delete(&cp.key);
            deleted_n += 1;
            c_idx += 1;
          }
          (None, None) => break,
        }
        writer.flush_if_full().await?;
      }
      let Some(mut next) = page_cap else {
        break;
      };
      next.push(0);
      if !end.is_empty() && next.as_slice() >= end {
        break;
      }
      cursor = next;
      maybe_yield().await;
    }
    Ok((applied_n, deleted_n))
  }
}

/// Scans at most [`FLASHBACK_SCAN_PAGE`] pairs in `[begin, end)` at `read_ts`.
async fn scan_at_limit<B: KvStore>(
  backend: &B,
  begin: &[u8],
  end: &[u8],
  read_ts: HlcTs,
  budget: TimeoutBudget,
) -> Result<Vec<KvPair>> {
  let deadline = budget.effective_deadline_checked()?;
  Ok(
    backend
      .scan(
        &KeyRange::forward(begin.to_vec(), end.to_vec(), FLASHBACK_SCAN_PAGE as usize),
        Some(read_ts),
        deadline,
      )
      .await?,
  )
}

/// Exclusive durable table lock held for one shared flashback.
struct SharedTableLock<B: KvStore> {
  catalog: Catalog<B>,
  scope: TableLockScope,
  holder: TableLockHolderId,
}

impl<B: KvStore + Clone> SharedTableLock<B> {
  /// Acquires the access-exclusive table lock, waiting out conflicting DML.
  async fn acquire(
    backend: B,
    meta: &TableMeta,
    lock_owner: LeaseOwnerId,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Self> {
    let catalog = Catalog::without_metering(backend)?;
    let scope = TableLockScope {
      org_id: meta.org_id.get(),
      db_id: meta.db_id.get(),
      table_id: meta.table_id.get(),
    };
    let holder = TableLockHolderId {
      holder_id: FLASHBACK_TABLE_LOCK_HOLDER,
      owner_id: lock_owner,
    };
    loop {
      if abort.is_aborted() {
        return Err(Error::Timeout(TimeoutKind::Statement));
      }
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(Error::Timeout(kind));
      }
      match catalog
        .acquire_table_lock_with_owner_kind(
          scope,
          holder,
          LeaseOwnerKind::Node,
          FLASHBACK_TABLE_LOCK_MODE,
          budget,
        )
        .await?
      {
        TableLockAcquire::Acquired => {
          return Ok(Self {
            catalog,
            scope,
            holder,
          });
        }
        TableLockAcquire::Conflict => maybe_yield().await,
      }
    }
  }

  /// Releases the table lock and its guard row.
  async fn release(self, budget: TimeoutBudget) -> Result<()> {
    self
      .catalog
      .release_table_lock(self.scope, self.holder, FLASHBACK_TABLE_LOCK_MODE, budget)
      .await?;
    Ok(())
  }
}

/// Inputs of one shared flashback diff.
struct SharedDiff<'a> {
  meta: &'a TableMeta,
  target_ts: u64,
  current_ts: u64,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
}

/// Bounded writer that commits one flashback diff batch at a time.
struct DiffWriter<'a, B: KvStore> {
  backend: &'a B,
  budget: TimeoutBudget,
  lock_key: Vec<u8>,
  expected_version: u64,
  mutation_li: Vec<CatalogMutation>,
  commit_ts: u64,
}

impl<'a, B: KvStore> DiffWriter<'a, B> {
  fn new(
    backend: &'a B,
    snapshot_ts: u64,
    budget: TimeoutBudget,
    lock_key: Vec<u8>,
    expected_version: u64,
  ) -> Self {
    Self {
      backend,
      budget,
      lock_key,
      expected_version,
      mutation_li: Vec::new(),
      commit_ts: snapshot_ts,
    }
  }

  /// Builds a writer for rows in a keyspace that has no descriptor lock row.
  fn new_without_guard(backend: &'a B, snapshot_ts: u64, budget: TimeoutBudget) -> Self {
    Self {
      backend,
      budget,
      lock_key: Vec::new(),
      expected_version: 0,
      mutation_li: Vec::new(),
      commit_ts: snapshot_ts,
    }
  }

  fn put(&mut self, key: &[u8], value: &[u8]) {
    self.prepare_batch();
    self.mutation_li.push(CatalogMutation::put(key, value));
  }

  fn delete(&mut self, key: &[u8]) {
    self.prepare_batch();
    self.mutation_li.push(CatalogMutation::delete(key));
  }

  /// Locks the descriptor row once per batch.
  fn prepare_batch(&mut self) {
    if self.lock_key.is_empty() {
      return;
    }
    if self.mutation_li.is_empty() {
      self
        .mutation_li
        .push(CatalogMutation::lock(&self.lock_key).with_cond(WriteCond::IfPresent));
    }
  }

  async fn flush_if_full(&mut self) -> Result<()> {
    if self.mutation_li.len() >= FLASHBACK_COMMIT_BATCH {
      self.flush().await?;
    }
    Ok(())
  }

  async fn flush(&mut self) -> Result<()> {
    if self.mutation_li.is_empty() {
      return Ok(());
    }
    // Every batch is its own transaction, revalidating the descriptor row
    // inside `txn` before committing row updates.
    let deadline = self.budget.effective_deadline_checked()?;
    let txn = self.backend.begin(deadline).await?;
    if !self.lock_key.is_empty() {
      let raw = match txn.get(&self.lock_key, deadline).await {
        Ok(Some(raw)) => raw,
        Ok(None) => {
          let _ = txn.rollback().await;
          return Err(Error::InvalidTable("flashback table disappeared"));
        }
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err.into());
        }
      };
      match TableMeta::decode_version(&raw) {
        Ok(ver) if ver == self.expected_version => {}
        Ok(_) => {
          let _ = txn.rollback().await;
          return Err(Error::InvalidTable(
            "concurrent ddl changed the table descriptor during flashback",
          ));
        }
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err.into());
        }
      }
    }
    let batch = take(&mut self.mutation_li);
    self.commit_ts = commit_ddl_txn_mutations(self.backend, txn, batch, self.budget).await?;
    Ok(())
  }

  async fn finish(mut self) -> Result<u64> {
    self.flush().await?;
    Ok(self.commit_ts)
  }
}
