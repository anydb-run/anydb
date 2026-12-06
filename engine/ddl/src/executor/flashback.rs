//! Shared and isolated table flashback.

use core::{cmp::Ordering, mem::take};
use std::time::Instant;

use anydb_base::{ScopeId, TimeoutBudget, TimeoutKind};
use anydb_catalog::{FIRST_USER_PHYS_TABLE_ID, TableMeta, obj_key};
use anydb_kv::{GcBound, GcPd, GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_store::row_scope_range;
use hio::maybe_yield;
use hio_sync::AbortToken;

use super::{
  DdlCall, DdlExecutor, FLASHBACK_COMMIT_BATCH, FLASHBACK_SCAN_PAGE, FlashbackOutcome,
  FlashbackTarget, RegionFlashbackHook, index_range_li, read_table_at, validate_table,
};
use crate::{
  error::{Error, Result},
  gc::range_pair,
  job::commit_mutation_li_at,
};

/// Seconds a flashback barrier pins the GC safe point below its target.
const FLASHBACK_BARRIER_TTL_SEC: i64 = 600;
/// Age at which a running flashback renews its GC barrier.
const FLASHBACK_BARRIER_RENEW_SEC: u64 = 300;

/// Renews the temporary GC barrier of one running flashback.
struct BarrierLease<'a, P: GcPd> {
  pd: &'a P,
  keyspace_id: u32,
  barrier_id: String,
  target_ts: u64,
  last_renew: Instant,
}

impl<P: GcPd> BarrierLease<'_, P> {
  /// Extends the barrier before half of its original TTL elapses.
  async fn renew_if_due(&mut self) -> Result<()> {
    if self.last_renew.elapsed().as_secs() < FLASHBACK_BARRIER_RENEW_SEC {
      return Ok(());
    }
    self
      .pd
      .set_gc_barrier(
        self.keyspace_id,
        &self.barrier_id,
        self.target_ts,
        FLASHBACK_BARRIER_TTL_SEC,
      )
      .await?;
    self.last_renew = Instant::now();
    Ok(())
  }
}

impl<B: KvClient> DdlExecutor<B> {
  /// Restores one shared (Mode A) table with a bounded transactional diff.
  ///
  /// A unique per-call PD GC barrier pins the transaction safe point at
  /// `target_ts`, and the state is re-read to prove the barrier took effect
  /// before any history is touched. The descriptor row is locked in every
  /// batch, so a concurrent DDL conflicts instead of tearing the restored
  /// schema. Mutations commit in bounded batches instead of one unbounded
  /// transaction.
  pub async fn flashback_shared<P: GcPd>(
    &self,
    pd: &P,
    meta: &TableMeta,
    target_ts: u64,
    call: DdlCall<'_>,
  ) -> Result<FlashbackOutcome> {
    let DdlCall { budget, abort } = call;
    validate_table(meta)?;
    super::validate_column_li(meta)?;
    let scope = meta.scope_id.ok_or(Error::FlashbackRejected(
      "shared flashback requires a Mode A table",
    ))?;
    let current_ts = self.backend().tso().await?;
    if target_ts == 0 {
      return Err(Error::FlashbackRejected(
        "target timestamp must be non-zero",
      ));
    }
    if target_ts >= current_ts {
      return Err(Error::FlashbackRejected(
        "target timestamp is not in the past",
      ));
    }
    let keyspace_id = self.backend().keyspace().id().get();
    let state = pd.get_gc_state(keyspace_id).await?;
    let safe = GcBound::from_state(&state);
    if target_ts < safe.min() {
      return Err(Error::FlashbackRejected(
        "target timestamp is below the GC safe point",
      ));
    }
    // A task identifier makes the barrier unique per call, so two concurrent
    // flashbacks never overwrite each other's protected timestamp.
    let nonce = self
      .next_task_id(meta.tenant_id.get(), meta.db_id.get(), current_ts, budget)
      .await?;
    let barrier_id = flashback_barrier_id(keyspace_id, nonce);
    pd.set_gc_barrier(
      keyspace_id,
      &barrier_id,
      target_ts,
      FLASHBACK_BARRIER_TTL_SEC,
    )
    .await?;
    let protected = pd.get_gc_state(keyspace_id).await?;
    if protected.txn_safe_point > target_ts || GcBound::from_state(&protected).min() > target_ts {
      let _ = pd.delete_gc_barrier(keyspace_id, &barrier_id).await;
      return Err(Error::FlashbackRejected(
        "gc barrier did not pin the transaction safe point",
      ));
    }
    let mut lease = BarrierLease {
      pd,
      keyspace_id,
      barrier_id: barrier_id.clone(),
      target_ts,
      last_renew: Instant::now(),
    };
    let result = self
      .apply_shared_diff(
        &mut lease,
        SharedDiff {
          meta,
          scope,
          target_ts,
          current_ts,
          budget,
          abort,
        },
      )
      .await;
    let _ = pd.delete_gc_barrier(keyspace_id, &barrier_id).await;
    result
  }

  /// Streams the row and index diffs and commits them in bounded batches.
  async fn apply_shared_diff<P: GcPd>(
    &self,
    lease: &mut BarrierLease<'_, P>,
    ctx: SharedDiff<'_>,
  ) -> Result<FlashbackOutcome> {
    let SharedDiff {
      meta,
      scope,
      target_ts,
      current_ts,
      budget,
      abort,
    } = ctx;
    let (current, _) = read_table_at(
      self.backend(),
      (
        meta.tenant_id.get(),
        meta.db_id.get(),
        meta.schema_id.get(),
        meta.table_id.get(),
      ),
      current_ts,
      budget,
    )
    .await?
    .ok_or(Error::TableNotFound(meta.table_id.get()))?;
    if current.table_version != meta.table_version
      || current.scope_id != meta.scope_id
      || current.column_li != meta.column_li
      || current.index_li != meta.index_li
    {
      return Err(Error::FlashbackRejected(
        "table definition changed since the flashback target",
      ));
    }
    let obj = obj_key(
      meta.tenant_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    let mut writer = DiffWriter::new(self.backend(), current_ts, budget, obj, meta.table_version);
    let mut range_li = vec![row_scope_range(meta.phys_table_id, Some(scope))];
    range_li.extend(index_range_li(meta, scope)?);
    let mut applied_n = 0;
    let mut deleted_n = 0;
    for range in &range_li {
      let span = range_pair(range);
      for span in self.backfill_task_li(&span) {
        lease.renew_if_due().await?;
        let (applied, deleted) = self
          .diff_snapshot_chunked(&span, (target_ts, current_ts), &mut writer, abort, lease)
          .await?;
        applied_n += applied;
        deleted_n += deleted;
      }
    }
    let commit_ts = writer.finish().await?;
    Ok(FlashbackOutcome {
      applied_n,
      deleted_n,
      isolated: false,
      commit_ts,
    })
  }

  /// Streams one key range page-by-page at `target_ts` versus `current_ts`.
  async fn diff_snapshot_chunked<P: GcPd>(
    &self,
    span: &super::BackfillRange,
    ts_pair: (u64, u64),
    writer: &mut DiffWriter<'_, B>,
    abort: &AbortToken,
    lease: &mut BarrierLease<'_, P>,
  ) -> Result<(usize, usize)> {
    let (target_ts, current_ts) = ts_pair;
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
      lease.renew_if_due().await?;
      let stale_li = self
        .scan_at_limit(&cursor, end, target_ts, ReadMode::StaleRead, writer.budget)
        .await?;
      let current_li = self
        .scan_at_limit(&cursor, end, current_ts, ReadMode::Leader, writer.budget)
        .await?;
      let page_cap = match (
        stale_li.len() >= FLASHBACK_SCAN_PAGE as usize,
        current_li.len() >= FLASHBACK_SCAN_PAGE as usize,
      ) {
        (true, true) => stale_li
          .last()
          .map(|(k, _)| k.clone())
          .zip(current_li.last().map(|(k, _)| k.clone()))
          .map(|(a, b)| a.min(b)),
        (true, false) => stale_li.last().map(|(k, _)| k.clone()),
        (false, true) => current_li.last().map(|(k, _)| k.clone()),
        (false, false) => None,
      };
      let mut s_idx = 0;
      let mut c_idx = 0;
      let in_page = |key: &[u8]| page_cap.as_ref().is_none_or(|cap| key <= cap.as_slice());
      while s_idx < stale_li.len() || c_idx < current_li.len() {
        let s_entry = stale_li.get(s_idx).filter(|(k, _)| in_page(k));
        let c_entry = current_li.get(c_idx).filter(|(k, _)| in_page(k));
        match (s_entry, c_entry) {
          (Some((sk, sv)), Some((ck, cv))) => match sk.cmp(ck) {
            Ordering::Equal => {
              if sv != cv {
                writer.put(sk, sv);
                applied_n += 1;
              }
              s_idx += 1;
              c_idx += 1;
            }
            Ordering::Less => {
              writer.put(sk, sv);
              applied_n += 1;
              s_idx += 1;
            }
            Ordering::Greater => {
              writer.delete(ck);
              deleted_n += 1;
              c_idx += 1;
            }
          },
          (Some((sk, sv)), None) => {
            writer.put(sk, sv);
            applied_n += 1;
            s_idx += 1;
          }
          (None, Some((ck, _))) => {
            writer.delete(ck);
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

  /// Scans at most [`FLASHBACK_SCAN_PAGE`] pairs in `[begin, end)` at `ts`.
  async fn scan_at_limit(
    &self,
    begin: &[u8],
    end: &[u8],
    ts: u64,
    mode: ReadMode,
    budget: TimeoutBudget,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    Ok(
      self
        .backend()
        .scan(ScanReq {
          begin: begin.to_vec(),
          end: end.to_vec(),
          limit: FLASHBACK_SCAN_PAGE,
          ts,
          mode,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: crate::INTERNAL_DDL_SOURCE,
          budget,
          now: Instant::now(),
        })
        .await?,
    )
  }

  /// Restores one isolated physical table through the Region-level hook.
  pub async fn flashback_isolated<P: GcPd, H: RegionFlashbackHook>(
    &self,
    pd: &P,
    meta: &TableMeta,
    target: FlashbackTarget,
    hook: &mut H,
    call: DdlCall<'_>,
  ) -> Result<FlashbackOutcome> {
    let FlashbackTarget {
      target_ts,
      authorized,
    } = target;
    let DdlCall { budget, abort } = call;
    validate_table(meta)?;
    if meta.scope_id.is_some() {
      return Err(Error::FlashbackRejected(
        "shared table must use stale-read flashback",
      ));
    }
    if meta.phys_table_id < FIRST_USER_PHYS_TABLE_ID {
      return Err(Error::FlashbackRejected("reserved physical table"));
    }
    if !authorized {
      return Err(Error::InsufficientPrivilege);
    }
    let current_ts = self.backend().tso().await?;
    if target_ts == 0 {
      return Err(Error::FlashbackRejected(
        "target timestamp must be non-zero",
      ));
    }
    if target_ts >= current_ts {
      return Err(Error::FlashbackRejected(
        "target timestamp is not in the past",
      ));
    }
    let keyspace_id = self.backend().keyspace().id().get();
    let state = pd.get_gc_state(keyspace_id).await?;
    let safe = GcBound::from_state(&state);
    if target_ts < safe.min() {
      return Err(Error::FlashbackRejected(
        "target timestamp is below the GC safe point",
      ));
    }
    hook
      .prepare(meta.phys_table_id, target_ts, budget, abort)
      .await?;
    let commit_ts = hook
      .flashback(meta.phys_table_id, target_ts, budget, abort)
      .await?;
    Ok(FlashbackOutcome {
      applied_n: 0,
      deleted_n: 0,
      isolated: true,
      commit_ts: if commit_ts == 0 {
        current_ts
      } else {
        commit_ts
      },
    })
  }
}

/// Inputs of one shared flashback diff.
struct SharedDiff<'a> {
  meta: &'a TableMeta,
  scope: ScopeId,
  target_ts: u64,
  current_ts: u64,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
}

/// Bounded writer that commits one flashback diff batch at a time.
struct DiffWriter<'a, B: KvClient> {
  backend: &'a B,
  budget: TimeoutBudget,
  lock_key: Vec<u8>,
  expected_version: u64,
  mutation_li: Vec<MutationEntry>,
  commit_ts: u64,
}

impl<'a, B: KvClient> DiffWriter<'a, B> {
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

  fn put(&mut self, key: &[u8], value: &[u8]) {
    self.prepare_batch();
    self.mutation_li.push(MutationEntry::put(key, value));
  }

  fn delete(&mut self, key: &[u8]) {
    self.prepare_batch();
    self.mutation_li.push(MutationEntry::delete(key));
  }

  /// Locks the descriptor row once per batch.
  fn prepare_batch(&mut self) {
    if self.mutation_li.is_empty() {
      self
        .mutation_li
        .push(MutationEntry::lock(&self.lock_key).with_assertion(Assertion::Exist));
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
    // Every batch is its own transaction. Reusing one start timestamp would
    // make the second prewrite conflict with the descriptor lock committed by
    // the first batch, so take a fresh snapshot and revalidate the descriptor
    // under it before publishing rows.
    let start_ts = self.backend.tso().await?;
    let raw = self
      .backend
      .get(GetReq {
        key_li: vec![self.lock_key.clone()],
        ts: start_ts,
        mode: ReadMode::Leader,
        budget: self.budget,
        now: Instant::now(),
        request_source: Some(crate::INTERNAL_DDL_SOURCE),
      })
      .await?
      .into_iter()
      .next()
      .flatten()
      .ok_or(Error::InvalidTable("flashback table disappeared"))?;
    if TableMeta::decode(&raw)?.table_version != self.expected_version {
      return Err(Error::InvalidTable(
        "concurrent ddl changed the table descriptor during flashback",
      ));
    }
    let batch = take(&mut self.mutation_li);
    self.commit_ts = commit_mutation_li_at(self.backend, batch, start_ts, self.budget).await?;
    Ok(())
  }

  async fn finish(mut self) -> Result<u64> {
    self.flush().await?;
    Ok(self.commit_ts)
  }
}

/// Namespaced identifier of one temporary flashback GC barrier.
fn flashback_barrier_id(keyspace_id: u32, nonce: u64) -> String {
  format!("anydb_ks{keyspace_id}_flashback_{nonce}")
}
