//! Shared and isolated table flashback.

use core::cmp::Ordering;
use std::time::Instant;

use anydb_base::{KeyRange, TimeoutBudget};
use anydb_catalog::{FIRST_USER_PHYS_TABLE_ID, TableMeta};
use anydb_kv::{GcBound, GcPd, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_store::row_scope_range;
use hio::maybe_yield;

use super::{
  DdlCall, DdlExecutor, FLASHBACK_SCAN_PAGE, FlashbackOutcome, FlashbackTarget,
  RegionFlashbackHook, index_range_li, read_table_at, validate_table,
};
use crate::{
  error::{Error, Result},
  gc::range_pair,
  job::commit_mutation_li_at,
};

/// Seconds a flashback barrier pins the GC safe point below its target.
const FLASHBACK_BARRIER_TTL_SEC: i64 = 600;

impl<B: KvClient> DdlExecutor<B> {
  /// Restores one shared (Mode A) table with an atomic transactional diff.
  ///
  /// The PD GC safe point is read from `pd` and a temporary service barrier
  /// pins it at `target_ts`, so history the diff still needs cannot be
  /// collected. All row and index mutations commit in one transaction whose
  /// start timestamp is the observed current TSO, so a concurrent DML after
  /// that point conflicts instead of being torn.
  pub async fn flashback_shared<P: GcPd>(
    &self,
    pd: &P,
    meta: &TableMeta,
    target_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<FlashbackOutcome> {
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
    let barrier_id = flashback_barrier_id(keyspace_id);
    pd.set_gc_barrier(
      keyspace_id,
      &barrier_id,
      target_ts,
      FLASHBACK_BARRIER_TTL_SEC,
    )
    .await?;
    let result = self
      .apply_shared_diff(meta, scope, target_ts, current_ts, budget)
      .await;
    let _ = pd.delete_gc_barrier(keyspace_id, &barrier_id).await;
    result
  }

  /// Streams the row and index diffs and commits them atomically.
  async fn apply_shared_diff(
    &self,
    meta: &TableMeta,
    scope: anydb_base::ScopeId,
    target_ts: u64,
    current_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<FlashbackOutcome> {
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
    let mut range_li = vec![row_scope_range(meta.phys_table_id, Some(scope))];
    range_li.extend(index_range_li(meta, scope)?);
    let mut mutation_li = Vec::new();
    let mut applied_n = 0;
    let mut deleted_n = 0;
    for range in &range_li {
      let (applied, deleted) = self
        .diff_snapshot_chunked(range, target_ts, current_ts, &mut mutation_li, budget)
        .await?;
      applied_n += applied;
      deleted_n += deleted;
    }
    let commit_ts = if mutation_li.is_empty() {
      current_ts
    } else {
      commit_mutation_li_at(self.backend(), mutation_li, current_ts, budget).await?
    };
    Ok(FlashbackOutcome {
      applied_n,
      deleted_n,
      isolated: false,
      commit_ts,
    })
  }

  /// Streams one key range page-by-page at `target_ts` versus `current_ts`.
  async fn diff_snapshot_chunked(
    &self,
    range: &KeyRange,
    target_ts: u64,
    current_ts: u64,
    mutation_li: &mut Vec<MutationEntry>,
    budget: TimeoutBudget,
  ) -> Result<(usize, usize)> {
    let (mut cursor, end) = range_pair(range);
    let mut applied_n = 0;
    let mut deleted_n = 0;
    loop {
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(Error::Timeout(kind));
      }
      let stale_li = self
        .scan_at_limit(&cursor, &end, target_ts, ReadMode::StaleRead, budget)
        .await?;
      let current_li = self
        .scan_at_limit(&cursor, &end, current_ts, ReadMode::Leader, budget)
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
                mutation_li.push(MutationEntry::put(sk, sv));
                applied_n += 1;
              }
              s_idx += 1;
              c_idx += 1;
            }
            Ordering::Less => {
              mutation_li.push(MutationEntry::put(sk, sv));
              applied_n += 1;
              s_idx += 1;
            }
            Ordering::Greater => {
              mutation_li.push(MutationEntry::delete(ck));
              deleted_n += 1;
              c_idx += 1;
            }
          },
          (Some((sk, sv)), None) => {
            mutation_li.push(MutationEntry::put(sk, sv));
            applied_n += 1;
            s_idx += 1;
          }
          (None, Some((ck, _))) => {
            mutation_li.push(MutationEntry::delete(ck));
            deleted_n += 1;
            c_idx += 1;
          }
          (None, None) => break,
        }
      }
      let Some(mut next) = page_cap else {
        break;
      };
      next.push(0);
      if !end.is_empty() && next >= end {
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

/// Namespaced identifier of the temporary flashback GC barrier.
fn flashback_barrier_id(keyspace_id: u32) -> String {
  format!("anydb_ks{keyspace_id}_flashback")
}
