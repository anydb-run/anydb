//! Per-database schema version fences, node lease observation and waits.
//!
//! Every `(org_id, db_id)` advances its own monotonic schema version through
//! [`anydb_catalog::schema_publish_li`], so unrelated databases never publish
//! through one global version key. A convergence wait compares the PD TSO
//! commit timestamp of the published change with each node's applied
//! control-plane CDC watermark, which is comparable across databases.

use core::{
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll},
};
use std::time::{Duration, Instant};

use anydb_base::{TimeoutBudget, TimeoutKind, Tso, strinc, tso_physical_ms};
use anydb_catalog::{
  Error as CatalogError, NodeLease, NodeLeaseState, NodeLeaseWatch, SchemaDiffKind,
  SchemaPublishReq, SchemaVerState, TableMeta, node_lease_key, node_lease_prefix,
  schema_publish_li, schema_ver_key,
};
use anydb_cdc::CdcChange;
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use hio::{Either, maybe_yield, select, time::TimerSlot};
use hio_sync::AbortToken;
use ihash::{HashSet, HashSetExt};

use super::{DdlExecutor, SchemaEpoch};
use crate::{
  error::{Error, Result},
  job::commit_mutation_li_at,
};

/// Fixed page size of a `SYS_NODE_LEASE` convergence scan.
const NODE_LEASE_PAGE: u32 = 256;
/// Retries a schema-version CAS transaction before surfacing the conflict.
const SCHEMA_CAS_RETRY_CNT: u32 = 8;
/// Initial fallback rescan interval while a convergence barrier waits on a
/// lagging node; cross-core `SYS_NODE_LEASE` broadcasts wake it immediately.
const CONVERGENCE_POLL_BASE_MS: u64 = 50;
/// Maximum fallback rescan interval under exponential backoff.
const CONVERGENCE_POLL_MAX_MS: u64 = 1_000;

impl<B: KvClient> DdlExecutor<B> {
  /// Publishes a schema version bump and its incremental diff atomically.
  ///
  /// The database version and the diff advance in the same transaction through
  /// the catalog's single publish entry. The per-database version row is the
  /// CAS arbitration point: two concurrent mutations of the same database
  /// conflict there and retry, while mutations of different orgs or databases
  /// never touch the same key.
  pub(super) async fn schema_mutation_li(
    &self,
    meta: &TableMeta,
    start_ts: u64,
    kind: SchemaDiffKind,
    budget: TimeoutBudget,
  ) -> Result<(SchemaEpoch, Vec<MutationEntry>)> {
    let raw_li = self
      .backend
      .get(GetReq {
        key_li: vec![schema_ver_key(meta.org_id.get(), meta.db_id.get())],
        ts: start_ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(crate::INTERNAL_DDL_SOURCE),
      })
      .await?;
    let db_raw = raw_li.into_iter().next().flatten();
    let state = SchemaVerState::decode(db_raw.as_deref())?;
    let publish = schema_publish_li(SchemaPublishReq {
      org_id: meta.org_id,
      db_id: meta.db_id,
      schema_id: meta.schema_id,
      table_id: meta.table_id,
      kind,
      start_ts,
      state,
    })?;
    let fence = SchemaEpoch {
      org_id: meta.org_id,
      db_id: meta.db_id,
      // Callers replace this placeholder with the transaction commit TSO once
      // the publish batch commits.
      epoch: start_ts,
    };
    Ok((fence, publish.mutation_li))
  }

  /// Waits until every live node applied `fence.epoch` (a commit TSO), or its
  /// lease expired.
  pub async fn schema_barrier(
    &self,
    fence: SchemaEpoch,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    self
      .wait_schema_convergence_until(fence, None, budget, abort)
      .await
  }

  /// Waits until every live node applied `fence.epoch`, treating this core's
  /// own committed fence as proven for its local node without raising the
  /// node's consumed control watermark.
  pub async fn schema_barrier_with_local_commit(
    &self,
    fence: SchemaEpoch,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    self.wait_schema_convergence(fence, budget, abort).await
  }

  /// Records a locally committed DDL phase and waits for convergence.
  pub(super) async fn wait_schema_convergence(
    &self,
    fence: SchemaEpoch,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    // The commit proves this one change for the committing core, but it must
    // never raise the node's consumed watermark over earlier unseen changes.
    self
      .wait_schema_convergence_until(fence, Some(fence.epoch), budget, abort)
      .await
  }

  /// Waits until every live node applied the commit timestamp of one published
  /// change.
  ///
  /// One lease scan seeds a [`NodeLeaseWatch`] per live node. The barrier then
  /// blocks on one aggregate wake channel instead of selecting a single node's
  /// receiver: any lease commit, whether reported by CDC or by the periodic
  /// scan, wakes every waiter. A reusable [`TimerSlot`] fires only for the
  /// earliest lagging lease expiry (or the statement deadline), so a lagging
  /// node is waited on for its whole lease TTL and a converged cluster arms no
  /// timer at all.
  async fn wait_schema_convergence_until(
    &self,
    fence: SchemaEpoch,
    local_commit: Option<u64>,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    let mut timer = pin!(TimerSlot::new());
    let mut wake = self.node_wake.subscribe();
    let mut poll_ms = CONVERGENCE_POLL_BASE_MS;
    loop {
      abort
        .check()
        .map_err(|_| Error::Timeout(TimeoutKind::Statement))?;
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(Error::Timeout(kind));
      }
      let ts = self.backend.tso().await?;
      let now_ms = tso_physical_ms(ts);
      let lease_li = self.node_lease_li(ts, budget).await?;
      let mut live_id_li = HashSet::new();
      let mut lagging_cnt = 0_usize;
      let mut deadline = budget.effective_deadline();
      for lease in lease_li {
        if !lease.is_live(now_ms) {
          continue;
        }
        live_id_li.insert(lease.node_id.get());
        let applied = match self
          .local_node
          .as_ref()
          .filter(|local| local.node_id == lease.node_id.get())
        {
          Some(local) => (local.applied)(local_commit).unwrap_or(lease.applied_control_ts),
          None => {
            let state = self.observe_node_lease(&lease, ts)?;
            state
              .lease
              .map_or(lease.applied_control_ts, |seen| seen.applied_control_ts)
          }
        };
        if applied >= fence.epoch {
          continue;
        }
        lagging_cnt = lagging_cnt.saturating_add(1);
        let remaining_ms = lease.expire_ts_ms.saturating_sub(now_ms);
        if let Some(expire) = Instant::now().checked_add(Duration::from_millis(remaining_ms)) {
          deadline = Some(deadline.map_or(expire, |current| current.min(expire)));
        }
      }
      // A node that stopped heartbeating must not keep its watcher resident.
      self.prune_node_watch(&live_id_li);
      if lagging_cnt == 0 {
        return Ok(());
      }
      let poll = Instant::now().checked_add(Duration::from_millis(poll_ms));
      if let Some(poll) = poll {
        deadline = Some(deadline.map_or(poll, |current| current.min(poll)));
      }
      if let Some(deadline) = deadline {
        timer.as_mut().arm(deadline);
      } else {
        timer.as_mut().disarm();
      }
      let slot = SlotWait {
        slot: timer.as_mut(),
      };
      match select(abort.aborted(), select(wake.changed(), slot)).await {
        Either::Left(()) => return Err(Error::Timeout(TimeoutKind::Statement)),
        // A lease broadcast resets fallback polling to the base interval.
        Either::Right(Either::Left(_)) => poll_ms = CONVERGENCE_POLL_BASE_MS,
        // Timer expiry doubles the fallback interval up to the cap.
        Either::Right(Either::Right(())) => {
          poll_ms = poll_ms.saturating_mul(2).min(CONVERGENCE_POLL_MAX_MS);
        }
      }
    }
  }

  /// Applies one committed control-plane change to the watched node leases.
  ///
  /// Called by the CDC consumer; the change is routed straight to its node's
  /// watcher, so an update never walks every watched node. A change for a
  /// not-yet-watched node still wakes every barrier once: the watcher list is
  /// seeded by a lease scan, so a commit racing the first scan would otherwise
  /// wait for the whole node lease TTL.
  pub fn apply_node_lease_change(&self, change: &CdcChange) -> Result<bool> {
    let Some(node_id) = node_id_of_lease_key(&change.key) else {
      return Ok(false);
    };
    let applied = match self.node_watch_li.borrow().get(&node_id) {
      Some(watch) => watch.apply_cdc(change)?,
      None => {
        self.wake_node_barrier();
        return Ok(false);
      }
    };
    if applied {
      self.wake_node_barrier();
    }
    Ok(applied)
  }

  /// Applies one committed lease row already decoded by the caller.
  pub fn apply_node_lease_row(
    &self,
    node_id: u64,
    lease: &NodeLease,
    version: Tso,
  ) -> Result<bool> {
    let raw = lease.encode();
    let key = node_lease_key(node_id);
    let applied = match self.node_watch_li.borrow().get(&node_id) {
      Some(watch) => watch.apply_change(&key, Some(&raw), version)?,
      None => {
        self.wake_node_barrier();
        return Ok(false);
      }
    };
    if applied {
      self.wake_node_barrier();
    }
    Ok(applied)
  }

  /// Seeds or refreshes the watch of one live node and returns its latest
  /// committed state.
  fn observe_node_lease(&self, lease: &NodeLease, ts: u64) -> Result<NodeLeaseState> {
    let raw = lease.encode();
    let key = node_lease_key(lease.node_id.get());
    let mut watch_li = self.node_watch_li.borrow_mut();
    let watch = watch_li
      .entry(lease.node_id.get())
      .or_insert_with(|| NodeLeaseWatch::new(lease.node_id.get()).0);
    watch.apply_change(&key, Some(&raw), Tso::new(ts))?;
    let mut rx = watch.subscribe();
    Ok(*rx.borrow_and_update())
  }

  /// Drops watchers of nodes that are no longer live or visible.
  fn prune_node_watch(&self, live_id_li: &HashSet<u64>) {
    self
      .node_watch_li
      .borrow_mut()
      .retain(|node_id, _| live_id_li.contains(node_id));
  }

  /// Wakes every barrier waiting on the aggregate node wake channel.
  pub fn wake_node_barrier(&self) {
    let _ = self
      .node_wake
      .send_modify(|version| *version = version.wrapping_add(1));
  }

  /// Retries one transaction whose snapshot read included `SYS_SCHEMA_VER`.
  ///
  /// Concurrent mutations of the same database contend on its own version row,
  /// while other databases advance independently. A CAS loss is transient: the
  /// caller re-reads the current descriptor at a fresh `start_ts` and rebuilds
  /// the whole mutation batch instead of surfacing a serialization failure.
  pub(super) async fn retry_schema_cas<T, F, Fut>(
    &self,
    budget: TimeoutBudget,
    mut attempt: F,
  ) -> Result<T>
  where
    F: FnMut(u64) -> Fut,
    Fut: Future<Output = Result<T>>,
  {
    let mut retry = 0_u32;
    loop {
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(Error::Timeout(kind));
      }
      let start_ts = self.backend.tso().await?;
      match attempt(start_ts).await {
        Ok(value) => return Ok(value),
        Err(err) if super::types::is_retryable_write(&err) && retry < SCHEMA_CAS_RETRY_CNT => {
          retry = retry.saturating_add(1);
          maybe_yield().await;
        }
        Err(err) => return Err(err),
      }
    }
  }

  /// Pages through the durable node leases.
  ///
  /// A malformed `SYS_NODE_LEASE` row is surfaced instead of skipped: silently
  /// dropping it would let the convergence barrier and the GC watermark
  /// ignore a live node and declare a cluster state that does not exist.
  pub(super) async fn node_lease_li(
    &self,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<NodeLease>> {
    let begin = node_lease_prefix();
    let end = strinc(&begin).ok_or_else(|| Error::Catalog(Box::new(CatalogError::CorruptKey)))?;
    let mut cursor = begin;
    let mut out = Vec::new();
    loop {
      let pair_li = self
        .backend
        .scan(ScanReq {
          begin: cursor.clone(),
          end: end.clone(),
          limit: NODE_LEASE_PAGE,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: crate::INTERNAL_SCHEMA_SOURCE,
          budget,
          now: Instant::now(),
        })
        .await?;
      let Some(last) = pair_li.last().map(|(key, _)| key.clone()) else {
        break;
      };
      let full_page = pair_li.len() == NODE_LEASE_PAGE as usize;
      for (_, raw) in pair_li {
        out.push(NodeLease::decode(&raw)?);
      }
      if !full_page {
        break;
      }
      cursor = anydb_base::next_key(&last);
      if cursor >= end {
        break;
      }
    }
    Ok(out)
  }

  /// Commits one schema-fenced batch at `start_ts`.
  pub(super) async fn commit_schema_li(
    &self,
    start_ts: u64,
    mutation_li: Vec<MutationEntry>,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    commit_mutation_li_at(&self.backend, mutation_li, start_ts, budget).await
  }
}

/// Node identifier encoded in one `SYS_NODE_LEASE` key.
fn node_id_of_lease_key(key: &[u8]) -> Option<u64> {
  let prefix = node_lease_prefix();
  let raw = key.strip_prefix(prefix.as_slice())?;
  let word: [u8; 8] = raw.try_into().ok()?;
  Some(u64::from_be_bytes(word))
}

/// Future adapter polling the barrier's borrowed timer slot.
struct SlotWait<'a> {
  slot: Pin<&'a mut TimerSlot>,
}

impl Future for SlotWait<'_> {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    self.get_mut().slot.as_mut().poll_elapsed(cx)
  }
}
