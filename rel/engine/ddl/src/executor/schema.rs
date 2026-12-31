//! Per-database schema version fences, node lease observation and waits.
//!
//! Every `(org_id, db_id)` advances its own monotonic schema version through
//! [`anydb_catalog::schema_publish_li`], so unrelated databases never publish
//! through one global version key. A convergence wait compares the TSO commit
//! timestamp of the published change with each node's applied control-plane
//! CDC watermark, which is comparable across databases.

use core::{
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll},
};
use std::time::{Duration, Instant};

use anydb_base::{
  TSO_LOGICAL_BIT, TimeoutBudget, TimeoutKind, Tso, hio_ctrl::ExpBackoff, hlc_to_tso_u64,
  now_instant, tso_physical_ms,
};
use anydb_catalog::{
  CatalogMutation, Error as CatalogError, NodeLease, NodeLeaseState, NodeLeaseWatch,
  SchemaDiffKind, SchemaPublishReq, SchemaVerState, TableMeta, node_lease_prefix,
  schema_publish_li, schema_ver_key,
};
use anydb_cdc::CdcChange;
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_type::DeadlineMs;
use hio_exec::{Either, TimerSlot, maybe_yield, select};
use hio_sync::AbortToken;
use ihash::{HashSet, HashSetExt};
use ordkey::{next_key, prefix_end};

use super::{DdlExecutor, LocalWatermarkSource, SchemaEpoch, is_retryable_write};
use crate::error::{Error, Result, commit_ddl_txn_mutations};

/// Fixed page size of a `SYS_NODE_LEASE` convergence scan.
const NODE_LEASE_PAGE: usize = 256;
/// Retries a schema-version CAS transaction before surfacing the conflict.
const SCHEMA_CAS_RETRY_CNT: u32 = 8;
/// Initial fallback rescan interval while a convergence barrier waits on a
/// lagging node; cross-core `SYS_NODE_LEASE` broadcasts wake it immediately.
const CONVERGENCE_POLL_BASE_MS: u64 = 50;
/// Maximum fallback rescan interval under exponential backoff.
const CONVERGENCE_POLL_MAX_MS: u64 = 1_000;
/// Physical-millisecond step of one packed TSO.
const TSO_MS_STEP: u64 = 1_u64 << TSO_LOGICAL_BIT;

/// Fallback rescan backoff while a convergence barrier waits on a lagging node.
pub fn convergence_backoff() -> ExpBackoff {
  ExpBackoff::from_duration(
    Duration::from_millis(CONVERGENCE_POLL_BASE_MS),
    Duration::from_millis(CONVERGENCE_POLL_MAX_MS),
  )
}

impl<B: KvStore, W: LocalWatermarkSource> DdlExecutor<B, W> {
  /// Publishes a schema version bump and its incremental diff atomically.
  ///
  /// The database version and the diff advance in the same transaction through
  /// the catalog's single publish entry. The per-database version row is the
  /// CAS arbitration point: two concurrent mutations of the same database
  /// conflict there and retry, while mutations of different orgs or databases
  /// never touch the same key.
  pub(super) async fn schema_mutation_in_txn(
    &self,
    txn: &B::Txn,
    meta: &TableMeta,
    start_ts: u64,
    kind: SchemaDiffKind,
    budget: TimeoutBudget,
  ) -> Result<(SchemaEpoch, Vec<CatalogMutation>)> {
    let deadline = budget.effective_deadline_checked()?;
    let key = schema_ver_key(meta.org_id.get(), meta.db_id.get());
    let db_raw = txn.get(&key, deadline).await?;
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
  async fn wait_schema_convergence_until(
    &self,
    fence: SchemaEpoch,
    local_commit: Option<u64>,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    let mut timer = pin!(TimerSlot::new());
    let mut wake = self.node_wake.subscribe();
    let mut backoff = convergence_backoff().state();
    let mut clock: Option<ConvergenceClock> = None;
    loop {
      abort
        .check()
        .map_err(|_| Error::Timeout(TimeoutKind::Statement))?;
      let deadline_opt = budget.effective_deadline_checked()?;
      let lease_li = self.node_lease_li_latest(deadline_opt).await?;
      let maybe_lag = lease_li
        .iter()
        .any(|lease| self.lease_maybe_lag(lease, fence.epoch, local_commit));
      if !maybe_lag {
        if !self.node_watch_li.borrow().is_empty() {
          let id_li: HashSet<u64> = lease_li.iter().map(|lease| lease.node_id.get()).collect();
          self.prune_node_watch(&id_li);
        }
        return Ok(());
      }
      let (ts, now_ms) = if let Some(clock) = clock.as_ref() {
        clock.now()
      } else {
        let sampled = self.sample_convergence_clock(deadline_opt).await?;
        let pair = sampled.now();
        clock = Some(sampled);
        pair
      };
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
          Some(local) => local
            .applied
            .local_applied(local_commit)
            .unwrap_or(lease.applied_control_ts),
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
        if let Some(expire) = now_instant().checked_add(Duration::from_millis(remaining_ms)) {
          deadline = Some(deadline.map_or(expire, |current| current.min(expire)));
        }
      }
      // A node that stopped heartbeating must not keep its watcher resident.
      self.prune_node_watch(&live_id_li);
      if lagging_cnt == 0 {
        return Ok(());
      }
      let poll = now_instant().checked_add(backoff.next_delay());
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
        Either::Right(Either::Left(_)) => backoff.reset(),
        // Timer expiry keeps the backoff attempt already advanced by the wait.
        Either::Right(Either::Right(())) => {}
      }
    }
  }

  /// Whether one scanned lease can still lag `fence` before liveness filtering.
  fn lease_maybe_lag(&self, lease: &NodeLease, fence: u64, local_commit: Option<u64>) -> bool {
    let applied = match self
      .local_node
      .as_ref()
      .filter(|local| local.node_id == lease.node_id.get())
    {
      Some(local) => local
        .applied
        .local_applied(local_commit)
        .unwrap_or(lease.applied_control_ts),
      None => lease.applied_control_ts,
    };
    applied < fence
  }

  /// Samples one storage clock timestamp without keeping a transaction open.
  async fn sample_convergence_clock(
    &self,
    deadline: Option<DeadlineMs>,
  ) -> Result<ConvergenceClock> {
    let probe = self.backend.begin(deadline).await?;
    let start = now_instant();
    let ts = match hlc_to_tso_u64(probe.start_ts()) {
      Ok(ts) => ts,
      Err(err) => {
        let _ = probe.rollback().await;
        return Err(err.into());
      }
    };
    let _ = probe.rollback().await;
    Ok(ConvergenceClock::new(ts, start))
  }

  /// Applies one committed control-plane change to the watched node leases.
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
    let applied = match self.node_watch_li.borrow().get(&node_id) {
      Some(watch) => watch.apply_lease(Some(*lease), version)?,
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
    let mut watch_li = self.node_watch_li.borrow_mut();
    let watch = watch_li
      .entry(lease.node_id.get())
      .or_insert_with(|| NodeLeaseWatch::new(lease.node_id.get()).0);
    watch.apply_lease(Some(*lease), Tso::new(ts))?;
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
  /// Each attempt receives a fresh transaction (`txn`) and its snapshot `start_ts`.
  pub(super) async fn retry_schema_cas<T, F, Fut>(
    &self,
    budget: TimeoutBudget,
    mut attempt: F,
  ) -> Result<T>
  where
    F: FnMut(B::Txn, u64) -> Fut,
    Fut: Future<Output = Result<T>>,
  {
    let mut retry = 0_u32;
    loop {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self.backend.begin(deadline).await?;
      let start_ts = match hlc_to_tso_u64(txn.start_ts()) {
        Ok(ts) => ts,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err.into());
        }
      };
      match attempt(txn, start_ts).await {
        Ok(value) => return Ok(value),
        Err(err) if is_retryable_write(&err) && retry < SCHEMA_CAS_RETRY_CNT => {
          retry = retry.saturating_add(1);
          maybe_yield().await;
        }
        Err(err) => return Err(err),
      }
    }
  }

  /// Pages through the latest committed node leases without opening a
  /// transaction.
  async fn node_lease_li_latest(&self, deadline: Option<DeadlineMs>) -> Result<Vec<NodeLease>> {
    let begin = node_lease_prefix();
    let end =
      prefix_end(&begin).ok_or_else(|| Error::Catalog(Box::new(CatalogError::CorruptKey)))?;
    let mut cursor = begin;
    let mut out = Vec::new();
    loop {
      let pair_li = self
        .backend
        .scan(
          &KeyRange::forward(cursor.clone(), end.clone(), NODE_LEASE_PAGE),
          None,
          deadline,
        )
        .await?;
      let Some(last) = pair_li.last().map(|pair| pair.key.clone()) else {
        break;
      };
      let full_page = pair_li.len() == NODE_LEASE_PAGE;
      for pair in pair_li {
        out.push(NodeLease::decode(&pair.val)?);
      }
      if !full_page {
        break;
      }
      cursor = next_key(&last);
      if cursor >= end {
        break;
      }
    }
    Ok(out)
  }

  /// Commits one schema-fenced batch inside `txn`.
  pub(super) async fn commit_schema_txn(
    &self,
    txn: B::Txn,
    mutation_li: Vec<CatalogMutation>,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    commit_ddl_txn_mutations(&self.backend, txn, mutation_li, budget).await
  }
}

/// Storage clock sampled once per convergence wait.
///
/// A single probe timestamp extrapolated with `Instant` avoids opening an
/// MVCC transaction on every fallback poll.
pub struct ConvergenceClock {
  start_ts: u64,
  start: Instant,
}

impl ConvergenceClock {
  /// Creates a clock anchored at `start` with the sampled storage timestamp `start_ts`.
  pub fn new(start_ts: u64, start: Instant) -> Self {
    Self { start_ts, start }
  }

  /// Returns the extrapolated `(ts, now_ms)` pair at the current instant.
  pub fn now(&self) -> (u64, u64) {
    let elapsed_ms = u64::try_from(
      now_instant()
        .saturating_duration_since(self.start)
        .as_millis(),
    )
    .unwrap_or(u64::MAX);
    let now_ms = tso_physical_ms(self.start_ts).saturating_add(elapsed_ms);
    let ts = self
      .start_ts
      .saturating_add(elapsed_ms.saturating_mul(TSO_MS_STEP));
    (ts, now_ms)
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
