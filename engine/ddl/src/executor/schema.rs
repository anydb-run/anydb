//! Schema epoch fence, node lease observation and convergence waits.
//!
//! Every catalog mutation of the cluster is stamped with one cluster-global
//! monotonic schema epoch published through [`anydb_catalog::schema_publish_li`].
//! The epoch row carries no tenant or database dimension, so one sequence
//! orders every descriptor change of the cluster and two writers can never
//! publish the same number. A convergence wait compares the epoch of the change
//! it published with the scalar a node reports, which makes the comparison
//! exact: a high-version tenant can no longer mask a lagging one.

use core::{
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll},
};
use std::time::{Duration, Instant};

use anydb_base::{TimeoutBudget, TimeoutKind, Tso, strinc, tso_physical_ms};
use anydb_catalog::{
  NodeLease, NodeLeaseState, NodeLeaseWatch, SchemaDiffKind, SchemaPublishReq, SchemaVerState,
  TableMeta, node_lease_key, node_lease_prefix, schema_epoch_floor, schema_epoch_key,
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
/// Cache key of the single global epoch-floor entry.
///
/// The epoch is a cluster-global sequence, so the seed cache holds exactly one
/// floor while the epoch row is still missing; the reserved zero key keeps the
/// migrated cache without a tenant dimension.
const GLOBAL_EPOCH_SEED: u64 = 0;

impl<B: KvClient> DdlExecutor<B> {
  /// Publishes a schema epoch bump and its incremental diff atomically.
  ///
  /// The per-database version, the cluster epoch and the diff advance in the
  /// same transaction through the catalog's single publish entry, and the
  /// epoch row is the CAS arbitration point: two schema mutations of different
  /// databases or tenants conflict there and retry instead of publishing
  /// overlapping epochs.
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
        key_li: vec![
          schema_ver_key(meta.tenant_id.get(), meta.db_id.get()),
          schema_epoch_key(),
        ],
        ts: start_ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(crate::INTERNAL_DDL_SOURCE),
      })
      .await?;
    let mut raw_iter = raw_li.into_iter();
    let db_raw = raw_iter.next().flatten();
    let epoch_raw = raw_iter.next().flatten();
    let state = SchemaVerState::decode(db_raw.as_deref(), epoch_raw.as_deref())?;
    // A cluster upgraded from a build without the epoch row has no seeded
    // sequence yet. Derive it once from a bounded max scan and cache the floor
    // until the epoch row is persisted: a CAS retry must never rescan the
    // cluster. While the row is absent no new descriptor commit can advance a
    // per-database version, because every one of them also writes this row.
    let floor = if state.epoch.is_some() {
      self.epoch_seed_li.remove(&GLOBAL_EPOCH_SEED);
      0
    } else {
      self.schema_epoch_floor_cached(start_ts, budget).await?
    };
    let publish = schema_publish_li(SchemaPublishReq {
      tenant_id: meta.tenant_id,
      db_id: meta.db_id,
      schema_id: meta.schema_id,
      table_id: meta.table_id,
      kind,
      start_ts,
      floor,
      state,
    })?;
    let fence = SchemaEpoch {
      tenant_id: meta.tenant_id,
      db_id: meta.db_id,
      epoch: publish.version,
    };
    Ok((fence, publish.mutation_li))
  }

  /// Cached floor of a cluster whose global epoch row is still missing.
  ///
  /// The scan runs once per process and its result is reused until the epoch
  /// row is observed, so CAS retries and repeated DDL calls never walk every
  /// database of every tenant again.
  async fn schema_epoch_floor_cached(&self, ts: u64, budget: TimeoutBudget) -> Result<u64> {
    if let Some(floor) = self.epoch_seed_li.get(&GLOBAL_EPOCH_SEED) {
      return Ok(floor);
    }
    let floor =
      schema_epoch_floor(&self.backend, ts, budget, crate::INTERNAL_SCHEMA_SOURCE).await?;
    self.epoch_seed_li.insert(GLOBAL_EPOCH_SEED, floor);
    Ok(floor)
  }

  /// Waits until every live node applied `fence.epoch`, or its lease expired.
  pub async fn schema_barrier(
    &self,
    fence: SchemaEpoch,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    self.wait_schema_convergence(fence, budget, abort).await
  }

  /// Waits until every live node applied the epoch of one published change.
  ///
  /// One lease scan seeds a [`NodeLeaseWatch`] per live node. The barrier then
  /// blocks on one aggregate wake channel instead of selecting a single node's
  /// receiver: any lease commit, whether reported by CDC or by the periodic
  /// scan, wakes every waiter. A reusable [`TimerSlot`] fires only for the
  /// earliest lagging lease expiry (or the statement deadline), so a lagging
  /// node is waited on for its whole lease TTL and a converged cluster arms no
  /// timer at all.
  pub(super) async fn wait_schema_convergence(
    &self,
    fence: SchemaEpoch,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    let mut timer = pin!(TimerSlot::new());
    let mut wake = self.node_wake.subscribe();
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
        let state = self.observe_node_lease(&lease, ts)?;
        let applied = state
          .lease
          .map_or(lease.applied_schema_ver, |seen| seen.applied_schema_ver);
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
        // A lease broadcast or its expiry both re-scan the live set.
        Either::Right(_) => {}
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
  fn wake_node_barrier(&self) {
    let _ = self
      .node_wake
      .send_modify(|version| *version = version.wrapping_add(1));
  }

  /// Retries one transaction whose snapshot read included `SYS_SCHEMA_VER`.
  ///
  /// The schema-version row is keyspace-global, so every concurrent catalog
  /// mutation contends on the same key. A CAS loss is transient: the caller
  /// re-reads the current descriptor at a fresh `start_ts` and rebuilds the
  /// whole mutation batch instead of surfacing a serialization failure.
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
    let end = strinc(&begin).unwrap_or_else(|| vec![b'u']);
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
