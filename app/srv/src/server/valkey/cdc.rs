//! Committed CDC consumption of one Valkey worker core.
//!
//! One consumer set observes the control-plane cancel/ACL prefixes and the
//! three precise data-plane registries, opens a metadata feed per database
//! that actually holds a blocked consumer, and taps the whole data keyspace
//! for outbound PSYNC streams. Every committed change is applied to every
//! listener handle of the core, so a plaintext and a TLS listener share one
//! state instead of pulling two full keyspace streams.
//!
//! Reconnects back off exponentially and reset on progress, so the backoff
//! sleeps here are error recovery only; a healthy feed parks inside its
//! `next` await and an idle cluster arms no timer at all.

use core::future::Future;
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb::{CdcFeedSpi, CoreClusterRuntime, RuntimeCdcFeed};
use anydb_base::{EngineKind, Error as AnydbBaseError, TenantId, Tso};
use anydb_kv::KvClient;
use anydb_net::Shutdown;
use anydb_tenant::parse_acl_doc_key;
use anydb_valkey_server::{
  CdcBatch, CdcDrainOutcome, CdcRow, CdcRowFeed, DATA_CDC_RANGE_LI, PhysScope, TiKvClient,
  ValkeyCdcHandle, consume_cdc_row_feed, meta_cdc_range,
  meta_codec::{db_map_cdc_range, decode_cancel_signal_tail},
};
use hio::{Either, select, spawn_local, time::sleep};

use crate::server::{hook::WakeTap, scope::ModuleScope};

/// Debounce before an unblocked metadata feed is closed.
const META_FEED_CLOSE_DEBOUNCE: Duration = Duration::from_millis(750);
/// First reconnect delay of one failed CDC feed.
pub(super) const CDC_BACKOFF_MIN_MS: u64 = 50;
/// Ceiling of the exponential reconnect delay.
const CDC_BACKOFF_MAX_MS: u64 = 5_000;

/// Precise key range one core consumes from the Valkey data keyspace.
#[derive(Debug, Clone, Copy)]
enum FeedScope {
  /// Control-plane metadata: cancel signals and runtime ACL documents.
  Sys,
  /// `SYS_VALKEY_PUBSUB` registry rows.
  Pubsub,
  /// `SYS_VALKEY_SCRIPT` cache rows.
  Script,
  /// `SYS_VALKEY_FUNC` registry rows.
  Func,
  /// `SYS_VALKEY_DB_MAP` rotation rows.
  DbMap,
  /// Whole data keyspace tap feeding outbound PSYNC streams.
  Repl,
  /// Metadata rows of one physical database that holds a blocked consumer.
  Meta {
    tenant_id: TenantId,
    scope: PhysScope,
  },
}

/// Tenant and physical scope of one metadata feed.
type MetaScope = (TenantId, PhysScope);

/// One open metadata feed and its idle debounce counter.
struct MetaFeedSlot {
  /// Child shutdown that stops only this feed.
  shutdown: Shutdown,
  /// Instant the scope lost its last blocked consumer, if it did.
  idle_since: Option<Instant>,
}

/// Control-plane rows the daemon consumes.
///
/// The keyspace-level CDC constructor only offers the whole sys-meta range, so
/// the projector narrows it to the two domains a Valkey core actually applies:
/// a cancel signal matched by the local node prefix, and a runtime ACL
/// document by its tenant key layout. Precise per-domain sys ranges are an
/// engine-side seam and would remove this predicate entirely.
fn is_control_change(node_id: u64, key: &[u8]) -> bool {
  decode_cancel_signal_tail(node_id, key).is_ok()
    || parse_acl_doc_key(key).is_some_and(|(_, engine, ..)| engine == EngineKind::Valkey)
}

/// Feed adapter that projects one ordered CDC batch onto Valkey-consumable rows.
struct ValkeyCdcFeed<S: CdcFeedSpi> {
  inner: RuntimeCdcFeed<S>,
  scope: FeedScope,
  node_id: u64,
}

impl<S: CdcFeedSpi> CdcRowFeed for ValkeyCdcFeed<S> {
  fn next_row_batch(&mut self) -> impl Future<Output = anydb_base::Result<Option<CdcBatch>>> {
    let scope = self.scope;
    let node_id = self.node_id;
    async move {
      let batch = self.inner.next().await.map_err(AnydbBaseError::from)?;
      Ok(batch.map(|batch| {
        let row_li = batch
          .change_li
          .into_iter()
          .filter(|change| match scope {
            FeedScope::Sys => is_control_change(node_id, &change.key),
            FeedScope::Pubsub
            | FeedScope::Script
            | FeedScope::Func
            | FeedScope::DbMap
            | FeedScope::Meta { .. } => true,
            FeedScope::Repl => false,
          })
          .map(|change| CdcRow {
            key: change.key,
            value: change.value,
            commit_ts: change.commit_ts,
          })
          .collect();
        CdcBatch {
          resolved_ts: batch.resolved_ts,
          row_li,
        }
      }))
    }
  }

  fn abort(&mut self) {
    self.inner.abort();
  }
}

/// Opens the whole-keyspace feed that feeds outbound PSYNC streams.
pub(super) fn open_repl_feed(
  cluster: &CoreClusterRuntime,
  start_ts: u64,
) -> anydb::Result<RuntimeCdcFeed<impl CdcFeedSpi>> {
  open_feed(cluster, FeedScope::Repl, start_ts)
}

/// Opens one precise feed at `start_ts`.
fn open_feed(
  cluster: &CoreClusterRuntime,
  scope: FeedScope,
  start_ts: u64,
) -> anydb::Result<RuntimeCdcFeed<impl CdcFeedSpi>> {
  match scope {
    FeedScope::Sys => cluster.open_sys_meta_cdc(Tso::new(start_ts)),
    FeedScope::Pubsub => cluster.open_key_range_cdc(
      EngineKind::Valkey,
      Tso::new(start_ts),
      DATA_CDC_RANGE_LI[0].0.to_vec(),
      DATA_CDC_RANGE_LI[0].1.to_vec(),
    ),
    FeedScope::Script => cluster.open_key_range_cdc(
      EngineKind::Valkey,
      Tso::new(start_ts),
      DATA_CDC_RANGE_LI[1].0.to_vec(),
      DATA_CDC_RANGE_LI[1].1.to_vec(),
    ),
    FeedScope::Func => cluster.open_key_range_cdc(
      EngineKind::Valkey,
      Tso::new(start_ts),
      DATA_CDC_RANGE_LI[2].0.to_vec(),
      DATA_CDC_RANGE_LI[2].1.to_vec(),
    ),
    FeedScope::DbMap => {
      let (begin, end) = db_map_cdc_range();
      cluster.open_key_range_cdc(EngineKind::Valkey, Tso::new(start_ts), begin, end)
    }
    // The outbound PSYNC tap watches every logical data row; the projector of
    // each exported scope drops the rows that belong to another tenant or
    // database.
    FeedScope::Repl => cluster.open_key_range_cdc(
      EngineKind::Valkey,
      Tso::new(start_ts),
      Vec::new(),
      vec![0xFF],
    ),
    FeedScope::Meta { tenant_id, scope } => {
      let (begin, end) = meta_cdc_range(tenant_id, scope);
      cluster.open_key_range_cdc(EngineKind::Valkey, Tso::new(start_ts), begin, end)
    }
  }
}

/// Resolves the current PD TSO, retrying until it succeeds or the worker stops.
///
/// A startup read that fails must not drop every CDC range, so the failure is
/// retried with exponential backoff and only a shutdown ends the attempt.
pub(super) async fn current_tso(cluster: &CoreClusterRuntime, stop: &Shutdown) -> Option<u64> {
  let mut backoff_ms = CDC_BACKOFF_MIN_MS;
  loop {
    let Some(client) = cluster.keyspace().engine(EngineKind::Valkey) else {
      log::warn!("valkey CDC consumer has no data keyspace");
      return None;
    };
    match client.tso().await {
      Ok(ts) => return Some(ts),
      Err(err) => log::warn!("valkey CDC consumer could not read its start timestamp: {err}"),
    }
    if let Either::Left(()) = select(stop.wait(), sleep(Duration::from_millis(backoff_ms))).await {
      return None;
    }
    backoff_ms = (backoff_ms.saturating_mul(2)).min(CDC_BACKOFF_MAX_MS);
  }
}

/// Spawns one feed task with exponential-backoff reconnection.
///
/// The resume cursor is local to this stream, so a reconnect of one range can
/// never move another range's cursor or skip its rows. The backoff resets as
/// soon as a connection delivers a batch, so a healthy stream never keeps a
/// lock-step five-second delay after one transient failure.
fn spawn_feed_task(
  cluster: Rc<CoreClusterRuntime>,
  scope: FeedScope,
  handle_li: Rc<Vec<ValkeyCdcHandle<TiKvClient>>>,
  node_id: u64,
  stop: &Shutdown,
  start_ts: u64,
) {
  let worker_stop = stop.clone();
  spawn_local(async move {
    let mut resume_ts = Tso::new(start_ts);
    let mut backoff_ms = CDC_BACKOFF_MIN_MS;
    loop {
      let Ok(feed) = open_feed(&cluster, scope, resume_ts.get()) else {
        log::warn!(
          "valkey CDC feed {scope:?} could not open at {}",
          resume_ts.get()
        );
        if let Either::Left(()) =
          select(worker_stop.wait(), sleep(Duration::from_millis(backoff_ms))).await
        {
          return;
        }
        backoff_ms = (backoff_ms.saturating_mul(2)).min(CDC_BACKOFF_MAX_MS);
        continue;
      };
      let mut feed = ValkeyCdcFeed {
        inner: feed,
        scope,
        node_id,
      };
      // A metadata feed opened after a waiter parked may start above the commit
      // that waiter missed, so one explicit wake makes every parked consumer
      // of the scope recheck before the feed starts delivering.
      if let FeedScope::Meta { tenant_id, scope } = scope {
        for handle in handle_li.iter() {
          handle.wake_scope(tenant_id, scope);
        }
      }
      let progressed = match consume_cdc_row_feed(
        &mut feed,
        handle_li.as_slice(),
        &worker_stop,
        &mut resume_ts,
      )
      .await
      {
        Ok(CdcDrainOutcome::Stop) => return,
        Ok(CdcDrainOutcome::Reconnect { progressed }) => progressed,
        Err(err) => {
          log::warn!("valkey CDC feed {scope:?} apply failed: {err}");
          false
        }
      };
      // A reconnect may have skipped rows, so every locally cached metadata
      // plane reloads from the control plane before it is trusted again.
      for handle in handle_li.iter() {
        handle.mark_resync();
      }
      if progressed {
        backoff_ms = CDC_BACKOFF_MIN_MS;
      }
      log::warn!(
        "valkey CDC feed {scope:?} reconnecting from {}",
        resume_ts.get()
      );
      if let Either::Left(()) =
        select(worker_stop.wait(), sleep(Duration::from_millis(backoff_ms))).await
      {
        return;
      }
      backoff_ms = (backoff_ms.saturating_mul(2)).min(CDC_BACKOFF_MAX_MS);
    }
  });
}

/// Collects the physical scopes that currently hold at least one blocked consumer.
fn blocked_scopes(handle_li: &[ValkeyCdcHandle<TiKvClient>]) -> Vec<MetaScope> {
  let mut seen_li = Vec::new();
  for handle in handle_li {
    for key in handle.blocked_scope_li() {
      if !seen_li.contains(&key) {
        seen_li.push(key);
      }
    }
  }
  seen_li
}

/// Coordinates the metadata feeds of the databases that currently block.
///
/// A new scope opens at a fresh TSO, so it can never start behind PD's GC
/// safepoint. A scope that stays unblocked beyond the debounce window is
/// closed through its own child shutdown and released from the list, so a
/// burst of short-lived blockers cannot leak one feed per historical scope.
fn spawn_meta_coordinator(
  cluster: Rc<CoreClusterRuntime>,
  handle_li: Rc<Vec<ValkeyCdcHandle<TiKvClient>>>,
  node_id: u64,
  stop: Shutdown,
) {
  spawn_local(async move {
    let tap = WakeTap::register();
    // The blocked-scope set of one core is tiny, so a flat list keeps the
    // bookkeeping trivial and needs no hash dependency in this crate.
    let mut opened_li: Vec<(MetaScope, MetaFeedSlot)> = Vec::new();
    loop {
      let seen_li = blocked_scopes(handle_li.as_slice());
      let now = Instant::now();
      let mut closing_li = Vec::new();
      for (key, slot) in &mut opened_li {
        if seen_li.contains(key) {
          slot.idle_since = None;
        } else if slot.idle_since.is_none() {
          slot.idle_since = Some(now);
        } else if slot
          .idle_since
          .is_some_and(|since| now.duration_since(since) >= META_FEED_CLOSE_DEBOUNCE)
        {
          closing_li.push(*key);
        }
      }
      for key in closing_li {
        if let Some(pos) = opened_li.iter().position(|(held, _)| *held == key) {
          let (_, slot) = opened_li.swap_remove(pos);
          slot.shutdown.trigger();
        }
      }
      for key in &seen_li {
        if opened_li.iter().any(|(held, _)| held == key) {
          continue;
        }
        let (tenant_id, scope) = *key;
        let Some(start_ts) = current_tso(&cluster, &stop).await else {
          return;
        };
        let child = stop.child();
        opened_li.push((
          *key,
          MetaFeedSlot {
            shutdown: child.clone(),
            idle_since: None,
          },
        ));
        spawn_feed_task(
          Rc::clone(&cluster),
          FeedScope::Meta { tenant_id, scope },
          Rc::clone(&handle_li),
          node_id,
          &child,
          start_ts,
        );
      }
      // The only timer this coordinator ever arms is the one-shot close
      // debounce of a feed that lost its last blocked consumer. With no open
      // feed it waits purely on the next core wake.
      let close_deadline = opened_li
        .iter()
        .filter_map(|(_, slot)| {
          slot
            .idle_since
            .map(|since| since + META_FEED_CLOSE_DEBOUNCE)
        })
        .min();
      let wait = async {
        match close_deadline {
          Some(deadline) => {
            let now = Instant::now();
            if deadline > now {
              let _ = select(tap.wait(), sleep(deadline - now)).await;
            }
          }
          None => tap.wait().await,
        }
      };
      if let Either::Left(()) = select(stop.wait(), wait).await {
        return;
      }
    }
  });
}

/// Spawns one CDC consumer set for every listener of this worker core.
pub(super) fn spawn_cdc_consumer(
  scope: &ModuleScope,
  handle_li: Vec<ValkeyCdcHandle<TiKvClient>>,
  node_id: u64,
  stop: &Shutdown,
) {
  let Some(cluster) = scope.valkey_plane.borrow().clone() else {
    log::warn!("valkey CDC consumer has no resolved cluster runtime");
    return;
  };
  let handle_li = Rc::new(handle_li);
  let worker_stop = stop.clone();
  spawn_local(async move {
    let Some(start_ts) = current_tso(&cluster, &worker_stop).await else {
      return;
    };
    for feed_scope in [
      FeedScope::Sys,
      FeedScope::Pubsub,
      FeedScope::Script,
      FeedScope::Func,
      FeedScope::DbMap,
    ] {
      spawn_feed_task(
        Rc::clone(&cluster),
        feed_scope,
        Rc::clone(&handle_li),
        node_id,
        &worker_stop,
        start_ts,
      );
    }
    spawn_meta_coordinator(
      Rc::clone(&cluster),
      Rc::clone(&handle_li),
      node_id,
      worker_stop.clone(),
    );
  });
}
