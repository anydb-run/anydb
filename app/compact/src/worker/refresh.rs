//! Non-blocking background topology and configuration endpoint refresh loop.

use core::{
  cell::{Cell, RefCell},
  cmp::Reverse,
  str::from_utf8,
  time::Duration,
};
use std::{net::SocketAddr, rc::Rc};

use anydb_runtime_meta::DEFAULT_ENDPOINT_WEIGHT;
use anydb_spi_type::{
  MAX_NODE_ENDPOINTS, NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet,
  PlaneMask as SpiPlaneMask,
};
use hio_ctrl::ExpBackoff;
use hio_exec::{Either, JoinHandle, select, sleep, spawn_local};
use hio_fs::{self as fs, FileReloader, ReloadOutcome};
use hio_sync::Notify;
use log::{info, warn};

use super::{
  FailoverObjClient, ObjClientHandle, RunExit, SharedObj, WorkerErr, mtls::resolve_peer_net_class,
  run_service_loop,
};
use crate::{
  config::{CompactCfg, parse_conf_pair},
  rt::try_current_driver,
};

const REFRESH_MIN_POLL_MS: u64 = 100;
const REFRESH_MAX_POLL_MS: u64 = 1_000;
const REFRESH_BACKOFF_BASE_US: u64 = 50_000;
const REFRESH_BACKOFF_CAP_US: u64 = 2_000_000;
const REFRESH_BACKOFF_MAX_SHIFT: u32 = 6;
const MAX_CONF_FILE_BYTES: usize = 4 * 1024 * 1024;

/// Cadence and retry backoff settings for [`spawn_topo_refresh_task`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TopoRefreshCfg {
  /// Periodic check interval for `conf_dir` reload and quiescent endpoint reconciliation.
  pub poll_interval: Duration,
  /// Initial retry delay in microseconds after a failed endpoint update.
  pub backoff_base_us: u64,
  /// Maximum retry delay in microseconds after repeated endpoint update failures.
  pub backoff_cap_us: u64,
}

impl TopoRefreshCfg {
  /// Derives bounded refresh settings from `cfg`.
  #[must_use]
  pub fn from_cfg(cfg: &CompactCfg) -> Self {
    let poll_ms = cfg.poll_ms.clamp(REFRESH_MIN_POLL_MS, REFRESH_MAX_POLL_MS);
    Self {
      poll_interval: Duration::from_millis(poll_ms),
      backoff_base_us: REFRESH_BACKOFF_BASE_US,
      backoff_cap_us: REFRESH_BACKOFF_CAP_US,
    }
  }
}

impl Default for TopoRefreshCfg {
  fn default() -> Self {
    Self {
      poll_interval: Duration::from_millis(REFRESH_MAX_POLL_MS),
      backoff_base_us: REFRESH_BACKOFF_BASE_US,
      backoff_cap_us: REFRESH_BACKOFF_CAP_US,
    }
  }
}

struct EndpointFeedInner {
  latest: RefCell<Option<NodeEndpointSet>>,
  version: Cell<u64>,
  notify: Notify,
}

/// Single-core event feed delivering dynamic `UpdateEndpoints` payloads to the refresh task.
#[derive(Clone)]
pub struct EndpointFeed {
  inner: Rc<EndpointFeedInner>,
}

impl EndpointFeed {
  /// Creates an empty endpoint feed with no pending dynamic update.
  #[must_use]
  pub fn new() -> Self {
    Self {
      inner: Rc::new(EndpointFeedInner {
        latest: RefCell::new(None),
        version: Cell::new(0),
        notify: Notify::new(),
      }),
    }
  }

  /// Publishes `endpoints` and immediately wakes the background refresh task.
  pub fn push_endpoints(&self, endpoints: NodeEndpointSet) {
    *self.inner.latest.borrow_mut() = Some(endpoints);
    self
      .inner
      .version
      .set(self.inner.version.get().wrapping_add(1).max(1));
    self.inner.notify.notify_one();
  }

  fn snapshot(&self) -> (u64, Option<NodeEndpointSet>) {
    let ver = self.inner.version.get();
    let set = self.inner.latest.borrow().clone();
    (ver, set)
  }
}

impl Default for EndpointFeed {
  fn default() -> Self {
    Self::new()
  }
}

/// Lifecycle and observability handle for the background topology refresh task.
pub struct TopoRefreshHandle {
  stop: Rc<Notify>,
  stopped: Rc<Cell<bool>>,
  applied_cnt: Rc<Cell<u64>>,
  rejected_cnt: Rc<Cell<u64>>,
  error_cnt: Rc<Cell<u64>>,
  task: Option<JoinHandle<()>>,
}

impl TopoRefreshHandle {
  /// Number of `ObjClientHandle::update_endpoints` calls applied successfully.
  #[must_use]
  pub fn applied_count(&self) -> u64 {
    self.applied_cnt.get()
  }

  /// Number of invalid or non-`BULK` endpoint payloads ignored safely.
  #[must_use]
  pub fn rejected_count(&self) -> u64 {
    self.rejected_cnt.get()
  }

  /// Number of transient refresh or update failures that triggered backoff.
  #[must_use]
  pub fn error_count(&self) -> u64 {
    self.error_cnt.get()
  }

  /// Signals the background task to stop and awaits its clean termination.
  pub async fn stop(mut self) {
    self.stopped.set(true);
    self.stop.notify_one();
    if let Some(task) = self.task.take() {
      let _ = task.await;
    }
  }
}

impl Drop for TopoRefreshHandle {
  fn drop(&mut self) {
    self.stopped.set(true);
    self.stop.notify_one();
  }
}

fn finish_endpoint_set(ep_li: Vec<NodeEndpoint>, context: &str) -> Option<NodeEndpointSet> {
  match NodeEndpointSet::new(ep_li) {
    Ok(set) => Some(set),
    Err(err) => {
      warn!("{context}: {err}");
      None
    }
  }
}

/// Builds a `BULK`-only endpoint set from static `SocketAddr` entries, preserving order.
pub(super) fn bulk_set_from_addrs(
  addrs: &[SocketAddr],
  advertise_endpoints: Option<&NodeEndpointSet>,
) -> Option<NodeEndpointSet> {
  let mut ep_li: Vec<NodeEndpoint> = Vec::with_capacity(addrs.len().min(MAX_NODE_ENDPOINTS));
  for &addr in addrs {
    if ep_li.iter().any(|seen| seen.addr == addr) {
      continue;
    }
    let ep = match NodeEndpoint::new(
      addr,
      resolve_peer_net_class(addr, advertise_endpoints, 1),
      SpiPlaneMask::BULK,
      0,
      DEFAULT_ENDPOINT_WEIGHT,
    ) {
      Ok(ep) => ep,
      Err(err) => {
        warn!("ignoring invalid static BULK endpoint {addr}: {err}");
        continue;
      }
    };
    ep_li.push(ep);
    if ep_li.len() >= MAX_NODE_ENDPOINTS {
      break;
    }
  }
  if ep_li.is_empty() {
    None
  } else {
    finish_endpoint_set(ep_li, "failed to construct static BULK NodeEndpointSet")
  }
}

/// Filters `dynamic` to `PlaneMask::BULK` endpoints and overlays static `obj_peer_li` priority.
///
/// Returns `None` when a dynamic update exposes zero `BULK` endpoints or when no valid
/// endpoint exists, ensuring callers never clear active healthy connections.
#[must_use]
pub fn merge_bulk_endpoints(
  static_obj_peers: &[SocketAddr],
  dynamic: Option<&NodeEndpointSet>,
  fallback_seeds: &[SocketAddr],
) -> Option<NodeEndpointSet> {
  merge_bulk_endpoints_with(static_obj_peers, dynamic, fallback_seeds, None)
}

/// Filters `dynamic` to `PlaneMask::BULK` endpoints and overlays static `obj_peer_li` priority,
/// resolving static address classes against optional `advertise_endpoints` (`+1` Obj offset).
#[must_use]
pub(super) fn merge_bulk_endpoints_with(
  static_obj_peers: &[SocketAddr],
  dynamic: Option<&NodeEndpointSet>,
  fallback_seeds: &[SocketAddr],
  advertise_endpoints: Option<&NodeEndpointSet>,
) -> Option<NodeEndpointSet> {
  let Some(dyn_set) = dynamic else {
    let source = if static_obj_peers.is_empty() {
      fallback_seeds
    } else {
      static_obj_peers
    };
    return bulk_set_from_addrs(source, advertise_endpoints);
  };

  let mut dyn_bulk: Vec<NodeEndpoint> = Vec::new();
  for ep in dyn_set.for_plane(SpiPlaneMask::BULK) {
    match NodeEndpoint::new(
      ep.addr,
      ep.net_class,
      SpiPlaneMask::BULK,
      ep.nic_group,
      ep.weight,
    ) {
      Ok(normalized) => dyn_bulk.push(normalized),
      Err(err) => warn!("ignoring invalid dynamic BULK endpoint {}: {err}", ep.addr),
    }
  }
  if dyn_bulk.is_empty() {
    return None;
  }

  let mut merged: Vec<NodeEndpoint> = Vec::with_capacity(MAX_NODE_ENDPOINTS);
  for &addr in static_obj_peers {
    if merged.iter().any(|seen| seen.addr == addr) {
      continue;
    }
    let ep = if let Some(found) = dyn_bulk.iter().find(|ep| ep.addr == addr) {
      *found
    } else {
      match NodeEndpoint::new(
        addr,
        resolve_peer_net_class(addr, advertise_endpoints, 1),
        SpiPlaneMask::BULK,
        0,
        DEFAULT_ENDPOINT_WEIGHT,
      ) {
        Ok(synth) => synth,
        Err(err) => {
          warn!("ignoring invalid static BULK endpoint {addr}: {err}");
          continue;
        }
      }
    };
    merged.push(ep);
    if merged.len() >= MAX_NODE_ENDPOINTS {
      return finish_endpoint_set(merged, "failed to construct merged BULK NodeEndpointSet");
    }
  }

  dyn_bulk.sort_unstable_by_key(|ep| {
    (
      ep.net_class == SpiNetClass::Public,
      Reverse(ep.weight),
      ep.addr,
    )
  });
  for ep in dyn_bulk {
    if merged.iter().any(|seen| seen.addr == ep.addr) {
      continue;
    }
    merged.push(ep);
    if merged.len() >= MAX_NODE_ENDPOINTS {
      break;
    }
  }
  if merged.is_empty() {
    None
  } else {
    finish_endpoint_set(merged, "failed to construct merged BULK NodeEndpointSet")
  }
}

fn validate_conf_bytes(
  base_cfg: &CompactCfg,
  has_client_mtls: bool,
  node_bytes: &[u8],
  compact_bytes: &[u8],
) -> Result<(Vec<SocketAddr>, Vec<SocketAddr>), String> {
  let node_raw = from_utf8(node_bytes).map_err(|err| format!("decode node.nt utf8: {err}"))?;
  let compact_raw =
    from_utf8(compact_bytes).map_err(|err| format!("decode compact.nt utf8: {err}"))?;
  let next_cfg = parse_conf_pair(&base_cfg.conf_dir, node_raw, compact_raw)
    .map_err(|err| format!("ignoring invalid hot-reloaded config pair: {err}"))?;
  base_cfg
    .validate_reload(&next_cfg)
    .map_err(|err| format!("ignoring config reload violating immutable policy: {err}"))?;
  if !next_cfg.enabled {
    return Err(String::from(
      "ignoring live config reload disabling compact daemon without SIGHUP",
    ));
  }
  if next_cfg.peer_mtls != base_cfg.peer_mtls {
    return Err(String::from(
      "ignoring live config reload changing peer mTLS credentials; SIGHUP restart required",
    ));
  }
  if next_cfg.advertise_endpoint_li != base_cfg.advertise_endpoint_li {
    return Err(String::from(
      "ignoring live config reload changing advertise_endpoint_li; SIGHUP restart required",
    ));
  }
  if !has_client_mtls
    && next_cfg
      .obj_peer_li
      .iter()
      .chain(next_cfg.seed_li.iter())
      .any(|addr| {
        resolve_peer_net_class(*addr, next_cfg.advertise_endpoint_li.as_ref(), 1)
          == SpiNetClass::Public
      })
  {
    return Err(String::from(
      "ignoring live config reload adding NetClass::Public target without client mTLS; SIGHUP restart required",
    ));
  }
  Ok((next_cfg.obj_peer_li, next_cfg.seed_li))
}

struct RefreshLoopState {
  base_cfg: CompactCfg,
  has_client_mtls: bool,
  static_obj_peers: Vec<SocketAddr>,
  fallback_seeds: Vec<SocketAddr>,
  latest_dynamic: Option<NodeEndpointSet>,
  last_applied: Option<NodeEndpointSet>,
  last_feed_ver: u64,
  watch_conf_dir: bool,
  conf_reloader: FileReloader<(Vec<SocketAddr>, Vec<SocketAddr>), 2>,
  backoff: ExpBackoff,
  fail_streak: u32,
  applied_cnt: Rc<Cell<u64>>,
  rejected_cnt: Rc<Cell<u64>>,
  error_cnt: Rc<Cell<u64>>,
}

impl RefreshLoopState {
  fn poll_feed(&mut self, feed: &EndpointFeed) {
    let (ver, set_opt) = feed.snapshot();
    if ver == self.last_feed_ver {
      return;
    }
    self.last_feed_ver = ver;
    let Some(candidate) = set_opt else {
      return;
    };
    if merge_bulk_endpoints(&[], Some(&candidate), &[]).is_none() {
      self
        .rejected_cnt
        .set(self.rejected_cnt.get().saturating_add(1));
      warn!(
        "ignoring topology endpoint update without BULK plane paths; preserving existing connections"
      );
      return;
    }
    self.latest_dynamic = Some(candidate);
  }

  async fn poll_conf_dir(&mut self) -> bool {
    if !self.watch_conf_dir {
      return false;
    }
    let node_path = self.base_cfg.conf_dir.join("node.nt");
    let compact_path = self.base_cfg.conf_dir.join("compact.nt");
    let Some(driver) = try_current_driver() else {
      self.error_cnt.set(self.error_cnt.get().saturating_add(1));
      self.fail_streak = self.fail_streak.saturating_add(1);
      warn!("config refresh read error, active runtime driver unavailable");
      return true;
    };
    let base_cfg = &self.base_cfg;
    let has_client_mtls = self.has_client_mtls;
    let res = self
      .conf_reloader
      .reload_all(
        &driver,
        &[node_path, compact_path],
        |[node_raw, compact_raw]| {
          validate_conf_bytes(base_cfg, has_client_mtls, node_raw, compact_raw)
        },
      )
      .await;
    match res {
      Ok(ReloadOutcome::Unchanged) => false,
      Ok(ReloadOutcome::Reloaded((obj_peers, seeds))) => {
        self.static_obj_peers.clone_from(obj_peers);
        self.fallback_seeds.clone_from(seeds);
        false
      }
      Ok(ReloadOutcome::Rejected {
        err,
        first_for_digest,
      }) => {
        if first_for_digest {
          self
            .rejected_cnt
            .set(self.rejected_cnt.get().saturating_add(1));
          if let Some(msg) = err {
            warn!("{msg}");
          }
        }
        false
      }
      Err(err) => {
        self.error_cnt.set(self.error_cnt.get().saturating_add(1));
        self.fail_streak = self.fail_streak.saturating_add(1);
        warn!("config refresh read error, preserving active endpoints: {err}");
        true
      }
    }
  }

  async fn reconcile(&mut self, client: &SharedObj<FailoverObjClient>) {
    let Some(desired) = merge_bulk_endpoints_with(
      &self.static_obj_peers,
      self.latest_dynamic.as_ref(),
      &self.fallback_seeds,
      self.base_cfg.advertise_endpoint_li.as_ref(),
    ) else {
      return;
    };
    if self.last_applied.as_ref() == Some(&desired) {
      self.fail_streak = 0;
      return;
    }
    match client.0.update_endpoints(&desired).await {
      Ok(()) => {
        self
          .applied_cnt
          .set(self.applied_cnt.get().saturating_add(1));
        self.fail_streak = 0;
        self.last_applied = Some(desired);
        info!(
          "updated compact object BULK endpoints (total updates={})",
          self.applied_cnt.get()
        );
      }
      Err(err) => {
        self.error_cnt.set(self.error_cnt.get().saturating_add(1));
        self.fail_streak = self.fail_streak.saturating_add(1);
        warn!(
          "hot-update of compact BULK endpoints failed (attempt {}): {err}",
          self.fail_streak
        );
      }
    }
  }
}

async fn wait_refresh_cycle(
  stop: &Notify,
  stopped: &Cell<bool>,
  feed: Option<&EndpointFeed>,
  wait_dur: Duration,
) -> bool {
  if stopped.get() {
    return false;
  }
  match feed {
    Some(feed) => {
      match select(
        stop.notified(),
        select(feed.inner.notify.notified(), sleep(wait_dur)),
      )
      .await
      {
        Either::Left(()) => false,
        Either::Right(_) => !stopped.get(),
      }
    }
    None => match select(stop.notified(), sleep(wait_dur)).await {
      Either::Left(()) => false,
      Either::Right(()) => !stopped.get(),
    },
  }
}

/// Spawns an independent non-blocking `hio` background task refreshing `BULK` endpoints.
///
/// Watches both `cfg.conf_dir` (`node.nt` + `compact.nt`) hot changes and optional dynamic
/// [`EndpointFeed`] updates, applying [`ObjClientHandle::update_endpoints`] with ordered
/// exponential backoff while preserving static `obj_peer_li` priority and non-empty safety.
#[must_use]
pub fn spawn_topo_refresh_task(
  handle: &ObjClientHandle,
  cfg: &CompactCfg,
  feed: Option<EndpointFeed>,
  refresh_cfg: TopoRefreshCfg,
) -> TopoRefreshHandle {
  let stop = Rc::new(Notify::new());
  let stopped = Rc::new(Cell::new(false));
  let applied_cnt = Rc::new(Cell::new(0));
  let rejected_cnt = Rc::new(Cell::new(0));
  let error_cnt = Rc::new(Cell::new(0));

  let initial_applied = handle.current_endpoints().or_else(|| {
    merge_bulk_endpoints_with(
      &cfg.obj_peer_li,
      None,
      &cfg.seed_li,
      cfg.advertise_endpoint_li.as_ref(),
    )
  });
  let has_client_mtls = handle.has_client_mtls();

  let client = handle.store();
  let stop_c = Rc::clone(&stop);
  let stopped_c = Rc::clone(&stopped);
  let applied_c = Rc::clone(&applied_cnt);
  let rejected_c = Rc::clone(&rejected_cnt);
  let error_c = Rc::clone(&error_cnt);
  let base_cfg = cfg.clone();

  let task = spawn_local(async move {
    let node_path = base_cfg.conf_dir.join("node.nt");
    let compact_path = base_cfg.conf_dir.join("compact.nt");
    let watch_conf_dir = match try_current_driver() {
      Some(driver) => {
        let has_node = match fs::metadata(driver.as_ref(), &node_path).await {
          Ok(_) => true,
          Err(err) => {
            warn!(
              "compact config dir watch disabled ({}): {err}",
              node_path.display()
            );
            false
          }
        };
        let has_compact = if has_node {
          match fs::metadata(driver.as_ref(), &compact_path).await {
            Ok(_) => true,
            Err(err) => {
              warn!(
                "compact config dir watch disabled ({}): {err}",
                compact_path.display()
              );
              false
            }
          }
        } else {
          false
        };
        has_node && has_compact
      }
      None => {
        warn!("compact config dir watch disabled: active runtime driver unavailable");
        false
      }
    };
    let mut state = RefreshLoopState {
      static_obj_peers: base_cfg.obj_peer_li.clone(),
      fallback_seeds: base_cfg.seed_li.clone(),
      base_cfg,
      has_client_mtls,
      latest_dynamic: None,
      last_applied: initial_applied,
      last_feed_ver: 0,
      watch_conf_dir,
      conf_reloader: FileReloader::new(MAX_CONF_FILE_BYTES),
      backoff: ExpBackoff::new(
        refresh_cfg.backoff_base_us.max(1),
        refresh_cfg
          .backoff_cap_us
          .max(refresh_cfg.backoff_base_us.max(1)),
        REFRESH_BACKOFF_MAX_SHIFT,
      ),
      fail_streak: 0,
      applied_cnt: applied_c,
      rejected_cnt: rejected_c,
      error_cnt: error_c,
    };

    while !stopped_c.get() {
      if let Some(ref feed_ref) = feed {
        state.poll_feed(feed_ref);
      }
      let io_err = state.poll_conf_dir().await;
      if !io_err {
        state.reconcile(&client).await;
      }
      let wait_dur = if state.fail_streak > 0 {
        state.backoff.equal_jitter_delay(state.fail_streak)
      } else {
        refresh_cfg.poll_interval
      };
      if !wait_refresh_cycle(&stop_c, &stopped_c, feed.as_ref(), wait_dur).await {
        break;
      }
    }
  });

  TopoRefreshHandle {
    stop,
    stopped,
    applied_cnt,
    rejected_cnt,
    error_cnt,
    task: Some(task),
  }
}

/// Runs the compaction service loop alongside a non-blocking endpoint refresh coroutine.
///
/// Signals `on_ready` only after signal registration succeeds and stops the refresh task
/// cleanly before returning on shutdown or reload.
///
/// # Errors
///
/// Returns [`WorkerErr`] when signal setup or the compaction worker loop fails.
pub async fn run_service_loop_with_refresh<F>(
  handle: &ObjClientHandle,
  cfg: &CompactCfg,
  feed: Option<EndpointFeed>,
  on_ready: F,
) -> Result<RunExit, WorkerErr>
where
  F: FnOnce(),
{
  let refresh = spawn_topo_refresh_task(handle, cfg, feed, TopoRefreshCfg::from_cfg(cfg));
  let res = run_service_loop(handle.store(), cfg, on_ready).await;
  refresh.stop().await;
  res
}
