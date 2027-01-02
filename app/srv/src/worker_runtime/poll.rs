//! Retry deadlines and optional wake sources for the worker loop.

use core::{
  fmt::Display,
  future::{Future, pending},
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_base::now_ms as wall_ms;
use anydb_net::Shutdown;
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::Epoch;
use anydb_spi_worker::{WorkerReq, WorkerRes, WorkerResult};
use hio_chan::{MAsyncRx, MAsyncTx, mpmc, oneshot::OneshotTx};
use hio_ctrl::ExpBackoff;
use hio_exec::{ColdStack, Either, cold_pin, cold_stack, select, sleep};

use super::{WorkerCoreFactory, WorkerdRuntime};
use crate::admin::http::{DeployReply, DeployReq, DeployRx};

/// Reply returned for one cross-task HTTP worker `fetch` invocation.
pub type FetchReply = Result<WorkerRes, String>;

/// Cross-task HTTP `fetch` request handed to one per-core [`WorkerdRuntime`].
pub struct FetchReq {
  /// Target tenant identifier.
  pub tenant_id: u64,
  /// Target worker module name.
  pub module: String,
  /// Inbound HTTP request projected for the worker runtime.
  pub req: WorkerReq,
  /// Oneshot reply channel answered after `call_fetch` settles.
  pub reply: OneshotTx<FetchReply>,
}

/// Sender half of the per-core HTTP worker `fetch` request channel.
pub type FetchTx = MAsyncTx<mpmc::Ring<FetchReq>>;
/// Receiver half of the per-core HTTP worker `fetch` request channel.
pub type FetchRx = MAsyncRx<mpmc::Ring<FetchReq>>;

/// Builds the bounded per-core HTTP worker `fetch` request channel.
#[must_use]
pub fn fetch_channel() -> (FetchTx, FetchRx) {
  mpmc::bounded_async(64)
}

/// Computes the next poll wait duration from trigger, cron, and remote-scan deadlines.
#[must_use]
pub fn next_wait(
  next_trig: Option<u64>,
  next_cron: Option<u64>,
  now_ms: u64,
  remote_wait: Option<Duration>,
) -> Option<Duration> {
  [next_trig, next_cron]
    .into_iter()
    .flatten()
    .map(|due| Duration::from_millis(due.saturating_sub(now_ms)))
    .chain(remote_wait)
    .min()
}

// Box fast-path fetch futures only in debug builds to avoid heap allocation in perf profile.
#[cfg_attr(debug_assertions, inline(never))]
#[cfg_attr(not(debug_assertions), inline)]
fn cold_fut<F, Fut>(make: F) -> ColdStack<Fut>
where
  F: FnOnce() -> Fut,
  Fut: Future,
{
  cold_stack(make())
}

fn retry_due(err: impl Display, now_ms: u64, delay_ms: u64) -> (bool, Option<u64>) {
  log::debug!("anydbd: worker runtime poll failed: {err}");
  (false, Some(now_ms.saturating_add(delay_ms)))
}

async fn wait_wake(wake: Option<&hio_sync::Notify>) {
  match wake {
    Some(n) => n.notified().await,
    None => pending().await,
  }
}

async fn wait_timer(dur: Option<Duration>) {
  match dur {
    Some(d) => sleep(d).await,
    None => pending().await,
  }
}

/// Cooldown applied after an idle `commit_wake` refresh finds no worker work.
const COMMIT_WAKE_COALESCE: Duration = Duration::from_millis(250);
/// Initial cooldown before consecutive idle `commit_wake`s trigger full tenant discovery.
const WAKE_DISCOVERY_MIN: Duration = Duration::from_secs(1);
/// Maximum cooldown between consecutive idle `commit_wake` full tenant discoveries.
const WAKE_DISCOVERY_MAX: Duration = Duration::from_secs(60);
/// Minimum retry delay after a transient `worker_secret` sync/CDC failure.
const SECRET_RETRY_MIN: Duration = Duration::from_millis(200);
/// Maximum retry delay after repeated `worker_secret` sync/CDC failures.
const SECRET_RETRY_MAX: Duration = Duration::from_secs(30);

trait SecretSync<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory>
{
  fn sync<'a>(
    rt: &'a WorkerdRuntime<B, O, F>,
    cur_epoch: Epoch,
  ) -> impl Future<Output = WorkerResult<usize>> + 'a;
}

struct EpochSecretSync;

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory>
  SecretSync<B, O, F> for EpochSecretSync
{
  async fn sync(rt: &WorkerdRuntime<B, O, F>, cur_epoch: Epoch) -> WorkerResult<usize> {
    let Some(inv) = &rt.invoker else {
      return Ok(0);
    };
    inv.sync_secrets_on_epoch(cur_epoch).await
  }
}

struct CdcSecretSync;

impl<B: KvStore + CdcSource + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory>
  SecretSync<B, O, F> for CdcSecretSync
{
  async fn sync(rt: &WorkerdRuntime<B, O, F>, _cur_epoch: Epoch) -> WorkerResult<usize> {
    let Some(inv) = &rt.invoker else {
      return Ok(0);
    };
    inv.poll_secret_cdc().await
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory>
  WorkerdRuntime<B, O, F>
{
  async fn handle_deploy(&self, req: DeployReq) -> bool {
    let res = self.deploy_json(&req.body, req.now_sec).await;
    let ok = res.is_ok();
    let reply = match res {
      Ok(etag) => DeployReply::Ok(etag),
      Err(msg) => DeployReply::Err(msg),
    };
    let _ = req.reply.try_send(reply);
    ok
  }

  async fn handle_fetch(&self, req: FetchReq) {
    let res = self.call_fetch(req.tenant_id, &req.module, req.req).await;
    let _ = req.reply.send(res);
  }

  /// Runs the per-core worker loop until `stop` latches.
  pub async fn run(&self, stop: Shutdown, deploy_rx: Option<DeployRx>) {
    self.run_with_wake(stop, deploy_rx, None).await;
  }

  /// Runs the per-core worker loop, waking promptly on `commit_wake`, due timers, deploy requests, or `stop` (`IF15` + `IF175`).
  pub async fn run_with_wake(
    &self,
    stop: Shutdown,
    deploy_rx: Option<DeployRx>,
    commit_wake: Option<Rc<hio_sync::Notify>>,
  ) {
    self
      .run_loop::<EpochSecretSync>(stop, deploy_rx, None, commit_wake)
      .await;
  }

  /// Runs the per-core worker loop with HTTP `fetch` channel dispatch and epoch secret sync.
  pub async fn run_with_wake_and_fetch(
    &self,
    stop: Shutdown,
    deploy_rx: Option<DeployRx>,
    fetch_rx: Option<FetchRx>,
    commit_wake: Option<Rc<hio_sync::Notify>>,
  ) {
    self
      .run_loop::<EpochSecretSync>(stop, deploy_rx, fetch_rx, commit_wake)
      .await;
  }

  /// Runs the per-core worker loop with active `worker_secret` CDC hot-refresh (`SO1_05`).
  pub async fn run_with_secret_cdc(
    &self,
    stop: Shutdown,
    deploy_rx: Option<DeployRx>,
    commit_wake: Option<Rc<hio_sync::Notify>>,
  ) where
    B: CdcSource,
  {
    self
      .run_loop::<CdcSecretSync>(stop, deploy_rx, None, commit_wake)
      .await;
  }

  /// Runs the per-core worker loop with active `worker_secret` CDC hot-refresh and HTTP `fetch` channel dispatch.
  pub async fn run_with_secret_cdc_and_fetch(
    &self,
    stop: Shutdown,
    deploy_rx: Option<DeployRx>,
    fetch_rx: Option<FetchRx>,
    commit_wake: Option<Rc<hio_sync::Notify>>,
  ) where
    B: CdcSource,
  {
    self
      .run_loop::<CdcSecretSync>(stop, deploy_rx, fetch_rx, commit_wake)
      .await;
  }

  async fn run_loop<M: SecretSync<B, O, F>>(
    &self,
    stop: Shutdown,
    mut deploy_rx: Option<DeployRx>,
    mut fetch_rx: Option<FetchRx>,
    commit_wake: Option<Rc<hio_sync::Notify>>,
  ) {
    let has_cron = self.cron.is_some();
    let has_trig = self.dispatcher.is_some();
    let (mut cron_dirty, mut trig_dirty) = (has_cron, has_trig);
    let (mut next_cron, mut next_trig) = (None::<u64>, None::<u64>);
    let mut last_epoch = self.backend.epoch();
    let mut scan_at = self
      .remote_probe
      .then(|| Instant::now() + self.remote_refresh);
    let mut refresh = false;
    let mut wake_refresh = false;
    let mut pending_wake_refresh = false;
    let mut last_idle_wake_at: Option<Instant> = None;
    let mut wake_discovery_backoff =
      ExpBackoff::from_duration(WAKE_DISCOVERY_MIN, WAKE_DISCOVERY_MAX).state();
    let mut last_wake_discovery_at: Option<Instant> = None;
    let mut wake_discovery_delay = Duration::ZERO;
    let mut pending_wake_discovery = false;
    let mut initial_secret_sync = true;
    let mut secret_retry_backoff =
      ExpBackoff::from_duration(SECRET_RETRY_MIN, SECRET_RETRY_MAX).state();
    let mut secret_retry_at: Option<Instant> = None;

    loop {
      if stop.hit() {
        break;
      }
      if initial_secret_sync {
        initial_secret_sync = false;
        match cold_pin(|| M::sync(self, self.backend.epoch())).await {
          Ok(_) => {
            secret_retry_at = None;
            secret_retry_backoff.reset();
          }
          Err(err) => {
            log::warn!("anydbd: initial worker secret sync failed: {err}");
            secret_retry_at = Some(Instant::now() + secret_retry_backoff.next_equal_jitter());
          }
        }
      }
      while let Some(rx) = deploy_rx.as_mut() {
        let Ok(req) = rx.try_recv() else { break };
        refresh |= cold_pin(|| self.handle_deploy(req)).await;
        if stop.hit() {
          return;
        }
      }
      while let Some(rx) = fetch_rx.as_mut() {
        let Ok(req) = rx.try_recv() else { break };
        cold_fut(|| self.handle_fetch(req)).await;
        if stop.hit() {
          return;
        }
      }
      let now_ms = wall_ms();
      let now = Instant::now();
      let cur_epoch = self.backend.epoch();
      let periodic = scan_at.is_some_and(|at| now >= at);
      let epoch_changed = cur_epoch != last_epoch;
      let full_refresh = periodic || refresh || epoch_changed;
      let wake_due = pending_wake_refresh
        && last_idle_wake_at
          .is_some_and(|at| now.saturating_duration_since(at) >= COMMIT_WAKE_COALESCE);
      let did_wake_refresh = wake_refresh || wake_due;
      let wake_discovery_due = pending_wake_discovery
        && last_wake_discovery_at
          .is_some_and(|at| now.saturating_duration_since(at) >= wake_discovery_delay);
      let did_wake_discovery = !full_refresh
        && ((did_wake_refresh
          && last_wake_discovery_at
            .is_none_or(|at| now.saturating_duration_since(at) >= wake_discovery_delay))
          || wake_discovery_due);
      let mut refresh_work = false;
      let mut secret_sync_failed = false;
      let secret_retry_due = secret_retry_at.is_some_and(|at| now >= at);
      if full_refresh {
        last_epoch = cur_epoch;
        if refresh || epoch_changed {
          wake_discovery_backoff.reset();
          last_wake_discovery_at = None;
          wake_discovery_delay = Duration::ZERO;
        }
        refresh = false;
        wake_refresh = false;
        pending_wake_refresh = false;
        pending_wake_discovery = false;
        match cold_pin(|| M::sync(self, cur_epoch)).await {
          Ok(changed) => {
            refresh_work |= changed > 0;
            secret_retry_at = None;
            secret_retry_backoff.reset();
          }
          Err(err) => {
            secret_sync_failed = true;
            log::warn!("anydbd: worker secret refresh failed: {err}");
            secret_retry_at = Some(Instant::now() + secret_retry_backoff.next_equal_jitter());
          }
        }
        if let Some(cron) = &self.cron {
          cron.refresh_tenants();
          cron_dirty = true;
        }
        if let Some(probe) = &self.outbox_probe {
          probe.refresh_tenants();
          trig_dirty = true;
        }
      } else if did_wake_refresh || did_wake_discovery {
        wake_refresh = false;
        pending_wake_refresh = false;
        if did_wake_refresh || secret_retry_due {
          match cold_pin(|| M::sync(self, cur_epoch)).await {
            Ok(changed) => {
              refresh_work |= changed > 0;
              secret_retry_at = None;
              secret_retry_backoff.reset();
            }
            Err(err) => {
              secret_sync_failed = true;
              log::warn!("anydbd: worker secret wake sync failed: {err}");
              secret_retry_at = Some(Instant::now() + secret_retry_backoff.next_equal_jitter());
            }
          }
        }
        if did_wake_discovery {
          pending_wake_discovery = false;
          if let Some(cron) = &self.cron {
            cron.refresh_tenants();
            cron_dirty = true;
          }
          if let Some(probe) = &self.outbox_probe {
            probe.refresh_tenants();
            trig_dirty = true;
          }
        } else {
          // Defer 64-shard colocated tenant discovery under cooldown, while
          // invalidating due hints so cached active tenants dispatch promptly.
          if let Some(probe) = &self.outbox_probe {
            probe.hub().due_hints().clear();
            trig_dirty = has_trig;
          }
          pending_wake_discovery = has_cron || has_trig;
        }
      } else if secret_retry_due {
        match cold_pin(|| M::sync(self, cur_epoch)).await {
          Ok(changed) => {
            refresh_work |= changed > 0;
            secret_retry_at = None;
            secret_retry_backoff.reset();
          }
          Err(err) => {
            secret_sync_failed = true;
            log::warn!("anydbd: worker secret retry failed: {err}");
            secret_retry_at = Some(Instant::now() + secret_retry_backoff.next_equal_jitter());
          }
        }
      }
      if let Some(cron) = &self.cron
        && (cron_dirty || next_cron.is_some_and(|d| now_ms >= d))
      {
        (cron_dirty, next_cron) = match cold_pin(|| cron.tick_at(now_ms, 16)).await {
          Ok(tk) => {
            refresh_work |= tk.polled > 0 || tk.succeeded > 0;
            trig_dirty |= tk.succeeded > 0 && has_trig;
            cold_pin(|| cron.next_wake_ms()).await.map_or_else(
              |e| retry_due(e, now_ms, 1000),
              |d| (tk.polled >= 16 && d.is_some_and(|t| t <= now_ms), d),
            )
          }
          Err(e) => retry_due(e, now_ms, 1000),
        };
      }
      if stop.hit() {
        break;
      }
      // The cron tick can await remote work. Start trigger leases at dispatch time.
      let now_ms = wall_ms();
      if let Some(d) = &self.dispatcher
        && (trig_dirty || next_trig.is_some_and(|t| now_ms >= t))
      {
        (trig_dirty, next_trig) = match cold_pin(|| d.dispatch_once(now_ms, 16)).await {
          Ok(ds) => {
            refresh_work |= ds.polled > 0;
            cold_pin(|| d.next_due_ms()).await.map_or_else(
              |e| retry_due(e, now_ms, 200),
              |due| (ds.polled > 0 && due.is_some_and(|t| t <= now_ms), due),
            )
          }
          Err(e) => retry_due(e, now_ms, 200),
        };
      }
      if refresh_work {
        last_idle_wake_at = None;
        wake_discovery_backoff.reset();
        last_wake_discovery_at = None;
        wake_discovery_delay = Duration::ZERO;
        pending_wake_discovery = false;
      } else if !secret_sync_failed {
        if did_wake_refresh {
          last_idle_wake_at = Some(Instant::now());
        }
        if did_wake_discovery || periodic {
          last_wake_discovery_at = Some(Instant::now());
          wake_discovery_delay = wake_discovery_backoff.next_equal_jitter();
        }
      }
      if periodic {
        // Schedule after completion so a slow scan cannot create a busy loop.
        scan_at = Some(Instant::now() + self.remote_refresh);
      }
      if cron_dirty || trig_dirty {
        continue;
      }
      let now = Instant::now();
      let scan_wait = scan_at.map(|at| at.saturating_duration_since(now));
      let wake_wait = pending_wake_refresh
        .then(|| {
          last_idle_wake_at.map(|at| (at + COMMIT_WAKE_COALESCE).saturating_duration_since(now))
        })
        .flatten();
      let discovery_wait = pending_wake_discovery
        .then(|| {
          last_wake_discovery_at
            .map(|at| (at + wake_discovery_delay).saturating_duration_since(now))
        })
        .flatten();
      let secret_wait = secret_retry_at.map(|at| at.saturating_duration_since(now));
      let extra_wait = [scan_wait, wake_wait, discovery_wait, secret_wait]
        .into_iter()
        .flatten()
        .min();
      let wait_dur = next_wait(next_trig, next_cron, wall_ms(), extra_wait);
      let deploy_fut = async {
        match deploy_rx.as_mut() {
          Some(rx) => rx.recv().await,
          None => pending().await,
        }
      };
      let fetch_fut = async {
        match fetch_rx.as_mut() {
          Some(rx) => rx.recv().await,
          None => pending().await,
        }
      };
      match select(
        stop.wait(),
        select(
          select(deploy_fut, fetch_fut),
          select(wait_wake(commit_wake.as_deref()), wait_timer(wait_dur)),
        ),
      )
      .await
      {
        Either::Left(()) => break,
        Either::Right(Either::Left(Either::Left(Ok(req)))) => {
          refresh = cold_pin(|| self.handle_deploy(req)).await;
        }
        Either::Right(Either::Left(Either::Left(Err(_)))) => deploy_rx = None,
        Either::Right(Either::Left(Either::Right(Ok(req)))) => {
          cold_fut(|| self.handle_fetch(req)).await;
        }
        Either::Right(Either::Left(Either::Right(Err(_)))) => fetch_rx = None,
        Either::Right(Either::Right(Either::Left(()))) => {
          let coalescing = last_idle_wake_at
            .is_some_and(|at| Instant::now().saturating_duration_since(at) < COMMIT_WAKE_COALESCE);
          if coalescing {
            pending_wake_refresh = true;
          } else {
            wake_refresh = true;
          }
        }
        Either::Right(Either::Right(Either::Right(()))) => {}
      }
    }
  }
}
