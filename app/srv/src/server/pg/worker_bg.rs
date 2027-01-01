//! Background tasks of one SQL worker core and their bounded shutdown drain.

use core::{
  future::{Future, poll_fn},
  pin::{Pin, pin},
  task::{Context, Poll},
  time::Duration,
};
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId};
use anydb_net::Shutdown;
use anydb_pg_engine::{
  EngineCtx, PgOrgAuth,
  cluster::{IdleDbAction, PeerDbReq},
  instance::InvalidationRx,
};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::DeadlineMs;
use anydb_tenant::TenantPlane;
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_exec::{Either, JoinHandle, cold_pin, select, sleep, timeout, try_spawn_local_in};
use hio_sync::AbortSource;

use super::sched::BACKGROUND_GROUP;
use crate::{
  error::{Error, Result},
  server::{bootstrap::prefer_primary_error, hook::WakeTap},
};

/// Upper bound of one cross-core terminate drain.
///
/// A terminated session normally closes within one wake of its abort token, so
/// the wake-driven drain below finishes in a few events; the bound only stops a
/// session that never observes its token from hanging the drop reply.
const TERMINATE_DRAIN_TIMEOUT: Duration = Duration::from_millis(150);

/// Upper bound granted to the background-task drain of one worker core.
///
/// Background tasks observe the same stop latch as the listeners, so the drain
/// normally finishes within one wake; the bound only stops a task that ignores
/// the latch from holding the tenant plane open forever.
pub const BACKGROUND_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Waits until the local sessions of one database have unwound.
///
/// Every terminated session closes as its own task on this core, and each task
/// completion fires the park-only wake tap, so the drain rechecks exactly once
/// per session close instead of polling on a fixed cadence. One deadline bounds
/// a session that never observes its abort token; the terminate itself already
/// signaled every session, so a laggard unwinds after the reply.
async fn wait_local_db_sessions_zero<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &Rc<EngineCtx<B, P>>,
  org_id: OrgId,
  db_id: DatabaseId,
) {
  let deadline = sleep(TERMINATE_DRAIN_TIMEOUT);
  let mut deadline = pin!(deadline);
  let tap = WakeTap::register();
  loop {
    if engine.local_db_session_cnt(org_id, db_id) == 0 {
      return;
    }
    match select(&mut deadline, tap.wait()).await {
      Either::Left(()) => return,
      // A session close consumed one permit; the next wait parks until the
      // next close, so the tap never spins.
      Either::Right(()) => {}
    }
  }
}

/// Spawns the cross-core `DROP DATABASE` request loop of one worker core.
///
/// The returned handle owns the task, so the worker core keeps it and drains it
/// before the tenant plane closes.
pub(super) fn spawn_peer_db_loop<B>(
  engine: Rc<EngineCtx<B, TenantPlane<B>>>,
  my_rx: MAsyncRx<mpmc::Ring<PeerDbReq>>,
  stop: &Shutdown,
) -> Result<JoinHandle<()>>
where
  B: KvStore + Clone + 'static,
{
  let peer_stop = stop.clone();
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      while !peer_stop.hit() {
        match select(my_rx.recv(), peer_stop.wait()).await {
          Either::Left(Ok(req)) => match req.action {
            IdleDbAction::Count => {
              let cnt = engine.local_db_session_cnt(req.org_id, req.db_id);
              if req.reply.try_send(cnt).is_err() {
                log::debug!("anydbd: cross-core database session count reply lost");
              }
            }
            IdleDbAction::Terminate => {
              engine.terminate_local_db_sessions(req.org_id, req.db_id);
              wait_local_db_sessions_zero(&engine, req.org_id, req.db_id).await;
              if req.reply.try_send(0).is_err() {
                log::debug!("anydbd: cross-core database terminate reply lost");
              }
            }
          },
          Either::Left(Err(_)) | Either::Right(()) => break,
        }
      }
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn peer_db loop: {err}")))
}

/// Cross-core request instructing one SQL worker core to invalidate cached org auth state.
pub(super) struct PeerAuthInvalReq {
  pub(super) org_id: OrgId,
  pub(super) reply: MAsyncTx<mpmc::One<()>>,
}

/// Sends synchronous auth-cache invalidation requests to every SQL worker core.
#[derive(Clone)]
pub(in crate::server) struct PgAuthInvalCtrl {
  tx_li: Vec<MAsyncTx<mpmc::Ring<PeerAuthInvalReq>>>,
}

impl PgAuthInvalCtrl {
  /// Builds a controller targeting each SQL worker core's invalidation inbox.
  pub(super) fn new(tx_li: Vec<MAsyncTx<mpmc::Ring<PeerAuthInvalReq>>>) -> Self {
    Self { tx_li }
  }

  /// Spawns an auth-invalidation loop for a single shared `EngineCtx` (e.g. `serve.rs`).
  pub(in crate::server) fn spawn_for_engine<B>(
    engine: Rc<EngineCtx<B, TenantPlane<B>>>,
    stop: &Shutdown,
  ) -> Result<Self>
  where
    B: KvStore + Clone + 'static,
  {
    let (tx, rx) = mpmc::bounded_async::<PeerAuthInvalReq>(16);
    let loop_stop = stop.clone();
    try_spawn_local_in(
      BACKGROUND_GROUP,
      cold_pin(move || async move {
        while !loop_stop.hit() {
          match select(rx.recv(), loop_stop.wait()).await {
            Either::Left(Ok(req)) => {
              engine.invalidate_org_auth_cache(req.org_id);
              if req.reply.try_send(()).is_err() {
                log::debug!("anydbd: auth invalidation reply lost");
              }
            }
            Either::Left(Err(_)) | Either::Right(()) => break,
          }
        }
      }),
    )
    .map_err(|err| Error::Server(format!("failed to spawn pg auth invalidation loop: {err}")))?;
    Ok(Self::new(vec![tx]))
  }

  /// Invalidates `org_id`'s cached auth state across every PG worker core and waits for acks.
  pub(in crate::server) async fn invalidate_org_auth(&self, org_id: OrgId) -> Result<()> {
    if self.tx_li.is_empty() {
      return Ok(());
    }
    timeout(BACKGROUND_DRAIN_TIMEOUT, async {
      let mut rx_li = Vec::with_capacity(self.tx_li.len());
      for tx in &self.tx_li {
        let (reply_tx, reply_rx) = mpmc::one_async();
        tx.send(PeerAuthInvalReq {
          org_id,
          reply: reply_tx,
        })
        .await
        .map_err(|_| Error::Server(String::from("pg worker auth invalidation channel closed")))?;
        rx_li.push(reply_rx);
      }
      for rx in rx_li {
        rx.recv().await.map_err(|_| {
          Error::Server(String::from(
            "pg worker auth invalidation reply channel closed",
          ))
        })?;
      }
      Ok(())
    })
    .await
    .map_err(|_| Error::Server(String::from("pg worker auth invalidation timed out")))?
  }
}

/// Spawns the cross-core catalog and synchronous auth invalidation loop of one worker core.
///
/// The returned handle owns the task, so the worker core keeps it and drains it
/// before the tenant plane closes.
pub(super) fn spawn_invalidation_loop<B>(
  engine: Rc<EngineCtx<B, TenantPlane<B>>>,
  inv_rx: InvalidationRx,
  auth_inval_rx: Option<MAsyncRx<mpmc::Ring<PeerAuthInvalReq>>>,
  stop: &Shutdown,
) -> Result<JoinHandle<()>>
where
  B: KvStore + Clone + 'static,
{
  let inv_stop = stop.clone();
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      let (mut inv_rx, mut auth_inval_rx) = (inv_rx, auth_inval_rx);
      while !inv_stop.hit() {
        if let Some(ref auth_rx) = auth_inval_rx {
          match select(select(inv_rx.recv(), auth_rx.recv()), inv_stop.wait()).await {
            Either::Left(Either::Left(Ok(msg))) => {
              engine.apply_invalidation(msg);
            }
            Either::Left(Either::Left(Err(err))) => {
              if !inv_stop.hit() {
                log::debug!("anydbd: catalog invalidation channel closed: {err}");
              }
              break;
            }
            Either::Right(()) => break,
            Either::Left(Either::Right(Ok(req))) => {
              engine.invalidate_org_auth_cache(req.org_id);
              if req.reply.try_send(()).is_err() {
                log::debug!("anydbd: cross-core auth invalidation reply lost");
              }
            }
            Either::Left(Either::Right(Err(_))) => {
              auth_inval_rx = None;
            }
          }
        } else {
          match select(inv_rx.recv(), inv_stop.wait()).await {
            Either::Left(Ok(msg)) => {
              engine.apply_invalidation(msg);
            }
            Either::Left(Err(err)) => {
              if !inv_stop.hit() {
                log::debug!("anydbd: catalog invalidation channel closed: {err}");
              }
              break;
            }
            Either::Right(()) => break,
          }
        }
      }
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn catalog invalidation loop: {err}")))
}

/// Notifies and drains one worker core's background tasks.
///
/// The stop latch is triggered first so every retained task leaves its wait, then
/// the join handles are polled under `budget`. A task that outlives the budget is
/// cancelled and reported as an error, so the caller never closes the tenant
/// plane while a background task still holds the engine.
pub async fn drain_worker_background_tasks(
  stop: &Shutdown,
  mut handle_li: Vec<JoinHandle<()>>,
  budget: Duration,
) -> Result<()> {
  stop.trigger();
  if handle_li.is_empty() {
    return Ok(());
  }
  let drain = poll_fn(|cx: &mut Context<'_>| {
    let mut idx = 0;
    while idx < handle_li.len() {
      match Pin::new(&mut handle_li[idx]).poll(cx) {
        Poll::Ready(outcome) => {
          drop(handle_li.swap_remove(idx));
          if let Err(err) = outcome {
            log::debug!("anydbd: worker background task exited with {err}");
          }
        }
        Poll::Pending => idx += 1,
      }
    }
    if handle_li.is_empty() {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  });
  let drained = timeout(budget, drain).await;
  if drained.is_ok() {
    return Ok(());
  }
  let pending = handle_li.len();
  for handle in handle_li.drain(..) {
    handle.abort();
  }
  Err(Error::Server(format!(
    "worker core background drain exceeded {budget:?} with {pending} task(s) still running"
  )))
}

fn stop_deadline() -> Option<DeadlineMs> {
  hio_exec::try_now_ms()
    .ok()
    .map(|ms| DeadlineMs::new(ms.saturating_add(5_000)))
}

/// Closes the login and tenant plane of one worker core under one bounded deadline.
async fn stop_worker_auth<B>(auth: &PgOrgAuth<B, TenantPlane<B>>)
where
  B: KvStore + Clone + 'static,
{
  let stop_deadline = stop_deadline();
  let stop_abort = AbortSource::new();
  if let Err(err) = auth.stop(stop_deadline, &stop_abort.token()).await {
    log::debug!("anydbd: worker lease plane stop failed: {err}");
  }
}

/// Finishes one worker core exit through one shared order.
///
/// Every exit path notifies and drains the background tasks under a bounded
/// deadline, merges a drain failure into the primary result with
/// `prefer_primary_error`, and only closes the tenant plane when the drain
/// completed; a task still holding the engine therefore never loses its plane.
pub(super) async fn finish_worker_exit<B>(
  stop: &Shutdown,
  task_li: Vec<JoinHandle<()>>,
  auth: &PgOrgAuth<B, TenantPlane<B>>,
  stop_auth_on_exit: bool,
  worker_core_id: u32,
  result: Result<()>,
) -> Result<()>
where
  B: KvStore + Clone + 'static,
{
  let mut result = result;
  let mut drained = true;
  if let Err(err) = drain_worker_background_tasks(stop, task_li, BACKGROUND_DRAIN_TIMEOUT).await {
    drained = false;
    log::warn!("anydbd: worker {worker_core_id} background drain failed: {err}");
    result = Err(match result {
      Ok(()) => err,
      Err(primary) => prefer_primary_error(primary, err),
    });
  }
  if stop_auth_on_exit && drained {
    stop_worker_auth(auth).await;
  }
  result
}
