//! Per-core shard lease renewal and non-blocking coalesced acquisition.

use core::{cell::OnceCell, mem, pin::pin, result::Result as CoreResult, time::Duration};
use std::{collections::BTreeMap, net::SocketAddr, rc::Rc, time::Instant};

use anydb_net::Shutdown;
use anydb_spi_cluster::{DriverErr, LeaseGrant, LeaseSpi};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio::{
  Either, select,
  time::{sleep, timeout},
  try_spawn_local_in,
};
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_sync::{AbortSource, Notify, Semaphore};

use super::{
  super::{
    bootstrap::ListenerHandle,
    engine_hub::{ShardRecoveryArgs, recover_shard_resources},
    kv_adapter::RemoteKvStore,
    node_kv::{AcquireErr, AcquireLeaseOpts, CoreLeaseCmd, KvNodeMesh, acquire_lease_bounded},
    node_topo::{NodeTopoCoord, SeedConnCache, sync_shard_grant_to_seeds_cached},
    sched::BACKGROUND_GROUP,
  },
  dispatch::NodeShardMgr,
  lease_shutdown::{ShutdownLeaseCtx, shutdown_leases_and_drain},
  mailbox::OwnedSemPermit,
  router::spawn_orphan_takeover_watcher,
};
use crate::error::{Error, Result};

pub struct LeaseRenewArgs<L> {
  pub core_idx: usize,
  pub spi_node: NodeId,
  pub lease_ttl_ms: u64,
  pub mesh: KvNodeMesh,
  pub mgr: NodeShardMgr,
  pub grant_li: BTreeMap<u64, LeaseGrant>,
  pub lease_client: L,
  pub renew_seed_li: Vec<SocketAddr>,
  pub kv_store_cell: Rc<OnceCell<RemoteKvStore>>,
  pub kv_store_ready: Rc<Notify>,
}

#[derive(Clone, Copy)]
struct TopoSyncCtx<'a> {
  seed_li: &'a [SocketAddr],
  core_idx: usize,
  topo: &'a NodeTopoCoord,
}

async fn sync_grant_topo(
  seed_cache: &mut SeedConnCache,
  ctx: TopoSyncCtx<'_>,
  grant: (u64, u64, u64),
  remove: bool,
) -> Result<()> {
  let (shard_id, owner, epoch) = grant;
  if !ctx.seed_li.is_empty() {
    let (sc, snap) =
      sync_shard_grant_to_seeds_cached(seed_cache, ctx.seed_li, ctx.core_idx, grant, remove)
        .await?;
    ctx.topo.merge_snapshot(sc, snap).await;
  } else if remove {
    ctx
      .topo
      .remove_shard_grant(ShardId::new(shard_id), NodeId::new(owner))
      .await;
  } else {
    ctx
      .topo
      .upsert_shard_grant(
        ShardId::new(shard_id),
        NodeId::new(owner),
        Epoch::new(epoch),
      )
      .await;
  }
  Ok(())
}

async fn sync_grant_topo_with_retry(
  cache: &mut SeedConnCache,
  ctx: TopoSyncCtx<'_>,
  stop: &Shutdown,
  grant: (u64, u64, u64),
  remove: bool,
) {
  let res = select(stop.wait(), sync_grant_topo(cache, ctx, grant, remove)).await;
  let Either::Right(Err(first_err)) = res else {
    return;
  };
  if stop.hit() {
    return;
  }
  cache.clear();
  if matches!(
    select(stop.wait(), sleep(Duration::from_millis(50))).await,
    Either::Left(())
  ) {
    return;
  }
  if let Either::Right(Err(retry_err)) =
    select(stop.wait(), sync_grant_topo(cache, ctx, grant, remove)).await
  {
    log::warn!(
      "background shard {} core {} topo sync failed (remove={remove}): initial={first_err}; retry={retry_err}",
      grant.0,
      ctx.core_idx
    );
  }
}

const ACQ_MAX_CONCURRENCY: usize = 16;

struct AcqDoneMsg {
  shard_id: u64,
  spawn_gen: u64,
  res: CoreResult<LeaseGrant, AcquireErr>,
}

struct AcqDoneGuard {
  shard_id: u64,
  spawn_gen: u64,
  tx: MAsyncTx<mpmc::Ring<AcqDoneMsg>>,
  sent: bool,
}

impl AcqDoneGuard {
  async fn finish(mut self, res: CoreResult<LeaseGrant, AcquireErr>) {
    self.sent = true;
    let _ = self
      .tx
      .send(AcqDoneMsg {
        shard_id: self.shard_id,
        spawn_gen: self.spawn_gen,
        res,
      })
      .await;
  }
}

impl Drop for AcqDoneGuard {
  fn drop(&mut self) {
    if !self.sent {
      let _ = self.tx.try_send(AcqDoneMsg {
        shard_id: self.shard_id,
        spawn_gen: self.spawn_gen,
        res: Err(AcquireErr::Unavailable {
          shard_id: self.shard_id,
          detail: String::from("shard acquire task cancelled"),
        }),
      });
    }
  }
}

enum LeaseLoopEvent {
  Stop,
  Ctrl(CoreLeaseCmd),
  AcqDone(AcqDoneMsg),
  RenewDue,
}

async fn wait_lease_event(
  stop: &Shutdown,
  ctrl_rx: &MAsyncRx<mpmc::Ring<CoreLeaseCmd>>,
  done_rx: &MAsyncRx<mpmc::Ring<AcqDoneMsg>>,
  next_renew_at: Option<Instant>,
) -> LeaseLoopEvent {
  match next_renew_at {
    Some(dl) => {
      match select(
        stop.wait(),
        select(
          select(done_rx.recv(), ctrl_rx.recv()),
          sleep(dl.saturating_duration_since(Instant::now())),
        ),
      )
      .await
      {
        Either::Left(()) => LeaseLoopEvent::Stop,
        Either::Right(Either::Right(())) => LeaseLoopEvent::RenewDue,
        Either::Right(Either::Left(Either::Left(Ok(msg)))) => LeaseLoopEvent::AcqDone(msg),
        Either::Right(Either::Left(Either::Right(Ok(cmd)))) => LeaseLoopEvent::Ctrl(cmd),
        Either::Right(Either::Left(_)) => LeaseLoopEvent::Stop,
      }
    }
    None => match select(stop.wait(), select(done_rx.recv(), ctrl_rx.recv())).await {
      Either::Left(()) => LeaseLoopEvent::Stop,
      Either::Right(Either::Left(Ok(msg))) => LeaseLoopEvent::AcqDone(msg),
      Either::Right(Either::Right(Ok(cmd))) => LeaseLoopEvent::Ctrl(cmd),
      Either::Right(_) => LeaseLoopEvent::Stop,
    },
  }
}

fn is_terminal_lease_err(err: &DriverErr) -> bool {
  matches!(
    err,
    DriverErr::StaleEpoch { .. } | DriverErr::LeaseExpired | DriverErr::NotFound(_)
  )
}

type AcqWaiterMap = BTreeMap<u64, Vec<MAsyncTx<mpmc::One<CoreResult<u64, AcquireErr>>>>>;
type TopoSyncMsg = (u64, u64, u64, bool);

struct LeaseLoopState<L> {
  core_idx: usize,
  spi_node: NodeId,
  mesh: KvNodeMesh,
  mgr: NodeShardMgr,
  active_grant_li: BTreeMap<u64, LeaseGrant>,
  lease_client: L,
  renew_seed_li: Vec<SocketAddr>,
  seed_cache: SeedConnCache,
  next_renew_at: Option<Instant>,
  renew_step: Duration,
  stop: Shutdown,
  acq_sem: Rc<Semaphore>,
  done_tx: MAsyncTx<mpmc::Ring<AcqDoneMsg>>,
  topo_sync_tx: Option<MAsyncTx<mpmc::Ring<TopoSyncMsg>>>,
  inflight_acq: AcqWaiterMap,
  shard_gen: BTreeMap<u64, u64>,
  kv_store_cell: Rc<OnceCell<RemoteKvStore>>,
  kv_store_ready: Rc<Notify>,
  recovery_tasks: BTreeMap<u64, (AbortSource, ListenerHandle)>,
}

const DEFAULT_ACQUIRE_BUDGET: Duration = Duration::from_millis(10_000);

impl<L: LeaseSpi + Clone + 'static> LeaseLoopState<L> {
  fn spawn_shard_recovery(&mut self, shard_id: u64) {
    self.abort_shard_recovery(shard_id);
    let abort_src = AbortSource::new();
    let args = ShardRecoveryArgs {
      shard_id,
      core_idx: self.core_idx,
      mgr: Rc::clone(&self.mgr),
      kv_cell: Rc::clone(&self.kv_store_cell),
      kv_ready: Rc::clone(&self.kv_store_ready),
      stop: self.stop.clone(),
      abort: abort_src.token(),
    };
    match try_spawn_local_in(BACKGROUND_GROUP, async move {
      recover_shard_resources(args).await;
      Ok(())
    }) {
      Ok(handle) => {
        self.recovery_tasks.insert(shard_id, (abort_src, handle));
      }
      Err(err) => {
        log::warn!(
          "shard {shard_id} core {} failed to spawn resource recovery task: {err}",
          self.core_idx
        );
      }
    }
  }

  fn abort_shard_recovery(&mut self, shard_id: u64) {
    if let Some((abort_src, _handle)) = self.recovery_tasks.remove(&shard_id) {
      abort_src.abort();
    }
  }

  async fn handle_acq_done(&mut self, msg: AcqDoneMsg) {
    let Some(waiters) = self.inflight_acq.remove(&msg.shard_id) else {
      return;
    };
    let cur_gen = self.shard_gen.get(&msg.shard_id).copied().unwrap_or(0);
    let reply_res = match msg.res {
      Ok(grant) => {
        let still_valid = cur_gen == msg.spawn_gen
          && self.mgr.engine_live(grant.shard).is_ok()
          && self
            .mgr
            .lease(grant.shard)
            .is_some_and(|l| l.epoch == grant.epoch);
        if still_valid {
          let ep = grant.epoch.0;
          self.active_grant_li.insert(msg.shard_id, grant);
          if self.next_renew_at.is_none() {
            self.next_renew_at = Some(Instant::now() + self.renew_step);
          }
          self.spawn_shard_recovery(msg.shard_id);
          Ok(ep)
        } else {
          self.mesh.remove_shard_owner(msg.shard_id).await;
          Err(AcquireErr::Fenced {
            shard_id: msg.shard_id,
            detail: String::from("shard acquire superseded by drain or newer epoch"),
          })
        }
      }
      Err(err) => Err(err),
    };
    for tx in waiters {
      let _ = tx.try_send(reply_res.clone());
    }
  }

  async fn exec_ctrl_cmd(&mut self, cmd: CoreLeaseCmd) {
    match cmd {
      CoreLeaseCmd::Drain {
        shard_id,
        expected_owner,
        expected_epoch,
        reply,
      } => {
        let res = if expected_owner.is_some_and(|o| o != self.spi_node.0) {
          Err(Error::Invalid(format!(
            "shard {shard_id} drain owner mismatch: expected {expected_owner:?}, local {}",
            self.spi_node.0
          )))
        } else {
          match self.active_grant_li.get(&shard_id).copied() {
            Some(grant) if expected_epoch.is_some_and(|exp| grant.epoch.0 != exp) => {
              Err(Error::Invalid(format!(
                "shard {shard_id} stale drain epoch: expected {expected_epoch:?}, current {}",
                grant.epoch.0
              )))
            }
            Some(grant) => {
              self.abort_shard_recovery(shard_id);
              match self.lease_client.revoke(grant).await {
                Ok(())
                | Err(
                  DriverErr::LeaseExpired | DriverErr::StaleEpoch { .. } | DriverErr::NotFound(_),
                ) => {
                  let g = self.shard_gen.entry(shard_id).or_insert(0);
                  *g = g.saturating_add(1);
                  self.active_grant_li.remove(&shard_id);
                  self.mesh.mark_shard_drained(shard_id).await;
                  sync_grant_topo(
                    &mut self.seed_cache,
                    TopoSyncCtx {
                      seed_li: &self.renew_seed_li,
                      core_idx: self.core_idx,
                      topo: &self.mesh.topo,
                    },
                    (shard_id, self.spi_node.0, grant.epoch.0),
                    true,
                  )
                  .await
                  .map(|()| grant.epoch.0)
                }
                Err(err) => Err(Error::Server(format!(
                  "shard `{shard_id}` revoke failed: {err}"
                ))),
              }
            }
            None => Err(Error::Invalid(format!(
              "shard {shard_id} not held on core {}",
              self.core_idx
            ))),
          }
        };
        if self.active_grant_li.is_empty() {
          self.next_renew_at = None;
        }
        let _ = reply.try_send(res);
      }
      CoreLeaseCmd::Acquire { shard_id, reply } => {
        let sid = ShardId::new(shard_id);
        let live_cur = self.active_grant_li.get(&shard_id).copied().filter(|cur| {
          self.mgr.engine_live(sid).is_ok()
            && self.mgr.lease(sid).is_some_and(|l| l.epoch == cur.epoch)
        });
        if let Some(cur) = live_cur {
          let _ = reply.try_send(Ok(cur.epoch.0));
          return;
        }
        if let Some(waiters) = self.inflight_acq.get_mut(&shard_id) {
          waiters.push(reply);
          return;
        }
        let had_stale = self.active_grant_li.remove(&shard_id).is_some();
        let g = self.shard_gen.entry(shard_id).or_insert(0);
        *g = g.saturating_add(1);
        let spawn_gen = *g;
        self.inflight_acq.insert(shard_id, vec![reply]);

        let (
          mut t_client,
          t_mesh,
          t_mgr,
          t_stop,
          t_sem,
          t_done_tx,
          t_topo_tx,
          has_seeds,
          core_idx,
          spi_node,
        ) = (
          self.lease_client.clone(),
          self.mesh.clone(),
          Rc::clone(&self.mgr),
          self.stop.clone(),
          Rc::clone(&self.acq_sem),
          self.done_tx.clone(),
          self.topo_sync_tx.clone(),
          !self.renew_seed_li.is_empty(),
          self.core_idx,
          self.spi_node,
        );
        if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
          let guard = AcqDoneGuard {
            shard_id,
            spawn_gen,
            tx: t_done_tx,
            sent: false,
          };
          let Either::Right(Ok(permit)) = select(t_stop.wait(), t_sem.acquire(1)).await else {
            guard
              .finish(Err(AcquireErr::Unavailable {
                shard_id,
                detail: String::from("shard acquire interrupted before permit"),
              }))
              .await;
            return;
          };
          let _permit = OwnedSemPermit::from_permit(&t_sem, permit);
          if had_stale {
            t_mesh.remove_shard_owner(shard_id).await;
          }
          let acq_t0 = Instant::now();
          let acq = acquire_lease_bounded(
            &mut t_client,
            AcquireLeaseOpts {
              shard: sid,
              self_node: spi_node,
              budget: DEFAULT_ACQUIRE_BUDGET,
              retry_quorum: false,
            },
            &t_stop,
            |s| t_mesh.topo.shard_owner(s),
          )
          .await;
          let acq_ms = acq_t0.elapsed().as_millis();
          if acq_ms > 500 {
            log::info!(
              "shard acquire slow: shard={} core={} elapsed_ms={} ok={}",
              shard_id,
              core_idx,
              acq_ms,
              acq.is_ok()
            );
          }
          let out = match acq {
            Ok(grant) if t_stop.hit() => {
              t_mgr.remove_held_if_revoked(sid, grant.epoch);
              let _ = timeout(Duration::from_millis(500), t_client.revoke(grant)).await;
              Err(AcquireErr::Unavailable {
                shard_id,
                detail: String::from("shard acquire interrupted by shutdown"),
              })
            }
            Ok(grant) => {
              if t_mgr.engine_live(sid).is_err()
                || t_mgr.lease(sid).is_none_or(|l| l.epoch != grant.epoch)
              {
                t_mesh.remove_shard_owner(shard_id).await;
                Err(AcquireErr::Fenced {
                  shard_id,
                  detail: String::from("shard acquire fenced while completing"),
                })
              } else {
                // Witness lease + local engine are live: commit ownership across mesh/active_grant_li
                // atomically and push seed topo propagation via the single persistent SeedConnCache queue.
                t_mesh.register_shard_owner(shard_id, core_idx).await;
                t_mesh
                  .topo
                  .upsert_shard_grant(sid, grant.owner, grant.epoch)
                  .await;
                if let Some(tx) = t_topo_tx
                  && let Err(err) = tx.try_send((shard_id, grant.owner.0, grant.epoch.0, false))
                {
                  log::warn!(
                    "shard {} core {} failed to enqueue seed topo grant sync: {err:?}",
                    shard_id,
                    core_idx
                  );
                }
                Ok(grant)
              }
            }
            Err(err) => {
              if had_stale && !has_seeds {
                t_mesh.topo.remove_shard_grant(sid, spi_node).await;
              }
              Err(err)
            }
          };
          guard.finish(out).await;
        }) && let Some(waiters) = self.inflight_acq.remove(&shard_id)
        {
          let err = Err(AcquireErr::Unavailable {
            shard_id,
            detail: format!("failed to spawn shard acquire task: {err}"),
          });
          for tx in waiters {
            let _ = tx.try_send(err.clone());
          }
        }
      }
    }
  }

  async fn drain_pending_msgs(
    &mut self,
    ctrl_rx: &MAsyncRx<mpmc::Ring<CoreLeaseCmd>>,
    done_rx: &MAsyncRx<mpmc::Ring<AcqDoneMsg>>,
  ) {
    while let Ok(msg) = done_rx.try_recv() {
      self.handle_acq_done(msg).await;
    }
    while let Ok(cmd) = ctrl_rx.try_recv() {
      self.exec_ctrl_cmd(cmd).await;
    }
  }
}

pub fn spawn_lease_renew_loop<L: LeaseSpi + Clone + 'static>(
  args: LeaseRenewArgs<L>,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let LeaseRenewArgs {
    core_idx,
    spi_node,
    lease_ttl_ms,
    mesh,
    mgr,
    grant_li,
    lease_client,
    renew_seed_li,
    kv_store_cell,
    kv_store_ready,
  } = args;
  let ctrl_rx = mesh.ctrl_rx_li[core_idx].clone();
  let orphan_h = if core_idx == 0 {
    Some(spawn_orphan_takeover_watcher(spi_node, mesh.clone(), stop)?)
  } else {
    None
  };
  let (kv_done_tx, kv_done_rx) = mpmc::null_async();
  mesh.witness().register_kv_lease_loop(kv_done_rx);
  let (renew_stop, renew_mesh) = (stop.clone(), mesh);
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let renew_step =
      Duration::from_millis((lease_ttl_ms / 3).max(20).min((lease_ttl_ms / 2).max(1)));
    let (done_tx, done_rx) = mpmc::bounded_async::<AcqDoneMsg>(1024);
    let acq_sem = Rc::new(Semaphore::new(ACQ_MAX_CONCURRENCY));
    let (topo_sync_tx, topo_sync_h) = if !renew_seed_li.is_empty() {
      let (tx, rx) = mpmc::bounded_async::<TopoSyncMsg>(256);
      let (t_stop, t_mesh, t_seeds) = (
        renew_stop.clone(),
        renew_mesh.clone(),
        renew_seed_li.clone(),
      );
      let h = try_spawn_local_in(BACKGROUND_GROUP, async move {
        let mut cache = SeedConnCache::new();
        while let Either::Right(Ok((sid, owner, ep, remove))) =
          select(t_stop.wait(), rx.recv()).await
        {
          sync_grant_topo_with_retry(
            &mut cache,
            TopoSyncCtx {
              seed_li: &t_seeds,
              core_idx,
              topo: &t_mesh.topo,
            },
            &t_stop,
            (sid, owner, ep),
            remove,
          )
          .await;
        }
        cache.clear();
        Ok::<(), Error>(())
      })
      .map_err(|err| Error::Server(format!("failed to spawn shard topo sync loop: {err}")))?;
      (Some(tx), Some(h))
    } else {
      (None, None)
    };

    let mut state = LeaseLoopState {
      core_idx,
      spi_node,
      mesh: renew_mesh,
      mgr,
      next_renew_at: (!grant_li.is_empty()).then(|| Instant::now() + renew_step),
      active_grant_li: grant_li,
      lease_client,
      renew_seed_li,
      seed_cache: SeedConnCache::new(),
      renew_step,
      stop: renew_stop,
      acq_sem,
      done_tx,
      topo_sync_tx,
      inflight_acq: AcqWaiterMap::new(),
      shard_gen: BTreeMap::new(),
      kv_store_cell,
      kv_store_ready,
      recovery_tasks: BTreeMap::new(),
    };
    let startup_shards: Vec<u64> = state.active_grant_li.keys().copied().collect();
    for sid in startup_shards {
      state.spawn_shard_recovery(sid);
    }

    loop {
      let do_renew = if state.next_renew_at.is_some_and(|dl| Instant::now() >= dl) {
        true
      } else {
        match wait_lease_event(&state.stop, &ctrl_rx, &done_rx, state.next_renew_at).await {
          LeaseLoopEvent::Stop => break,
          LeaseLoopEvent::RenewDue => true,
          LeaseLoopEvent::AcqDone(msg) => {
            state.handle_acq_done(msg).await;
            false
          }
          LeaseLoopEvent::Ctrl(cmd) => {
            state.exec_ctrl_cmd(cmd).await;
            false
          }
        }
      };
      if do_renew {
        state.drain_pending_msgs(&ctrl_rx, &done_rx).await;
        let mut key_li: Vec<(u64, u64)> = state
          .active_grant_li
          .keys()
          .map(|&sid| {
            let exp = state
              .mgr
              .lease(ShardId::new(sid))
              .map_or(0, |l| l.expire_ms);
            (exp, sid)
          })
          .collect();
        key_li.sort_unstable();
        let (mut had_transient_err, mut consec_no_quorum) = (false, 0_u8);
        for (_, sid) in key_li {
          state.drain_pending_msgs(&ctrl_rx, &done_rx).await;
          if state.stop.hit() {
            break;
          }
          let Some(cur) = state.active_grant_li.get(&sid).copied() else {
            continue;
          };
          let mut renew_client = state.lease_client.clone();
          let mut renew_fut = pin!(renew_client.renew(cur));
          let renew_opt = loop {
            match select(
              &mut renew_fut,
              wait_lease_event(&state.stop, &ctrl_rx, &done_rx, None),
            )
            .await
            {
              Either::Left(res) => break Some(res),
              Either::Right(LeaseLoopEvent::Stop) => break None,
              Either::Right(LeaseLoopEvent::AcqDone(msg)) => {
                state.handle_acq_done(msg).await;
              }
              Either::Right(LeaseLoopEvent::Ctrl(cmd)) => {
                state.exec_ctrl_cmd(cmd).await;
              }
              Either::Right(LeaseLoopEvent::RenewDue) => {}
            }
            if state.stop.hit() {
              break None;
            }
          };
          let Some(renew_res) = renew_opt else {
            break;
          };
          if !state
            .active_grant_li
            .get(&sid)
            .is_some_and(|g| g.epoch == cur.epoch)
          {
            continue;
          }
          match renew_res {
            Ok(next) => {
              consec_no_quorum = 0;
              if state.renew_seed_li.is_empty() {
                state
                  .mesh
                  .topo
                  .upsert_shard_grant(next.shard, next.owner, next.epoch)
                  .await;
              }
              state.active_grant_li.insert(sid, next);
            }
            Err(ref err) if is_terminal_lease_err(err) => {
              consec_no_quorum = 0;
              state.abort_shard_recovery(sid);
              let g = state.shard_gen.entry(sid).or_insert(0);
              *g = g.saturating_add(1);
              state.active_grant_li.remove(&sid);
              state
                .mgr
                .remove_held_if_revoked(ShardId::new(sid), cur.epoch);
              state.mesh.remove_shard_owner(sid).await;
              state
                .mesh
                .topo
                .remove_shard_grant(ShardId::new(sid), state.spi_node)
                .await;
              if let Some(ref tx) = state.topo_sync_tx
                && let Err(err) = tx.try_send((sid, state.spi_node.0, cur.epoch.0, true))
              {
                log::warn!(
                  "shard {} core {} failed to enqueue seed topo clear sync: {err:?}",
                  sid,
                  state.core_idx
                );
              }
            }
            Err(DriverErr::NoQuorum) => {
              had_transient_err = true;
              consec_no_quorum = consec_no_quorum.saturating_add(1);
              if consec_no_quorum >= 2 {
                break;
              }
            }
            Err(DriverErr::NotLeader { .. }) => {
              had_transient_err = true;
            }
            Err(_) => {}
          }
        }
        if state.stop.hit() {
          break;
        }
        let next_step = if had_transient_err {
          state.renew_step.min(Duration::from_millis(250))
        } else {
          state.renew_step
        };
        state.next_renew_at =
          (!state.active_grant_li.is_empty()).then(|| Instant::now() + next_step);
      }
    }
    state.acq_sem.close();
    for (shard_id, waiters) in mem::take(&mut state.inflight_acq) {
      let err = Err(AcquireErr::Unavailable {
        shard_id,
        detail: String::from("shard lease loop stopped"),
      });
      for tx in waiters {
        let _ = tx.try_send(err.clone());
      }
    }
    state.seed_cache.clear();
    for (_, (abort_src, handle)) in mem::take(&mut state.recovery_tasks) {
      abort_src.abort();
      let _ = handle.await;
    }
    drop(state.topo_sync_tx.take());
    if let Some(h) = topo_sync_h {
      let _ = h.await;
    }
    if let Some(h) = orphan_h {
      let _ = h.await;
    }
    while let Ok(cmd) = ctrl_rx.try_recv() {
      drop(cmd);
    }
    while let Ok(msg) = done_rx.try_recv() {
      if let Ok(grant) = msg.res {
        state.active_grant_li.insert(msg.shard_id, grant);
      }
    }
    let store_snap = state
      .kv_store_cell
      .get()
      .map(|store| store.client.topo_snapshot());
    shutdown_leases_and_drain(ShutdownLeaseCtx {
      core_idx,
      spi_node,
      mgr: &state.mgr,
      mesh: &state.mesh,
      lease_client: &state.lease_client,
      grants: mem::take(&mut state.active_grant_li),
      seed_li: &state.renew_seed_li,
      store_snap,
    })
    .await;
    drop(kv_done_tx);
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn shard lease renew loop: {err}")))
}
