//! Per-core shard lease renewal and non-blocking coalesced acquisition.

use core::{pin::pin, result::Result as CoreResult, time::Duration};
use std::{collections::BTreeMap, net::SocketAddr, rc::Rc, time::Instant};

use anydb_net::Shutdown;
use anydb_spi_cluster::{DriverErr, LeaseGrant, LeaseSpi};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio::{Either, select, time::sleep, try_spawn_local_in};
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_sync::Semaphore;
use ihash::{HashMap, HashMapExt};

use super::{
  super::{
    bootstrap::ListenerHandle,
    node_kv::{
      AcquireErr, AcquireLeaseOpts, CoreLeaseCmd, DEFAULT_LEASE_TTL_MS, KvNodeMesh,
      acquire_lease_bounded,
    },
    node_topo::{NodeTopoCoord, SeedConnCache, sync_shard_grant_to_seeds_cached},
    sched::BACKGROUND_GROUP,
  },
  dispatch::NodeShardMgr,
  mailbox::OwnedSemPermit,
  router::spawn_orphan_takeover_watcher,
};
use crate::error::{Error, Result};

pub struct LeaseRenewArgs<L> {
  pub core_idx: usize,
  pub spi_node: NodeId,
  pub mesh: KvNodeMesh,
  pub mgr: NodeShardMgr,
  pub grant_li: BTreeMap<u64, LeaseGrant>,
  pub lease_client: L,
  pub renew_seed_li: Vec<SocketAddr>,
}

async fn sync_grant_topo(
  seed_cache: &mut SeedConnCache,
  seed_li: &[SocketAddr],
  core_idx: usize,
  topo: &NodeTopoCoord,
  grant: (u64, u64, u64),
  remove: bool,
) -> Result<()> {
  let (shard_id, owner, epoch) = grant;
  if !seed_li.is_empty() {
    let (sc, snap) =
      sync_shard_grant_to_seeds_cached(seed_cache, seed_li, core_idx, grant, remove).await?;
    topo.merge_snapshot(sc, snap).await;
  } else if remove {
    topo
      .remove_shard_grant(ShardId::new(shard_id), NodeId::new(owner))
      .await;
  } else {
    topo
      .upsert_shard_grant(
        ShardId::new(shard_id),
        NodeId::new(owner),
        Epoch::new(epoch),
      )
      .await;
  }
  Ok(())
}

const ACQ_MAX_CONCURRENCY: usize = 2;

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

type AcqWaiterMap = HashMap<u64, Vec<MAsyncTx<mpmc::One<CoreResult<u64, AcquireErr>>>>>;

struct LeaseCtrlCtx<'a, L> {
  core_idx: usize,
  spi_node: NodeId,
  mesh: &'a KvNodeMesh,
  mgr: &'a NodeShardMgr,
  active_grant_li: &'a mut BTreeMap<u64, LeaseGrant>,
  lease_client: &'a mut L,
  renew_seed_li: &'a [SocketAddr],
  seed_cache: &'a mut SeedConnCache,
  next_renew_at: &'a mut Option<Instant>,
  renew_step: Duration,
  stop: &'a Shutdown,
  acq_sem: &'a Rc<Semaphore>,
  done_tx: &'a MAsyncTx<mpmc::Ring<AcqDoneMsg>>,
  inflight_acq: &'a mut AcqWaiterMap,
  shard_gen: &'a mut HashMap<u64, u64>,
}

const DEFAULT_ACQUIRE_BUDGET: Duration = Duration::from_millis(10_000);

async fn handle_acq_done<L>(ctx: &mut LeaseCtrlCtx<'_, L>, msg: AcqDoneMsg) {
  let Some(waiters) = ctx.inflight_acq.remove(&msg.shard_id) else {
    return;
  };
  let cur_gen = ctx.shard_gen.get(&msg.shard_id).copied().unwrap_or(0);
  let reply_res = match msg.res {
    Ok(grant) => {
      let still_valid = cur_gen == msg.spawn_gen
        && ctx.mgr.engine_live(grant.shard).is_ok()
        && ctx
          .mgr
          .lease(grant.shard)
          .is_some_and(|l| l.epoch == grant.epoch);
      if still_valid {
        let ep = grant.epoch.0;
        ctx.active_grant_li.insert(msg.shard_id, grant);
        if ctx.next_renew_at.is_none() {
          *ctx.next_renew_at = Some(Instant::now() + ctx.renew_step);
        }
        Ok(ep)
      } else {
        ctx.mesh.remove_shard_owner(msg.shard_id).await;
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

async fn exec_lease_ctrl_cmd<L: LeaseSpi + Clone + 'static>(
  ctx: &mut LeaseCtrlCtx<'_, L>,
  cmd: CoreLeaseCmd,
) {
  match cmd {
    CoreLeaseCmd::Drain {
      shard_id,
      expected_owner,
      expected_epoch,
      reply,
    } => {
      let res = if expected_owner.is_some_and(|o| o != ctx.spi_node.0) {
        Err(Error::Invalid(format!(
          "shard {shard_id} drain owner mismatch: expected {expected_owner:?}, local {}",
          ctx.spi_node.0
        )))
      } else {
        match ctx.active_grant_li.get(&shard_id).copied() {
          Some(grant) if expected_epoch.is_some_and(|exp| grant.epoch.0 != exp) => {
            Err(Error::Invalid(format!(
              "shard {shard_id} stale drain epoch: expected {expected_epoch:?}, current {}",
              grant.epoch.0
            )))
          }
          Some(grant) => match ctx.lease_client.revoke(grant).await {
            Ok(())
            | Err(
              DriverErr::LeaseExpired | DriverErr::StaleEpoch { .. } | DriverErr::NotFound(_),
            ) => {
              let g = ctx.shard_gen.entry(shard_id).or_insert(0);
              *g = g.saturating_add(1);
              ctx.active_grant_li.remove(&shard_id);
              ctx.mesh.mark_shard_drained(shard_id).await;
              sync_grant_topo(
                ctx.seed_cache,
                ctx.renew_seed_li,
                ctx.core_idx,
                &ctx.mesh.topo,
                (shard_id, ctx.spi_node.0, grant.epoch.0),
                true,
              )
              .await
              .map(|()| grant.epoch.0)
            }
            Err(err) => Err(Error::Server(format!(
              "shard `{shard_id}` revoke failed: {err}"
            ))),
          },
          None => Err(Error::Invalid(format!(
            "shard {shard_id} not held on core {}",
            ctx.core_idx
          ))),
        }
      };
      if ctx.active_grant_li.is_empty() {
        *ctx.next_renew_at = None;
      }
      let _ = reply.try_send(res);
    }
    CoreLeaseCmd::Acquire { shard_id, reply } => {
      let sid = ShardId::new(shard_id);
      let live_cur = ctx.active_grant_li.get(&shard_id).copied().filter(|cur| {
        ctx.mgr.engine_live(sid).is_ok() && ctx.mgr.lease(sid).is_some_and(|l| l.epoch == cur.epoch)
      });
      if let Some(cur) = live_cur {
        let _ = reply.try_send(Ok(cur.epoch.0));
        return;
      }
      if let Some(waiters) = ctx.inflight_acq.get_mut(&shard_id) {
        waiters.push(reply);
        return;
      }
      let had_stale = ctx.active_grant_li.remove(&shard_id).is_some();
      let g = ctx.shard_gen.entry(shard_id).or_insert(0);
      *g = g.saturating_add(1);
      let spawn_gen = *g;
      ctx.inflight_acq.insert(shard_id, vec![reply]);

      let (mut t_client, t_mesh, t_mgr, t_stop, t_sem, t_done_tx, t_seeds, core_idx, spi_node) = (
        ctx.lease_client.clone(),
        ctx.mesh.clone(),
        Rc::clone(ctx.mgr),
        ctx.stop.clone(),
        Rc::clone(ctx.acq_sem),
        ctx.done_tx.clone(),
        ctx.renew_seed_li.to_vec(),
        ctx.core_idx,
        ctx.spi_node,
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
              t_mesh.register_shard_owner(shard_id, core_idx).await;
              let mut task_seed_cache = SeedConnCache::new();
              let mut sync_res = sync_grant_topo(
                &mut task_seed_cache,
                &t_seeds,
                core_idx,
                &t_mesh.topo,
                (shard_id, grant.owner.0, grant.epoch.0),
                false,
              )
              .await;
              if sync_res.is_err()
                && !t_stop.hit()
                && t_mgr.lease(sid).is_some_and(|l| l.epoch == grant.epoch)
              {
                task_seed_cache.clear();
                if !matches!(
                  select(t_stop.wait(), sleep(Duration::from_millis(50))).await,
                  Either::Left(())
                ) {
                  sync_res = sync_grant_topo(
                    &mut task_seed_cache,
                    &t_seeds,
                    core_idx,
                    &t_mesh.topo,
                    (shard_id, grant.owner.0, grant.epoch.0),
                    false,
                  )
                  .await;
                }
              }
              task_seed_cache.clear();
              match sync_res {
                Ok(()) => Ok(grant),
                Err(err) => {
                  t_mesh.remove_shard_owner(shard_id).await;
                  if t_client.revoke(grant).await.is_err()
                    && !t_stop.hit()
                    && t_client.revoke(grant).await.is_err()
                  {
                    t_mgr.remove_held_if_revoked(grant.shard, grant.epoch);
                  }
                  Err(AcquireErr::from_srv_err(shard_id, err))
                }
              }
            }
          }
          Err(err) => {
            if had_stale && t_seeds.is_empty() {
              t_mesh.topo.remove_shard_grant(sid, spi_node).await;
            }
            Err(err)
          }
        };
        guard.finish(out).await;
      }) && let Some(waiters) = ctx.inflight_acq.remove(&shard_id)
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

async fn drain_pending_lease_msgs<L: LeaseSpi + Clone + 'static>(
  ctx: &mut LeaseCtrlCtx<'_, L>,
  ctrl_rx: &MAsyncRx<mpmc::Ring<CoreLeaseCmd>>,
  done_rx: &MAsyncRx<mpmc::Ring<AcqDoneMsg>>,
) {
  while let Ok(msg) = done_rx.try_recv() {
    handle_acq_done(ctx, msg).await;
  }
  while let Ok(cmd) = ctrl_rx.try_recv() {
    exec_lease_ctrl_cmd(ctx, cmd).await;
  }
}

pub fn spawn_lease_renew_loop<L: LeaseSpi + Clone + 'static>(
  args: LeaseRenewArgs<L>,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let LeaseRenewArgs {
    core_idx,
    spi_node,
    mesh,
    mgr,
    mut grant_li,
    mut lease_client,
    renew_seed_li,
  } = args;
  let ctrl_rx = mesh.ctrl_rx_li[core_idx].clone();
  let orphan_h = if core_idx == 0 {
    Some(spawn_orphan_takeover_watcher(spi_node, mesh.clone(), stop)?)
  } else {
    None
  };
  let (renew_stop, renew_mesh) = (stop.clone(), mesh);
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let (renew_step, mut seed_cache) = (
      Duration::from_millis((DEFAULT_LEASE_TTL_MS / 3).max(200)),
      SeedConnCache::new(),
    );
    let mut next_renew_at = (!grant_li.is_empty()).then(|| Instant::now() + renew_step);
    let (done_tx, done_rx) = mpmc::bounded_async::<AcqDoneMsg>(1024);
    let acq_sem = Rc::new(Semaphore::new(ACQ_MAX_CONCURRENCY));
    let (mut inflight_acq, mut shard_gen) = (AcqWaiterMap::new(), HashMap::<u64, u64>::new());
    let (exp_tx, exp_rx) = mpmc::bounded_async::<(u64, u64)>(256);
    let exp_h = if !renew_seed_li.is_empty() {
      let (e_stop, e_mesh, e_seeds) = (
        renew_stop.clone(),
        renew_mesh.clone(),
        renew_seed_li.clone(),
      );
      Some(
        try_spawn_local_in(BACKGROUND_GROUP, async move {
          let mut cache = SeedConnCache::new();
          while let Either::Right(Ok((sid, ep))) = select(e_stop.wait(), exp_rx.recv()).await {
            let _ = select(
              e_stop.wait(),
              sync_grant_topo(
                &mut cache,
                &e_seeds,
                core_idx,
                &e_mesh.topo,
                (sid, spi_node.0, ep),
                true,
              ),
            )
            .await;
          }
          cache.clear();
          Ok::<(), Error>(())
        })
        .map_err(|err| Error::Server(format!("failed to spawn expired shard topo sync: {err}")))?,
      )
    } else {
      None
    };
    loop {
      let do_renew = if next_renew_at.is_some_and(|dl| Instant::now() >= dl) {
        true
      } else {
        match wait_lease_event(&renew_stop, &ctrl_rx, &done_rx, next_renew_at).await {
          LeaseLoopEvent::Stop => break,
          LeaseLoopEvent::RenewDue => true,
          LeaseLoopEvent::AcqDone(msg) => {
            let mut ctx = LeaseCtrlCtx {
              core_idx,
              spi_node,
              mesh: &renew_mesh,
              mgr: &mgr,
              active_grant_li: &mut grant_li,
              lease_client: &mut lease_client,
              renew_seed_li: &renew_seed_li,
              seed_cache: &mut seed_cache,
              next_renew_at: &mut next_renew_at,
              renew_step,
              stop: &renew_stop,
              acq_sem: &acq_sem,
              done_tx: &done_tx,
              inflight_acq: &mut inflight_acq,
              shard_gen: &mut shard_gen,
            };
            handle_acq_done(&mut ctx, msg).await;
            false
          }
          LeaseLoopEvent::Ctrl(cmd) => {
            let mut ctx = LeaseCtrlCtx {
              core_idx,
              spi_node,
              mesh: &renew_mesh,
              mgr: &mgr,
              active_grant_li: &mut grant_li,
              lease_client: &mut lease_client,
              renew_seed_li: &renew_seed_li,
              seed_cache: &mut seed_cache,
              next_renew_at: &mut next_renew_at,
              renew_step,
              stop: &renew_stop,
              acq_sem: &acq_sem,
              done_tx: &done_tx,
              inflight_acq: &mut inflight_acq,
              shard_gen: &mut shard_gen,
            };
            exec_lease_ctrl_cmd(&mut ctx, cmd).await;
            false
          }
        }
      };
      if do_renew {
        {
          let mut ctx = LeaseCtrlCtx {
            core_idx,
            spi_node,
            mesh: &renew_mesh,
            mgr: &mgr,
            active_grant_li: &mut grant_li,
            lease_client: &mut lease_client,
            renew_seed_li: &renew_seed_li,
            seed_cache: &mut seed_cache,
            next_renew_at: &mut next_renew_at,
            renew_step,
            stop: &renew_stop,
            acq_sem: &acq_sem,
            done_tx: &done_tx,
            inflight_acq: &mut inflight_acq,
            shard_gen: &mut shard_gen,
          };
          drain_pending_lease_msgs(&mut ctx, &ctrl_rx, &done_rx).await;
        }
        let mut key_li: Vec<(u64, u64)> = grant_li
          .keys()
          .map(|&sid| {
            let exp = mgr.lease(ShardId::new(sid)).map_or(0, |l| l.expire_ms);
            (exp, sid)
          })
          .collect();
        key_li.sort_unstable();
        let (mut had_transient_err, mut consec_no_quorum) = (false, 0_u8);
        for (_, sid) in key_li {
          {
            let mut ctx = LeaseCtrlCtx {
              core_idx,
              spi_node,
              mesh: &renew_mesh,
              mgr: &mgr,
              active_grant_li: &mut grant_li,
              lease_client: &mut lease_client,
              renew_seed_li: &renew_seed_li,
              seed_cache: &mut seed_cache,
              next_renew_at: &mut next_renew_at,
              renew_step,
              stop: &renew_stop,
              acq_sem: &acq_sem,
              done_tx: &done_tx,
              inflight_acq: &mut inflight_acq,
              shard_gen: &mut shard_gen,
            };
            drain_pending_lease_msgs(&mut ctx, &ctrl_rx, &done_rx).await;
          }
          if renew_stop.hit() {
            break;
          }
          let Some(cur) = grant_li.get(&sid).copied() else {
            continue;
          };
          let mut renew_client = lease_client.clone();
          let mut renew_fut = pin!(renew_client.renew(cur));
          let renew_opt = loop {
            match select(
              &mut renew_fut,
              wait_lease_event(&renew_stop, &ctrl_rx, &done_rx, None),
            )
            .await
            {
              Either::Left(res) => break Some(res),
              Either::Right(LeaseLoopEvent::Stop) => break None,
              Either::Right(LeaseLoopEvent::AcqDone(msg)) => {
                let mut ctx = LeaseCtrlCtx {
                  core_idx,
                  spi_node,
                  mesh: &renew_mesh,
                  mgr: &mgr,
                  active_grant_li: &mut grant_li,
                  lease_client: &mut lease_client,
                  renew_seed_li: &renew_seed_li,
                  seed_cache: &mut seed_cache,
                  next_renew_at: &mut next_renew_at,
                  renew_step,
                  stop: &renew_stop,
                  acq_sem: &acq_sem,
                  done_tx: &done_tx,
                  inflight_acq: &mut inflight_acq,
                  shard_gen: &mut shard_gen,
                };
                handle_acq_done(&mut ctx, msg).await;
              }
              Either::Right(LeaseLoopEvent::Ctrl(cmd)) => {
                let mut ctx = LeaseCtrlCtx {
                  core_idx,
                  spi_node,
                  mesh: &renew_mesh,
                  mgr: &mgr,
                  active_grant_li: &mut grant_li,
                  lease_client: &mut lease_client,
                  renew_seed_li: &renew_seed_li,
                  seed_cache: &mut seed_cache,
                  next_renew_at: &mut next_renew_at,
                  renew_step,
                  stop: &renew_stop,
                  acq_sem: &acq_sem,
                  done_tx: &done_tx,
                  inflight_acq: &mut inflight_acq,
                  shard_gen: &mut shard_gen,
                };
                exec_lease_ctrl_cmd(&mut ctx, cmd).await;
              }
              Either::Right(LeaseLoopEvent::RenewDue) => {}
            }
            if renew_stop.hit() {
              break None;
            }
          };
          let Some(renew_res) = renew_opt else {
            break;
          };
          if !grant_li.get(&sid).is_some_and(|g| g.epoch == cur.epoch) {
            continue;
          }
          match renew_res {
            Ok(next) => {
              consec_no_quorum = 0;
              if renew_seed_li.is_empty() {
                renew_mesh
                  .topo
                  .upsert_shard_grant(next.shard, next.owner, next.epoch)
                  .await;
              }
              grant_li.insert(sid, next);
            }
            Err(ref err) if is_terminal_lease_err(err) => {
              consec_no_quorum = 0;
              let g = shard_gen.entry(sid).or_insert(0);
              *g = g.saturating_add(1);
              grant_li.remove(&sid);
              mgr.remove_held_if_revoked(ShardId::new(sid), cur.epoch);
              renew_mesh.remove_shard_owner(sid).await;
              renew_mesh
                .topo
                .remove_shard_grant(ShardId::new(sid), spi_node)
                .await;
              if !renew_seed_li.is_empty() {
                let _ = exp_tx.try_send((sid, cur.epoch.0));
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
        if renew_stop.hit() {
          break;
        }
        let next_step = if had_transient_err {
          renew_step.min(Duration::from_millis(250))
        } else {
          renew_step
        };
        next_renew_at = (!grant_li.is_empty()).then(|| Instant::now() + next_step);
      }
    }
    acq_sem.close();
    for (shard_id, waiters) in inflight_acq.drain() {
      let err = Err(AcquireErr::Unavailable {
        shard_id,
        detail: String::from("shard lease loop stopped"),
      });
      for tx in waiters {
        let _ = tx.try_send(err.clone());
      }
    }
    seed_cache.clear();
    if let Some(h) = exp_h {
      let _ = h.await;
    }
    if let Some(h) = orphan_h {
      let _ = h.await;
    }
    while let Ok(cmd) = ctrl_rx.try_recv() {
      drop(cmd);
    }
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn shard lease renew loop: {err}")))
}
