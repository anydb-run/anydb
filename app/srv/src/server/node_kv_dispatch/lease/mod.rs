//! Per-core shard lease renewal and non-blocking coalesced acquisition.

mod fence;
mod reopen;
mod state;
mod topo_sync;

use core::{
  cell::{Cell, OnceCell, RefCell},
  mem,
  pin::pin,
  result::Result as CoreResult,
};
use std::{
  collections::{BTreeMap, BTreeSet},
  net::SocketAddr,
  rc::Rc,
  time::Duration,
};

use anydb_cluster_topo::TopoSnapshot;
use anydb_kv_shard::{CoverageMember, CoverageRoster, ShardErr};
use anydb_net::Shutdown;
use anydb_spi_cluster::{
  DriverErr::{self, Io, NotLeader, NotRoutable, Partitioned},
  DriverResult, LeaseGrant, LeaseSpi, MemberState, NodeRoleMask,
};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_ctrl::{ExpBackoff, KeyedCooldown, splitmix64};
use hio_exec::{Either, cold_pin, select, sleep, try_now_ns, try_spawn_local_in};
use hio_sync::{Notify, Semaphore};

use self::{
  state::{LeaseLoopState, acq_unavailable, is_terminal_lease_err, reply_acq_waiters},
  topo_sync::{GrantOutbox, GrantReply, PendingGrant, fail_grant_reply, run_grant_sync},
};
use super::{
  dispatch::NodeShardMgr,
  lease_shutdown::{ShutdownLeaseCtx, shutdown_leases_and_drain},
  lease_startup::renew_schedule,
  router::spawn_orphan_takeover_watcher,
};
use crate::{
  error::{Error, Result},
  server::{
    bootstrap::ListenerHandle,
    kv_adapter::RemoteKvStore,
    kv_remote::KvClientHandle,
    node_kv::{AcquireErr, CoreLeaseCmd, KvNodeMesh},
    node_kv_dispatch::PooledReply,
    sched::BACKGROUND_GROUP,
  },
};

const ACQ_MAX_CONCURRENCY: usize = 16;
const DRAIN_MAX_CONCURRENCY: usize = 16;
const CTRL_BATCH_MAX: usize = 8;
const CTRL_SHARD_MAX: usize = 4;
const DONE_BATCH_MAX: usize = 32;
const LOOP_STOPPED: &str = "shard lease loop stopped";
const TOPO_WATCH_WAIT: Duration = Duration::from_secs(30);

/// Reason a shard lease acquisition or recovery entered cooldown backoff.
#[derive(Clone, Copy)]
pub(super) enum CooldownReason {
  LeaseActive,
  Retired,
  Unavailable,
  HeldByPeer(u64),
  StaleEpoch,
}

/// Deterministic splitmix-style jitter in `0..=span_ms` to desynchronize 64-shard bursts.
pub(super) fn shard_jitter_ms(shard: u64, core_idx: usize, attempt: u32, span_ms: u64) -> u64 {
  if span_ms == 0 {
    return 0;
  }
  let core = u64::try_from(core_idx).unwrap_or(0);
  let seed = shard ^ core.rotate_left(32) ^ u64::from(attempt);
  splitmix64(seed) % (span_ms + 1)
}

/// Computes post-retire cooldown using remaining lease TTL and per-shard jitter.
pub(super) fn retire_cooldown_delay(
  lease_ttl_ms: u64,
  rem_ms: u64,
  shard: u64,
  core_idx: usize,
  err: &DriverErr,
) -> Duration {
  let (base_ms, span_ms) = if matches!(err, DriverErr::LeaseExpired) {
    (
      (lease_ttl_ms / 50).clamp(100, 1_000).max(rem_ms),
      (lease_ttl_ms / 20).clamp(100, 1_000),
    )
  } else {
    let floor_ms = (lease_ttl_ms / 4).clamp(250, 4_000);
    let cap_ms = lease_ttl_ms.max(floor_ms);
    let base_ms = if rem_ms > 0 {
      rem_ms.clamp(floor_ms, cap_ms)
    } else {
      floor_ms
    };
    (base_ms, (base_ms / 4).clamp(50, 1_500))
  };
  Duration::from_millis(base_ms.saturating_add(shard_jitter_ms(shard, core_idx, 1, span_ms)))
}

/// Computes exponential TTL-aware cooldown delay and reason after a failed `acquire_lease_bounded` call.
pub(super) fn acq_failure_cooldown(
  lease_ttl_ms: u64,
  shard: u64,
  core_idx: usize,
  prev_attempts: u32,
  err: &AcquireErr,
) -> (Duration, CooldownReason) {
  let attempts = prev_attempts.saturating_add(1);
  let (init_ms, max_ms, max_span, min_span, reason) = match err {
    AcquireErr::LeaseActive { .. } => {
      let init = (lease_ttl_ms / 4).clamp(250, 4_000);
      (
        init,
        lease_ttl_ms.max(init),
        2_000,
        50,
        CooldownReason::LeaseActive,
      )
    }
    AcquireErr::HeldByPeer { owner, .. } => (
      (lease_ttl_ms / 15).clamp(200, 1_000),
      (lease_ttl_ms / 2).clamp(1_000, 5_000),
      1_000,
      25,
      CooldownReason::HeldByPeer(*owner),
    ),
    AcquireErr::StaleEpoch { .. } => (100, 2_000, 500, 25, CooldownReason::StaleEpoch),
    AcquireErr::Unavailable { .. } | AcquireErr::Fenced { .. } | AcquireErr::Internal { .. } => (
      (lease_ttl_ms / 15).clamp(200, 1_000),
      (lease_ttl_ms / 2).clamp(1_000, 8_000),
      1_000,
      50,
      CooldownReason::Unavailable,
    ),
  };
  let base_ms = ExpBackoff::new(
    init_ms.saturating_mul(1_000),
    max_ms.max(init_ms).saturating_mul(1_000),
    6,
  )
  .ceiling_us(attempts.saturating_sub(1))
    / 1_000;
  let span_ms = (base_ms / 4).clamp(min_span, max_span);
  let delay_ms = base_ms.saturating_add(shard_jitter_ms(shard, core_idx, attempts, span_ms));
  (Duration::from_millis(delay_ms), reason)
}

/// Builds the immediate rejection returned while a shard is in recovery cooldown.
pub(super) fn cooldown_acquire_err(
  shard: u64,
  reason: CooldownReason,
  rem_ms: u128,
  on_demand: bool,
) -> AcquireErr {
  match reason {
    CooldownReason::LeaseActive | CooldownReason::Retired => {
      let detail = format!("active lease not expired; recovery cooldown {rem_ms}ms remaining");
      if on_demand {
        AcquireErr::LeaseActive {
          shard_id: shard,
          detail,
        }
      } else {
        acq_unavailable(shard, &detail)
      }
    }
    CooldownReason::HeldByPeer(owner) => AcquireErr::HeldByPeer {
      shard_id: shard,
      owner,
      detail: format!("recovery cooldown {rem_ms}ms remaining"),
    },
    CooldownReason::StaleEpoch => AcquireErr::StaleEpoch {
      shard_id: shard,
      detail: format!("recovery cooldown {rem_ms}ms remaining"),
    },
    CooldownReason::Unavailable => {
      acq_unavailable(shard, &format!("recovery cooldown {rem_ms}ms remaining"))
    }
  }
}

/// Computes exponential backoff with per-shard jitter for deferred recovery spawn retries.
pub(super) fn recovery_retry_delay(
  renew_step: Duration,
  shard: u64,
  core_idx: usize,
  attempts: u32,
) -> Duration {
  let max_ms = u64::try_from(renew_step.as_millis())
    .unwrap_or(1_000)
    .clamp(250, 5_000);
  let base_ms = ExpBackoff::new(100_000, max_ms.saturating_mul(1_000), 5)
    .ceiling_us(attempts.saturating_sub(1))
    / 1_000;
  let span_ms = (base_ms / 4).max(25);
  Duration::from_millis(base_ms.saturating_add(shard_jitter_ms(shard, core_idx, attempts, span_ms)))
}

/// Wraps a `LeaseSpi` client to record `DriverErr::LeaseActive` without spinning to deadline.
pub(super) struct AcquireLeaseClient<L> {
  pub(super) inner: L,
  pub(super) lease_active_seen: Rc<Cell<bool>>,
}

impl<L: LeaseSpi> LeaseSpi for AcquireLeaseClient<L> {
  async fn acquire(&mut self, shard: ShardId) -> DriverResult<LeaseGrant> {
    let res = self.inner.acquire(shard).await;
    if matches!(res, Err(DriverErr::LeaseActive)) {
      self.lease_active_seen.set(true);
    }
    res
  }

  async fn renew(&mut self, grant: LeaseGrant) -> DriverResult<LeaseGrant> {
    self.inner.renew(grant).await
  }

  async fn revoke(&mut self, grant: LeaseGrant) -> DriverResult<()> {
    self.inner.revoke(grant).await
  }

  async fn verify(&self, grant: LeaseGrant) -> DriverResult<LeaseGrant> {
    self.inner.verify(grant).await
  }
}

#[derive(Default)]
pub(super) struct RosterRefreshState {
  grants: Vec<(u64, LeaseGrant)>,
  last_members: Vec<CoverageMember>,
  rerun: bool,
  running: bool,
}

struct RosterRefreshGuard {
  state: Rc<RefCell<RosterRefreshState>>,
}

impl Drop for RosterRefreshGuard {
  fn drop(&mut self) {
    self.state.borrow_mut().running = false;
  }
}

pub(super) struct RosterRefreshCtx<'a> {
  pub(super) roster_refresh: &'a Rc<RefCell<RosterRefreshState>>,
  pub(super) grant_li: Vec<(u64, LeaseGrant)>,
  pub(super) core_idx: usize,
  pub(super) spi_node: NodeId,
  pub(super) mesh: KvNodeMesh,
  pub(super) mgr: NodeShardMgr,
  pub(super) stop: Shutdown,
}

pub(super) fn spawn_roster_refresh(ctx: RosterRefreshCtx<'_>) {
  let RosterRefreshCtx {
    roster_refresh,
    grant_li,
    core_idx,
    spi_node,
    mesh,
    mgr,
    stop,
  } = ctx;
  {
    let mut st = roster_refresh.borrow_mut();
    st.grants = grant_li;
    st.rerun = true;
    if st.running {
      return;
    }
    st.running = true;
  }
  let guard = RosterRefreshGuard {
    state: Rc::clone(roster_refresh),
  };
  let task_state = Rc::clone(roster_refresh);
  if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
    let _guard = guard;
    while !stop.hit() {
      let (grant_li, prev_members) = {
        let mut st = task_state.borrow_mut();
        if !st.rerun {
          break;
        }
        st.rerun = false;
        (st.grants.clone(), st.last_members.clone())
      };
      if grant_li.is_empty() {
        continue;
      }
      let snap_res = match select(stop.wait(), mesh.topo.build_snapshot()).await {
        Either::Left(()) => break,
        Either::Right(res) => res,
      };
      let Ok((_, _, snap)) = snap_res else {
        continue;
      };
      let member_li = build_roster_members(spi_node, &snap);
      let members_changed = member_li != prev_members;
      let mut all_ok = true;
      for (shard, grant) in grant_li {
        if stop.hit() {
          all_ok = false;
          break;
        }
        let sid = ShardId::new(shard);
        if !mgr.lease(sid).is_some_and(|l| l.epoch == grant.epoch) {
          continue;
        }
        let active_installed = matches!(mgr.active_coverage(sid, grant.epoch), Ok(Some(_)));
        if !members_changed && active_installed {
          continue;
        }
        if let Err(err) =
          install_shard_coverage_roster(&mgr, sid, grant.epoch, member_li.clone()).await
        {
          all_ok = false;
          log::warn!("shard {shard} core {core_idx} coverage roster refresh failed: {err}");
        }
      }
      if all_ok {
        task_state.borrow_mut().last_members = member_li;
      }
    }
    Ok::<(), Error>(())
  }) {
    log::warn!("core {core_idx} failed to spawn coverage roster refresh task: {err}");
  }
}

/// Builds the reader coverage roster members for `spi_node` from the current topology snapshot.
#[doc(hidden)]
pub fn build_roster_members(spi_node: NodeId, snap: &TopoSnapshot) -> Vec<CoverageMember> {
  let mut set = BTreeSet::new();
  set.insert(CoverageMember {
    node_id: spi_node,
    core_id: 0,
    keyspace_id: 0,
  });
  let reader_roles = NodeRoleMask::DATA.union(NodeRoleMask::QUERY);
  for member in &snap.member_li {
    if matches!(member.state, MemberState::Down) {
      continue;
    }
    let member_roles = member.roles.union(member.ready_roles);
    if !member_roles.intersect(reader_roles).is_empty() {
      set.insert(CoverageMember {
        node_id: member.id,
        core_id: 0,
        keyspace_id: 0,
      });
    }
  }
  set.into_iter().collect()
}

/// Installs or advances the authoritative shard coverage roster for one held lease epoch.
#[doc(hidden)]
pub async fn install_shard_coverage_roster(
  mgr: &NodeShardMgr,
  shard: ShardId,
  epoch: Epoch,
  member_li: Vec<CoverageMember>,
) -> CoreResult<(), ShardErr> {
  let base_ver = match mgr.active_coverage(shard, epoch)? {
    Some((coverage_ver, _)) => coverage_ver,
    None => mgr
      .inherited_coverage(shard, epoch)?
      .map_or(0, |(coverage_ver, _)| coverage_ver),
  };
  let coverage_ver = base_ver.saturating_add(1).max(1);
  mgr
    .set_coverage_roster(
      shard,
      epoch,
      CoverageRoster {
        coverage_ver,
        member_li,
      },
    )
    .await
}

/// Wakes the lease loop through `wake_tx` whenever the shared topology advances.
async fn run_topo_roster_watcher(
  mesh: KvNodeMesh,
  wake_tx: MAsyncTx<mpmc::Ring<()>>,
  stop: Shutdown,
) {
  let mut last_ver = 0_u64;
  loop {
    if stop.hit() {
      break;
    }
    if matches!(
      select(
        stop.wait(),
        mesh.topo.wait_for_update(last_ver, TOPO_WATCH_WAIT)
      )
      .await,
      Either::Left(())
    ) {
      break;
    }
    let Ok((_, snap)) = mesh.topo.snapshot().await else {
      break;
    };
    if snap.ver.0 <= last_ver {
      continue;
    }
    last_ver = snap.ver.0;
    if let Err(err) = wake_tx.try_send(())
      && err.is_closed()
    {
      break;
    }
  }
}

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

type DoneTx = MAsyncTx<mpmc::Ring<LoopDoneMsg>>;
type DoneRx = MAsyncRx<mpmc::Ring<LoopDoneMsg>>;
type CtrlRx = MAsyncRx<mpmc::Ring<CoreLeaseCmd>>;
type TopoWakeRx = MAsyncRx<mpmc::Ring<()>>;
type AcqRes = CoreResult<LeaseGrant, AcquireErr>;
type AcqEpochRes = CoreResult<u64, AcquireErr>;
type DrainRes = DriverResult<()>;
type AcqWaiter = PooledReply<AcqEpochRes>;

/// Completion of one background shard task as `(shard, spawn generation, result)`.
enum LoopDoneMsg {
  Acq(u64, u64, AcqRes),
  Drain(u64, u64, DrainRes),
}

/// In-flight revoke: the drained epoch, optional successor redirect target, and caller reply channel.
type DrainInflight = (Epoch, Option<Option<u64>>, GrantReply);

enum LeaseLoopEvent {
  Stop,
  Ctrl(CoreLeaseCmd),
  Done(LoopDoneMsg),
  RenewDue,
  TopoUpdate,
}

/// Waits for a loop event, an optional renewal deadline, or shutdown.
async fn wait_lease_event(
  stop: &Shutdown,
  ctrl_rx: &CtrlRx,
  done_rx: &DoneRx,
  topo_rx: &TopoWakeRx,
  due_at: Option<u64>,
  ctrl_open: bool,
) -> LeaseLoopEvent {
  let msg = async {
    if !ctrl_open {
      return match select(done_rx.recv(), topo_rx.recv()).await {
        Either::Left(Ok(msg)) => LeaseLoopEvent::Done(msg),
        Either::Right(Ok(())) => LeaseLoopEvent::TopoUpdate,
        _ => LeaseLoopEvent::Stop,
      };
    }
    match select(done_rx.recv(), select(ctrl_rx.recv(), topo_rx.recv())).await {
      Either::Left(Ok(msg)) => LeaseLoopEvent::Done(msg),
      Either::Right(Either::Left(Ok(cmd))) => LeaseLoopEvent::Ctrl(cmd),
      Either::Right(Either::Right(Ok(()))) => LeaseLoopEvent::TopoUpdate,
      _ => LeaseLoopEvent::Stop,
    }
  };
  let due_at = due_at.map(|deadline_ns| {
    Duration::from_nanos(deadline_ns.saturating_sub(try_now_ns().unwrap_or(deadline_ns)))
  });
  match due_at {
    Some(dl) => match select(stop.wait(), select(msg, sleep(dl))).await {
      Either::Left(()) => LeaseLoopEvent::Stop,
      Either::Right(Either::Left(ev)) => ev,
      Either::Right(Either::Right(())) => LeaseLoopEvent::RenewDue,
    },
    None => match select(stop.wait(), msg).await {
      Either::Left(()) => LeaseLoopEvent::Stop,
      Either::Right(ev) => ev,
    },
  }
}

pub fn spawn_lease_renew_loop<L: LeaseSpi + Clone + 'static>(
  args: LeaseRenewArgs<L>,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let (core_idx, spi_node) = (args.core_idx, args.spi_node);
  let ctrl_rx = args.mesh.ctrl_rx_li[core_idx].clone();
  let mesh = args.mesh.clone();
  let orphan_h = (core_idx == 0)
    .then(|| spawn_orphan_takeover_watcher(spi_node, mesh, stop))
    .transpose()?;
  let (kv_done_tx, kv_done_rx) = mpmc::null_async();
  args.mesh.witness().register_kv_lease_loop(kv_done_rx);
  let renew_stop = stop.clone();
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      let (renew_step, ideal_remaining_ms) = renew_schedule(args.lease_ttl_ms);
      args.mesh.topo.set_renew_step(renew_step).await;
      let (done_tx, done_rx) = mpmc::bounded_async::<LoopDoneMsg>(1024);
      let (topo_sync_tx, topo_sync_h) = if args.renew_seed_li.is_empty() {
        (None, None)
      } else {
        let (wake, rx) = mpmc::bounded_async(2);
        let tx = GrantOutbox(PendingGrant::default(), wake);
        let pending = Rc::clone(&tx.0);
        let t_stop = renew_stop.clone();
        let (t_mesh, seed_li) = (args.mesh.clone(), args.renew_seed_li.clone());
        let h = try_spawn_local_in(
          BACKGROUND_GROUP,
          cold_pin(move || async move {
            run_grant_sync(pending, rx, &seed_li, core_idx, &t_mesh, &t_stop).await;
            Ok::<(), Error>(())
          }),
        )
        .map_err(|err| Error::Server(format!("failed to spawn shard topo sync loop: {err}")))?;
        (Some(tx), Some(h))
      };

      let mut state = LeaseLoopState {
        core_idx,
        spi_node,
        mesh: args.mesh,
        mgr: args.mgr,
        active_grant_li: args.grant_li,
        lease_client: args.lease_client,
        renew_seed_li: args.renew_seed_li,
        next_renew_at: None,
        lease_ttl_ms: args.lease_ttl_ms,
        renew_step,
        ideal_remaining_ms,
        stop: renew_stop,
        acq_sem: Rc::new(Semaphore::new(ACQ_MAX_CONCURRENCY)),
        drain_sem: Rc::new(Semaphore::new(DRAIN_MAX_CONCURRENCY)),
        done_tx,
        topo_sync_tx,
        inflight_acq: BTreeMap::new(),
        inflight_drain: BTreeMap::new(),
        shard_gen: BTreeMap::new(),
        kv_store_cell: args.kv_store_cell,
        kv_store_ready: args.kv_store_ready,
        recovery_tasks: BTreeMap::new(),
        recovery_retry_li: BTreeMap::new(),
        acq_cooldown: KeyedCooldown::new(),
        roster_refresh: Rc::default(),
        pending_reopen: BTreeSet::new(),
        self_incarnation: None,
      };
      state.next_renew_at = state.compute_next_renew_at(false);
      for shard in state.active_grant_li.keys().copied().collect::<Vec<u64>>() {
        state.spawn_shard_recovery(shard);
      }
      state.fence_grants_if_self_fenced().await;
      state.refresh_rosters_if_topo_changed().await;
      let (topo_wake_tx, topo_wake_rx) = mpmc::bounded_async::<()>(1);
      let watch_tx = topo_wake_tx.clone();
      let (watch_mesh, watch_stop) = (state.mesh.clone(), state.stop.clone());
      let topo_watch_h = try_spawn_local_in(
        BACKGROUND_GROUP,
        cold_pin(move || async move {
          run_topo_roster_watcher(watch_mesh, watch_tx, watch_stop).await;
          Ok::<(), Error>(())
        }),
      )
      .map_err(|err| Error::Server(format!("failed to spawn shard topo roster watcher: {err}")))?;

      loop {
        let renew_due = state
          .next_renew_at
          .is_some_and(|dl| try_now_ns().is_ok_and(|now_ns| now_ns >= dl));
        if !renew_due {
          let ev = wait_lease_event(
            &state.stop,
            &ctrl_rx,
            &done_rx,
            &topo_wake_rx,
            state.next_renew_at,
            true,
          );
          match ev.await {
            LeaseLoopEvent::Stop => break,
            LeaseLoopEvent::RenewDue => {
              state.refresh_rosters_if_topo_changed().await;
            }
            LeaseLoopEvent::TopoUpdate => {
              state.fence_grants_if_self_fenced().await;
              state.refresh_rosters_if_topo_changed().await;
              continue;
            }
            LeaseLoopEvent::Done(msg) => {
              state.handle_done_msg(msg).await;
              continue;
            }
            LeaseLoopEvent::Ctrl(cmd) => {
              state.exec_ctrl_cmd(cmd).await;
              continue;
            }
          }
        }
        state.drain_msgs(&ctrl_rx, &done_rx, CTRL_BATCH_MAX).await;
        state.retry_shard_recovery();
        let mut key_li: Vec<(u64, u64)> = Vec::with_capacity(state.active_grant_li.len());
        for &shard in state.active_grant_li.keys() {
          if state.inflight_drain.contains_key(&shard) {
            continue;
          }
          let lease = state.mgr.lease(ShardId::new(shard));
          key_li.push((lease.map_or(0, |l| l.expire_ms), shard));
        }
        key_li.sort_unstable();
        let (mut had_transient_err, mut consec_no_quorum) = (false, 0_u8);
        for (_, shard) in key_li {
          state.drain_msgs(&ctrl_rx, &done_rx, CTRL_SHARD_MAX).await;
          if state.stop.hit() {
            break;
          }
          if state.inflight_drain.contains_key(&shard) {
            continue;
          }
          let Some(&cur) = state.active_grant_li.get(&shard) else {
            continue;
          };
          let sid = ShardId::new(shard);
          // Renewal doubles as the fallback wakeup for a shard stuck behind an uncertain floor.
          if state.mgr.shard_needs_fenced_reopen(sid) {
            state.request_fenced_reopen(shard).await;
            continue;
          }
          let mut renew_client = state.lease_client.clone();
          let mut renew_fut = pin!(renew_client.renew(cur));
          let mut ctrl_cnt = 0_usize;
          let renew_opt = loop {
            let ctrl_open = ctrl_cnt < CTRL_BATCH_MAX;
            let renew_ev = wait_lease_event(
              &state.stop,
              &ctrl_rx,
              &done_rx,
              &topo_wake_rx,
              None,
              ctrl_open,
            );
            match select(&mut renew_fut, renew_ev).await {
              Either::Left(res) => break Some(res),
              Either::Right(LeaseLoopEvent::Stop) => break None,
              Either::Right(LeaseLoopEvent::Done(msg)) => state.handle_done_msg(msg).await,
              Either::Right(LeaseLoopEvent::Ctrl(cmd)) => {
                ctrl_cnt += 1;
                state.exec_ctrl_cmd(cmd).await;
              }
              Either::Right(LeaseLoopEvent::RenewDue) => {}
              Either::Right(LeaseLoopEvent::TopoUpdate) => {
                state.fence_grants_if_self_fenced().await;
                state.refresh_rosters_if_topo_changed().await;
              }
            }
            if state.stop.hit() {
              break None;
            }
          };
          let Some(renew_res) = renew_opt else { break };
          let held = state.active_grant_li.get(&shard);
          if state.inflight_drain.contains_key(&shard) || held.is_none_or(|g| g.epoch != cur.epoch)
          {
            continue;
          }
          match renew_res {
            Ok(next) => {
              consec_no_quorum = 0;
              if state.renew_seed_li.is_empty() {
                let topo = &state.mesh.topo;
                topo
                  .upsert_shard_grant(next.shard, next.owner, next.epoch)
                  .await;
              }
              state.active_grant_li.insert(shard, next);
              if next.epoch != cur.epoch {
                state.notify_commit_wake();
              }
            }
            Err(ref err) if is_terminal_lease_err(err) => {
              consec_no_quorum = 0;
              state.retire_local_grant(shard, cur, err).await;
            }
            Err(DriverErr::NoQuorum) => {
              had_transient_err = true;
              consec_no_quorum = consec_no_quorum.saturating_add(1);
              if consec_no_quorum >= 2 {
                break;
              }
            }
            Err(err @ (NotLeader { .. } | Partitioned(_) | NotRoutable(_) | Io(_))) => {
              had_transient_err = true;
              log::debug!("shard {sid} core {core_idx} transient lease renew error: {err}");
            }
            Err(err) => {
              log::warn!("shard {sid} core {core_idx} unexpected lease renew error: {err}")
            }
          }
        }
        if state.stop.hit() {
          break;
        }
        state.next_renew_at = state.compute_next_renew_at(had_transient_err);
        state.retry_shard_recovery();
      }
      state.acq_sem.close();
      state.drain_sem.close();
      for (shard, waiters) in mem::take(&mut state.inflight_acq) {
        reply_acq_waiters(waiters, &Err(acq_unavailable(shard, LOOP_STOPPED)));
      }
      for (_, (_, _, reply)) in mem::take(&mut state.inflight_drain) {
        fail_grant_reply(Some(reply));
      }
      for (_, task) in mem::take(&mut state.recovery_tasks) {
        task.abort.abort();
        let _ = task.handle.await;
      }
      drop(state.topo_sync_tx.take());
      topo_watch_h.cancel();
      let _ = topo_watch_h.await;
      drop(topo_wake_tx);
      for h in [topo_sync_h, orphan_h].into_iter().flatten() {
        let _ = h.await;
      }
      while let Ok(cmd) = ctrl_rx.try_recv() {
        match cmd {
          CoreLeaseCmd::Acquire { shard_id, reply }
          | CoreLeaseCmd::AcquireOnDemand { shard_id, reply } => {
            let _ = reply.try_send(Err(acq_unavailable(shard_id, LOOP_STOPPED)));
          }
          CoreLeaseCmd::Drain { reply, .. } => fail_grant_reply(Some(reply)),
          CoreLeaseCmd::ReopenFenced { .. } => {}
        }
      }
      while let Ok(msg) = done_rx.try_recv() {
        if let LoopDoneMsg::Acq(shard, _, Ok(grant)) = msg {
          state.active_grant_li.insert(shard, grant);
        }
      }
      let store_snap = state.kv_store_cell.get().map(|s| match &*s.client {
        KvClientHandle::Plain(c) => c.topo_snapshot(),
        #[cfg(feature = "quic-mtls")]
        KvClientHandle::Peer(c) => c.topo_snapshot(),
      });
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
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn shard lease renew loop: {err}")))
}
