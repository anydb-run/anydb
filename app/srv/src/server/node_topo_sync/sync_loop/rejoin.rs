//! Debounced automatic rejoin after witness majority rejects heartbeats as stale/down (`SR1_03`).

#[cfg(feature = "role-kv")]
use core::{cell::Cell, time::Duration};
#[cfg(feature = "role-kv")]
use std::{net::SocketAddr, rc::Rc, time::Instant};

#[cfg(feature = "role-kv")]
use anydb_cluster_topo::TopoSnapshot;
#[cfg(feature = "role-kv")]
use anydb_kv_rpc::{KvLocalStore, KvRpcClient};
#[cfg(feature = "role-kv")]
use anydb_net::Shutdown;
#[cfg(feature = "role-kv")]
use anydb_spi_cluster::{MemberState, NodeRoleMask};
#[cfg(feature = "role-kv")]
use anydb_spi_type::{Locality, NodeEndpointSet, NodeId};
#[cfg(feature = "role-kv")]
use hio::PlatDriver;
#[cfg(feature = "role-kv")]
use hio_ctrl::{BackoffState, ExpBackoff};
#[cfg(feature = "role-kv")]
use hio_rpc::RpcConn;

#[cfg(feature = "role-kv")]
use super::super::{
  SeedConnCache, allocate_incarnation_from_seeds_with_mtls, announce_to_seeds_with_mtls,
  fetch_snapshot_from_seeds_with_mtls, heartbeat::HeartbeatSummary,
};
#[cfg(feature = "role-kv")]
use super::self_incarnation_from_snap;
#[cfg(feature = "role-kv")]
use crate::server::node_topo::{MemberUpdate, NodeTopoCoord, TopoAnnounceReq};

#[cfg(feature = "role-kv")]
const REJOIN_DEBOUNCE_HITS: u32 = 2;
#[cfg(feature = "role-kv")]
const REJOIN_BASE_BACKOFF: Duration = Duration::from_millis(500);
#[cfg(feature = "role-kv")]
const REJOIN_MAX_BACKOFF: Duration = Duration::from_secs(10);

#[cfg(feature = "role-kv")]
#[derive(Clone)]
struct SelfRejoinProfile {
  incarnation: u64,
  locality: Locality,
  endpoint_li: NodeEndpointSet,
  roles: NodeRoleMask,
}

#[cfg(feature = "role-kv")]
pub(super) struct RejoinGate {
  consec_stale: u32,
  backoff: BackoffState,
  next_attempt_at: Option<Instant>,
}

#[cfg(feature = "role-kv")]
impl RejoinGate {
  fn new() -> Self {
    Self {
      consec_stale: 0,
      backoff: ExpBackoff::from_duration(REJOIN_BASE_BACKOFF, REJOIN_MAX_BACKOFF).state(),
      next_attempt_at: None,
    }
  }

  fn record_heartbeat(&mut self, summary: HeartbeatSummary, now: Instant) -> bool {
    if summary.should_rejoin() {
      self.consec_stale = self.consec_stale.saturating_add(1);
      if self.consec_stale >= REJOIN_DEBOUNCE_HITS {
        return self.next_attempt_at.is_none_or(|at| now >= at);
      }
      return false;
    }
    if summary.ok_cnt > 0 {
      self.reset();
    } else {
      self.consec_stale = 0;
    }
    false
  }

  fn can_retry(&self, now: Instant) -> bool {
    self.next_attempt_at.is_none_or(|at| now >= at)
  }

  fn record_attempt_failed(&mut self, now: Instant) {
    self.consec_stale = 0;
    self.next_attempt_at = Some(now + self.backoff.next_delay());
  }

  fn reset(&mut self) {
    self.consec_stale = 0;
    self.backoff.reset();
    self.next_attempt_at = None;
  }
}

/// Tracks last active member identity and debounced auto-rejoin state for the heartbeat loop.
pub(super) struct RejoinState {
  #[cfg(feature = "role-kv")]
  profile: Option<SelfRejoinProfile>,
  #[cfg(feature = "role-kv")]
  self_draining: bool,
  #[cfg(feature = "role-kv")]
  needs_activate: bool,
  #[cfg(feature = "role-kv")]
  gate: RejoinGate,
}

impl RejoinState {
  pub(super) fn new() -> Self {
    Self {
      #[cfg(feature = "role-kv")]
      profile: None,
      #[cfg(feature = "role-kv")]
      self_draining: false,
      #[cfg(feature = "role-kv")]
      needs_activate: false,
      #[cfg(feature = "role-kv")]
      gate: RejoinGate::new(),
    }
  }

  #[cfg(feature = "role-kv")]
  pub(super) fn observe_snapshot(&mut self, snap: &TopoSnapshot, self_node: NodeId) {
    let Some(member) = snap.member_li.iter().find(|m| m.id == self_node) else {
      return;
    };
    match member.state {
      MemberState::Active => {
        self.self_draining = false;
        self.needs_activate = false;
        if member.ready_roles == member.roles && member.roles.raw() != 0 {
          self.profile = Some(SelfRejoinProfile {
            incarnation: member.incarnation,
            locality: member.locality,
            endpoint_li: member.endpoint_li.clone(),
            roles: member.roles,
          });
        }
      }
      MemberState::Draining => {
        self.self_draining = true;
        self.needs_activate = false;
        self.gate.reset();
      }
      MemberState::Down | MemberState::Joining => {
        self.self_draining = false;
      }
    }
  }

  #[cfg(feature = "role-kv")]
  pub(super) fn heartbeat_inc(&self, cached_inc: Option<u64>) -> Option<u64> {
    if self.self_draining {
      return None;
    }
    cached_inc.or_else(|| self.profile.as_ref().map(|p| p.incarnation))
  }

  #[cfg(feature = "role-kv")]
  pub(super) fn should_start_rejoin(&mut self, summary: HeartbeatSummary, now: Instant) -> bool {
    if self.self_draining || self.profile.is_none() {
      return false;
    }
    if summary.stale_or_down_cnt > 0 {
      log::debug!(
        "topo heartbeat stale/down response: targets={} ok={} transient={} stale={}",
        summary.target_cnt,
        summary.ok_cnt,
        summary.transient_cnt,
        summary.stale_or_down_cnt
      );
    }
    self.gate.record_heartbeat(summary, now)
  }

  #[cfg(feature = "role-kv")]
  pub(super) fn should_retry_activate(&self, now: Instant) -> bool {
    !self.self_draining && self.needs_activate && self.profile.is_some() && self.gate.can_retry(now)
  }

  #[cfg(feature = "role-kv")]
  fn apply_local_snapshot<S: KvLocalStore + 'static, C: RpcConn + 'static>(
    ctx: &RejoinCtx<'_, S, C>,
    cache: &mut SeedConnCache,
    snap: &TopoSnapshot,
  ) {
    cache.observe_snapshot(snap);
    if let Err(err) = ctx.client.install_snapshot(snap) {
      log::warn!(
        "topo auto-rejoin install_snapshot failed for node {} ver {}: {err}",
        ctx.self_node.0,
        snap.ver.0
      );
    }
    ctx
      .self_inc_state
      .set((snap.ver.0, self_incarnation_from_snap(snap, ctx.self_node)));
  }

  #[cfg(feature = "role-kv")]
  async fn fence_old_incarnation<S: KvLocalStore + 'static, C: RpcConn + 'static>(
    ctx: &RejoinCtx<'_, S, C>,
    cache: &mut SeedConnCache,
    sc: u32,
    snap: &TopoSnapshot,
    old_inc: u64,
  ) {
    cache.observe_snapshot(snap);
    if let Err(err) = ctx.client.install_snapshot(snap) {
      log::warn!(
        "topo auto-rejoin install_snapshot failed for node {} ver {}: {err}",
        ctx.self_node.0,
        snap.ver.0
      );
    }
    ctx.self_inc_state.set((snap.ver.0, None));
    if let Some(lt) = ctx.local_topo {
      lt.merge_snapshot(sc, snap.clone()).await;
      let still_live = snap
        .member_li
        .iter()
        .any(|m| m.id == ctx.self_node && m.state != MemberState::Down);
      if !still_live && let Err(err) = lt.mark_down_member(ctx.self_node, old_inc).await {
        log::warn!(
          "topo auto-rejoin mark_down_member failed for node {} old_inc {old_inc}: {err}",
          ctx.self_node.0
        );
      }
      // Yield so the core-local lease loop handles TopoUpdate before M_TOPO_ALLOC_INC.
      hio_exec::yield_now().await;
    }
  }

  #[cfg(feature = "role-kv")]
  async fn announce_active<S: KvLocalStore + 'static, C: RpcConn + 'static>(
    &mut self,
    ctx: &RejoinCtx<'_, S, C>,
    cache: &mut SeedConnCache,
    profile: &SelfRejoinProfile,
    inc: u64,
  ) -> bool {
    let ann_req = TopoAnnounceReq {
      node_id: ctx.self_node.0,
      incarnation: inc,
      locality: profile.locality,
      endpoint_li: profile.endpoint_li.clone(),
      role_bits: profile.roles.raw(),
      ready_role_bits: profile.roles.raw(),
      active: true,
      shard_li: Vec::new(),
    };
    let (ann_sc, ann_snap) = match announce_to_seeds_with_mtls(
      ctx.seed_addr_li,
      0,
      &ann_req,
      ctx.stop,
      cache.peer_mtls.as_ref(),
      cache.endpoints.as_ref(),
    )
    .await
    {
      Ok(res) => res,
      Err(err) => {
        log::warn!(
          "topo auto-rejoin announce failed for node {} inc {inc}: {err}",
          ctx.self_node.0
        );
        self.needs_activate = true;
        self.gate.record_attempt_failed(Instant::now());
        return false;
      }
    };
    Self::apply_local_snapshot(ctx, cache, &ann_snap);
    if let Some(lt) = ctx.local_topo {
      lt.merge_snapshot(ann_sc, ann_snap).await;
    }
    if let Some(p) = self.profile.as_mut() {
      p.incarnation = inc;
    }
    self.needs_activate = false;
    self.gate.reset();
    true
  }

  #[cfg(feature = "role-kv")]
  pub(super) async fn retry_activate<S: KvLocalStore + 'static, C: RpcConn + 'static>(
    &mut self,
    ctx: &RejoinCtx<'_, S, C>,
    cache: &mut SeedConnCache,
  ) -> bool {
    let Some(profile) = self.profile.clone() else {
      return false;
    };
    let inc = profile.incarnation;
    let ok = self.announce_active(ctx, cache, &profile, inc).await;
    if ok {
      log::info!(
        "topo auto-rejoin activation completed: node={} inc={inc}",
        ctx.self_node.0
      );
    }
    ok
  }

  #[cfg(feature = "role-kv")]
  pub(super) async fn perform_rejoin<S: KvLocalStore + 'static, C: RpcConn + 'static>(
    &mut self,
    ctx: &RejoinCtx<'_, S, C>,
    cache: &mut SeedConnCache,
  ) -> bool {
    let Some(profile) = self.profile.clone() else {
      return false;
    };
    let old_inc = profile.incarnation;
    let (sc, snap) = match fetch_snapshot_from_seeds_with_mtls(
      ctx.seed_addr_li,
      0,
      cache.peer_mtls.as_ref(),
      cache.endpoints.as_ref(),
    )
    .await
    {
      Ok(res) => res,
      Err(err) => {
        log::warn!(
          "topo auto-rejoin snapshot fetch failed for node {}: {err}",
          ctx.self_node.0
        );
        self.gate.record_attempt_failed(Instant::now());
        return false;
      }
    };
    if let Some(member) = snap.member_li.iter().find(|m| m.id == ctx.self_node) {
      if member.state == MemberState::Draining {
        Self::apply_local_snapshot(ctx, cache, &snap);
        if let Some(lt) = ctx.local_topo {
          lt.merge_snapshot(sc, snap).await;
        }
        self.self_draining = true;
        self.needs_activate = false;
        self.gate.reset();
        return false;
      }
      if member.state == MemberState::Active {
        Self::apply_local_snapshot(ctx, cache, &snap);
        if let Some(lt) = ctx.local_topo {
          lt.merge_snapshot(sc, snap.clone()).await;
        }
        self.observe_snapshot(&snap, ctx.self_node);
        if member.incarnation > old_inc {
          self.gate.reset();
          return true;
        }
        self.gate.record_attempt_failed(Instant::now());
        return false;
      }
    }
    Self::fence_old_incarnation(ctx, cache, sc, &snap, old_inc).await;
    let update = MemberUpdate {
      id: ctx.self_node,
      incarnation: 0,
      locality: profile.locality,
      endpoint_li: profile.endpoint_li.clone(),
      roles: profile.roles,
      ready_roles: NodeRoleMask::EMPTY,
      active: false,
    };
    let (new_inc, alloc_sc, alloc_snap) = match allocate_incarnation_from_seeds_with_mtls(
      ctx.seed_addr_li,
      0,
      &update,
      ctx.stop,
      cache.peer_mtls.as_ref(),
      cache.endpoints.as_ref(),
    )
    .await
    {
      Ok(res) => res,
      Err(err) => {
        log::warn!(
          "topo auto-rejoin alloc_inc failed for node {}: {err}",
          ctx.self_node.0
        );
        self.gate.record_attempt_failed(Instant::now());
        return false;
      }
    };
    if new_inc <= old_inc {
      log::warn!(
        "topo auto-rejoin rejected non-monotonic incarnation: node={} old_inc={old_inc} new_inc={new_inc}",
        ctx.self_node.0
      );
      self.gate.record_attempt_failed(Instant::now());
      return false;
    }
    Self::apply_local_snapshot(ctx, cache, &alloc_snap);
    if let Some(lt) = ctx.local_topo {
      lt.merge_snapshot(alloc_sc, alloc_snap).await;
    }
    if let Some(p) = self.profile.as_mut() {
      p.incarnation = new_inc;
    }
    self.needs_activate = true;
    let ok = self.announce_active(ctx, cache, &profile, new_inc).await;
    if ok {
      log::info!(
        "topo auto-rejoin completed: node={} old_inc={old_inc} new_inc={new_inc}",
        ctx.self_node.0
      );
    }
    ok
  }
}

#[cfg(feature = "role-kv")]
pub(super) struct RejoinCtx<'a, S: KvLocalStore + 'static, C: RpcConn + 'static> {
  pub(super) client: &'a Rc<KvRpcClient<PlatDriver, S, C>>,
  pub(super) self_node: NodeId,
  pub(super) seed_addr_li: &'a [SocketAddr],
  pub(super) local_topo: Option<&'a NodeTopoCoord>,
  pub(super) self_inc_state: &'a Rc<Cell<(u64, Option<u64>)>>,
  pub(super) stop: &'a Shutdown,
}
