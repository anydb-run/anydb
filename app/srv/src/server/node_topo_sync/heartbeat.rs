//! Stack-allocated static-dispatch periodic topology heartbeats across witness seeds (`RV39_05`).

use core::time::Duration;
use std::{net::SocketAddr, rc::Rc};

use hio_ctrl::KeyedCooldown;
use hio_exec::{join_all, timeout, try_now_ns};
use hio_rpc::{
  CallOpts, CallPlan, MAX_PATHS, MultiPathRpcClient, PathMeta, PathState, Plane, RpcErr,
};

use super::seeds::{
  FAIL_COOLDOWN, PROBE_CONNECT_TIMEOUT, SeedConnCache, SeedRpcConn, SeedTarget, SeedTargetDialer,
  SeedTargetKey, build_or_update_mp, dial_seed_target, mp_has_live_control,
};
use crate::server::node_topo::{
  M_TOPO_HEARTBEAT, SVC_TOPO, WireHeartbeatReject, WireHeartbeatReq, WireHeartbeatResp,
};

// Keep below 750ms so 1.5s failure/debounce windows still observe >= 2 rounds
// and stay well under Witness's 4s `HEARTBEAT_TIMEOUT`.
pub(super) const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(600);
const HEARTBEAT_RPC_TIMEOUT: Duration = Duration::from_millis(1_000);
const HEARTBEAT_FAIL_COOLDOWN: Duration = Duration::from_millis(600);

/// Three-state result of one witness topology heartbeat RPC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HeartbeatOutcome {
  Ok,
  TransientErr,
  StaleOrDown,
}

/// Aggregated witness heartbeat results for one polling round.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct HeartbeatSummary {
  pub(super) target_cnt: usize,
  pub(super) ok_cnt: usize,
  pub(super) transient_cnt: usize,
  pub(super) stale_or_down_cnt: usize,
}

impl HeartbeatSummary {
  pub(super) fn record(&mut self, outcome: HeartbeatOutcome) {
    match outcome {
      HeartbeatOutcome::Ok => self.ok_cnt = self.ok_cnt.saturating_add(1),
      HeartbeatOutcome::TransientErr => self.transient_cnt = self.transient_cnt.saturating_add(1),
      HeartbeatOutcome::StaleOrDown => {
        self.stale_or_down_cnt = self.stale_or_down_cnt.saturating_add(1);
      }
    }
  }

  /// Returns `true` when a majority of configured seed targets rejected this node as stale/down.
  #[cfg(feature = "role-kv")]
  pub(super) const fn should_rejoin(self) -> bool {
    if self.target_cnt == 0 || self.stale_or_down_cnt == 0 {
      return false;
    }
    let quorum = self.target_cnt / 2 + 1;
    self.stale_or_down_cnt >= quorum
  }
}

pub(super) const fn classify_heartbeat_resp(resp: WireHeartbeatResp) -> HeartbeatOutcome {
  if resp.ok {
    HeartbeatOutcome::Ok
  } else {
    match resp.reason {
      WireHeartbeatReject::StaleOrDownMember => HeartbeatOutcome::StaleOrDown,
      WireHeartbeatReject::None | WireHeartbeatReject::WitnessFenced => {
        HeartbeatOutcome::TransientErr
      }
    }
  }
}

struct HbTask {
  target: SeedTarget,
  existing: Option<Rc<MultiPathRpcClient<SeedRpcConn>>>,
  dial_targets: Vec<(PathMeta, SeedTargetDialer)>,
}

struct HbOut {
  key: SeedTargetKey,
  mp: Option<Rc<MultiPathRpcClient<SeedRpcConn>>>,
  failed_addrs: Vec<SocketAddr>,
  succeeded_addrs: Vec<SocketAddr>,
  outcome: HeartbeatOutcome,
}

async fn send_one_target_heartbeat(task: HbTask, node_id: u64, inc: u64) -> HbOut {
  let HbTask {
    target,
    existing,
    dial_targets,
  } = task;
  let mut failed_addrs = Vec::new();
  let mut succeeded_addrs = Vec::new();
  let mp_opt = if dial_targets.is_empty() {
    existing
  } else {
    let has_live = existing.as_ref().is_some_and(|mp| mp_has_live_control(mp));
    let dial_timeout = if has_live {
      HEARTBEAT_RPC_TIMEOUT.min(PROBE_CONNECT_TIMEOUT)
    } else {
      HEARTBEAT_RPC_TIMEOUT
    };
    let outcomes = join_all(dial_targets.into_iter().map(|(meta, dialer)| async move {
      let res = dial_seed_target(dialer, meta, dial_timeout).await;
      (meta.addr, res)
    }))
    .await;
    let mut fresh_conns = Vec::new();
    for (addr, res) in outcomes {
      match res {
        Ok(conn) => fresh_conns.push((addr, conn)),
        Err(_) => failed_addrs.push(addr),
      }
    }
    build_or_update_mp(existing, &target.metas, &fresh_conns)
  };
  let Some(mp) = mp_opt else {
    return HbOut {
      key: target.key,
      mp: None,
      failed_addrs,
      succeeded_addrs,
      outcome: HeartbeatOutcome::TransientErr,
    };
  };
  let mut attempted_addrs: Vec<SocketAddr> = Vec::new();
  for v in mp.slot_views(Plane::Control) {
    if v.state != PathState::CircuitOpen {
      attempted_addrs.push(v.meta.addr);
    }
  }
  let healthy_cnt = attempted_addrs.len().max(1);
  let total_timeout = HEARTBEAT_RPC_TIMEOUT.saturating_mul(healthy_cnt.min(MAX_PATHS) as u32);
  let outer_timeout = total_timeout.saturating_add(Duration::from_millis(50));
  let req = WireHeartbeatReq {
    node_id,
    incarnation: inc,
  };
  let outcome = match timeout(
    outer_timeout,
    mp.unary_with_plan::<WireHeartbeatReq, WireHeartbeatResp>(
      CallPlan::new(Plane::Control),
      SVC_TOPO,
      M_TOPO_HEARTBEAT,
      &req,
      CallOpts::default().with_timeout(total_timeout),
    ),
  )
  .await
  {
    Ok(Ok(resp)) => {
      for v in mp.slot_views(Plane::Control) {
        if v.state != PathState::CircuitOpen {
          succeeded_addrs.push(v.meta.addr);
        }
      }
      classify_heartbeat_resp(resp)
    }
    Ok(Err(RpcErr::Status { .. } | RpcErr::Codec(_))) => HeartbeatOutcome::TransientErr,
    Ok(Err(_)) | Err(_) => {
      for v in mp.slot_views(Plane::Control) {
        if v.state == PathState::CircuitOpen {
          let _ = mp.remove_path(v.meta.addr);
          if !failed_addrs.contains(&v.meta.addr) {
            failed_addrs.push(v.meta.addr);
          }
        }
      }
      for addr in attempted_addrs {
        let _ = mp.remove_path(addr);
        if !failed_addrs.contains(&addr) {
          failed_addrs.push(addr);
        }
      }
      HeartbeatOutcome::TransientErr
    }
  };
  let keep_mp = mp_has_live_control(&mp).then_some(mp);
  HbOut {
    key: target.key,
    mp: keep_mp,
    failed_addrs,
    succeeded_addrs,
    outcome,
  }
}

pub(super) async fn send_heartbeats_to_seeds(
  cache: &mut SeedConnCache,
  backoff_map: &mut KeyedCooldown<SeedTargetKey>,
  core_idx: usize,
  seed_addr_li: &[SocketAddr],
  node_id: u64,
  inc: u64,
) -> HeartbeatSummary {
  let targets = cache.resolve_seed_targets(seed_addr_li);
  let mut summary = HeartbeatSummary {
    target_cnt: targets.len(),
    ..HeartbeatSummary::default()
  };
  let now_ns = try_now_ns().unwrap_or_default();
  let mut idx = 0_usize;
  while idx < targets.len() {
    let mut batch: [Option<HbTask>; 4] = [None, None, None, None];
    let mut count = 0_usize;
    while idx < targets.len() && count < 4 {
      let target = targets[idx].clone();
      idx += 1;
      if backoff_map.is_active(&target.key, now_ns) {
        summary.record(HeartbeatOutcome::TransientErr);
        continue;
      }
      let (existing, dial_targets) = match cache.prepare_target_dial(core_idx, &target, now_ns) {
        Ok(prepared) => prepared,
        Err(err) => {
          log::warn!("topo heartbeat dial skipped: {err}");
          backoff_map.arm(target.key, HEARTBEAT_FAIL_COOLDOWN, (), now_ns);
          summary.record(HeartbeatOutcome::TransientErr);
          continue;
        }
      };
      batch[count] = Some(HbTask {
        target,
        existing,
        dial_targets,
      });
      count += 1;
    }
    if count == 0 {
      continue;
    }
    let out = join_all(
      batch
        .into_iter()
        .flatten()
        .map(|task| send_one_target_heartbeat(task, node_id, inc)),
    )
    .await;
    let done_ns = try_now_ns().unwrap_or_default();
    for res in out {
      for addr in res.failed_addrs {
        cache.fail_until.arm(addr, FAIL_COOLDOWN, (), done_ns);
      }
      for addr in res.succeeded_addrs {
        cache.fail_until.remove(&addr);
      }
      if let Some(mp) = res.mp {
        cache.mp_map.insert(res.key, mp);
      } else {
        cache.mp_map.remove(&res.key);
      }
      summary.record(res.outcome);
      match res.outcome {
        HeartbeatOutcome::Ok | HeartbeatOutcome::StaleOrDown => {
          // StaleOrDown arrived over a healthy RPC path; keep probing so debounce advances.
          backoff_map.remove(&res.key);
        }
        HeartbeatOutcome::TransientErr => {
          backoff_map.arm(res.key, HEARTBEAT_FAIL_COOLDOWN, (), done_ns);
        }
      }
    }
  }
  summary
}
