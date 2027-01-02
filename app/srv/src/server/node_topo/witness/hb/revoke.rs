//! Down-member shard lease revocation helpers and surviving-witness convergence.

use core::{cell::RefCell, time::Duration};
use std::{rc::Rc, time::Instant};

use anydb_cluster_consensus::lease_sm::{
  host::WitnessLeaseOp,
  rpc::{LeaseRpcResp, WireLeaseErr},
};
use anydb_net::Shutdown;
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio_exec::{Either, join_wave, select, sleep};
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt};

use super::super::{DropGuard, WitnessTopoHost, elapsed_ms_sat};

const REVOKE_RETRY_DELAY: Duration = Duration::from_millis(250);
const REVOKE_WAVE_WIDTH: usize = 16;

pub(super) fn claim_pending_revokes_for(
  host: &mut WitnessTopoHost,
  nid: NodeId,
) -> Vec<(u64, u64)> {
  let mut out = Vec::new();
  for (&sid, entry) in &host.pending_revoke_map {
    if entry.owner == nid && host.inflight_revoke_set.insert(sid) {
      out.push((sid.0, entry.epoch.0));
    }
  }
  out
}

pub(super) fn collect_due_pending_revokes(
  host: &Rc<RefCell<WitnessTopoHost>>,
  now: Instant,
) -> Vec<(NodeId, Vec<(u64, u64)>)> {
  let mut h = host.borrow_mut();
  if h.fenced || h.pending_revoke_map.is_empty() {
    return Vec::new();
  }
  let due: Vec<(ShardId, NodeId, Epoch)> = h
    .pending_revoke_map
    .iter()
    .filter_map(|(&sid, entry)| {
      (!h.inflight_revoke_set.contains(&sid) && now >= entry.ready_at).then_some((
        sid,
        entry.owner,
        entry.epoch,
      ))
    })
    .collect();
  if due.is_empty() {
    return Vec::new();
  }
  let mut by_owner: HashMap<NodeId, Vec<(u64, u64)>> = HashMap::new();
  for (sid, owner, epoch) in due {
    h.inflight_revoke_set.insert(sid);
    by_owner.entry(owner).or_default().push((sid.0, epoch.0));
  }
  by_owner.into_iter().collect()
}

pub(super) fn release_inflight_revokes(host: &Rc<RefCell<WitnessTopoHost>>, shards: &[(u64, u64)]) {
  let mut h = host.borrow_mut();
  let mut notify = false;
  for &(sid, _) in shards {
    let shard = ShardId(sid);
    h.inflight_revoke_set.remove(&shard);
    if h.pending_revoke_map.contains_key(&shard) {
      notify = true;
    }
  }
  if notify {
    h.hb_wake.notify_one();
  }
}

fn settle_revoke_results(
  host: &Rc<RefCell<WitnessTopoHost>>,
  nid: NodeId,
  outcomes: &[(u64, u64, bool)],
) {
  let mut h = host.borrow_mut();
  let mut need_retry = false;
  let retry_at = Instant::now() + REVOKE_RETRY_DELAY;
  for &(shard, old_ep, converged) in outcomes {
    let sid = ShardId(shard);
    let matches = h
      .pending_revoke_map
      .get(&sid)
      .is_some_and(|e| e.owner == nid && e.epoch == Epoch(old_ep));
    if !matches {
      continue;
    }
    if converged {
      h.pending_revoke_map.remove(&sid);
    } else if let Some(entry) = h.pending_revoke_map.get_mut(&sid) {
      entry.ready_at = retry_at;
      need_retry = true;
    }
  }
  if need_retry {
    h.hb_wake.notify_one();
  }
}

pub(super) async fn revoke_down_leases(
  host: Rc<RefCell<WitnessTopoHost>>,
  nid: NodeId,
  shards: Vec<(u64, u64)>,
  stop: Shutdown,
  abort_tok: AbortToken,
) {
  let h_guard = Rc::clone(&host);
  let release_shards = shards.clone();
  let _inflight_guard = DropGuard {
    on_drop: Some(move || release_inflight_revokes(&h_guard, &release_shards)),
  };
  if shards.is_empty() || stop.hit() || abort_tok.is_aborted() {
    return;
  }
  let relay = host.borrow().relay.clone();
  let view_futs = shards.into_iter().map(|(shard, old_ep)| {
    let relay = relay.clone();
    let stop = stop.clone();
    let abort_tok = abort_tok.clone();
    async move {
      let op = WitnessLeaseOp::View { shard, sync: true };
      let resp = match select(
        select(stop.wait(), abort_tok.aborted()),
        relay.call_lease(op),
      )
      .await
      {
        Either::Left(_) => return (shard, old_ep, None, false),
        Either::Right(resp) => resp,
      };
      match resp {
        LeaseRpcResp::View(Some(lv)) if lv.owner == Some(nid.0) && lv.epoch <= old_ep => {
          (shard, old_ep, Some(lv.ttl_ms), false)
        }
        LeaseRpcResp::View(_) => (shard, old_ep, None, true),
        LeaseRpcResp::Err(_) | LeaseRpcResp::Grant { .. } | LeaseRpcResp::Unit => {
          (shard, old_ep, None, false)
        }
      }
    }
  });
  let view_res = match select(
    select(stop.wait(), abort_tok.aborted()),
    join_wave(view_futs, REVOKE_WAVE_WIDTH),
  )
  .await
  {
    Either::Left(_) => return,
    Either::Right(list) => list,
  };
  let mut pending: Vec<(u64, u64, u64)> = Vec::new();
  let mut outcomes: Vec<(u64, u64, bool)> = Vec::new();
  for (shard, old_ep, ttl_opt, converged) in view_res {
    if let Some(ttl_ms) = ttl_opt {
      pending.push((shard, old_ep, ttl_ms));
    } else {
      outcomes.push((shard, old_ep, converged));
    }
  }
  if !outcomes.is_empty() {
    settle_revoke_results(&host, nid, &outcomes);
  }
  if pending.is_empty() {
    return;
  }
  pending.sort_unstable_by_key(|&(_, _, ttl_ms)| ttl_ms);
  let started = Instant::now();
  let mut idx = 0_usize;
  while idx < pending.len() {
    let target_ttl = pending[idx].2;
    let rem = Duration::from_millis(target_ttl).saturating_sub(started.elapsed());
    if !rem.is_zero()
      && matches!(
        select(select(stop.wait(), abort_tok.aborted()), sleep(rem)).await,
        Either::Left(_)
      )
    {
      return;
    }
    let elapsed_ms = elapsed_ms_sat(started).max(target_ttl);
    let batch_start = idx;
    while idx < pending.len() && pending[idx].2 <= elapsed_ms {
      idx += 1;
    }
    let revoke_futs = pending[batch_start..idx].iter().map(|&(shard, old_ep, _)| {
      let relay = relay.clone();
      let stop = stop.clone();
      let abort_tok = abort_tok.clone();
      async move {
        let op = WitnessLeaseOp::View { shard, sync: true };
        let resp = match select(
          select(stop.wait(), abort_tok.aborted()),
          relay.call_lease(op),
        )
        .await
        {
          Either::Left(_) => return (shard, old_ep, false),
          Either::Right(resp) => resp,
        };
        let LeaseRpcResp::View(Some(lv)) = resp else {
          return (shard, old_ep, matches!(resp, LeaseRpcResp::View(None)));
        };
        if lv.owner != Some(nid.0) || lv.epoch > old_ep {
          return (shard, old_ep, true);
        }
        let rev = WitnessLeaseOp::Revoke {
          shard,
          owner: nid.0,
          epoch: lv.epoch,
          seq: lv.seq,
        };
        match select(
          select(stop.wait(), abort_tok.aborted()),
          relay.call_lease(rev),
        )
        .await
        {
          Either::Left(_) => (shard, old_ep, false),
          Either::Right(LeaseRpcResp::Unit) => (shard, old_ep, true),
          Either::Right(LeaseRpcResp::Err(
            WireLeaseErr::StaleEpoch { .. }
            | WireLeaseErr::NotFound(_)
            | WireLeaseErr::NotLeader { hint: Some(_) },
          )) => (shard, old_ep, true),
          Either::Right(LeaseRpcResp::Err(err)) => {
            log::debug!("witness revoke failed for {}: {err:?}", nid.0);
            (shard, old_ep, false)
          }
          Either::Right(_) => (shard, old_ep, false),
        }
      }
    });
    match select(
      select(stop.wait(), abort_tok.aborted()),
      join_wave(revoke_futs, REVOKE_WAVE_WIDTH),
    )
    .await
    {
      Either::Left(_) => return,
      Either::Right(batch_outcomes) => settle_revoke_results(&host, nid, &batch_outcomes),
    }
  }
}
