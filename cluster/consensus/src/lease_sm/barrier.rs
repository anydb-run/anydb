//! Read barriers, drop-reason mapping, and retry backoff for [`WitnessLeaseHost`].

use core::time::Duration;
use std::rc::Rc;

use anydb_spi_cluster::{DriverErr as SpiDriverErr, DriverResult as SpiDriverResult, DropReason};
use anydb_spi_type::{Epoch, NodeId as SpiNodeId, ShardId};
use hio_ctrl::BackoffState;
use hio_exec::{Deadline, Either, select, sleep, try_now_ns};
use hio_rpc::RpcConn;
use hio_sync::AbortToken;
use hio_trait::UdpDriver;

use super::{
  LeaseStateMachine,
  host::{HostRef, LEASE_PROPOSE_TIMEOUT, WitnessLeaseHost, WitnessTopoSink},
  not_found,
  propose::DrainStatus,
  rpc::WireLeaseErr,
};
use crate::store::DurableLog;

pub(super) const LEASE_PROPOSE_TIMEOUT_NS: u64 = LEASE_PROPOSE_TIMEOUT.as_nanos() as u64;

/// Maps a dropped lease proposal reason against current authoritative [`LeaseStateMachine`] view.
pub fn map_lease_drop_reason(
  lease_sm: &LeaseStateMachine,
  check_preempt: Option<(ShardId, SpiNodeId, Epoch)>,
  reason: DropReason,
) -> Option<SpiDriverErr> {
  match reason {
    DropReason::Fenced => Some(SpiDriverErr::Fenced),
    DropReason::Preempted | DropReason::SnapshotCovered => {
      if let Some((shard, owner, epoch)) = check_preempt
        && let Some(v) = lease_sm.view(shard)
      {
        if v.fenced_epoch != epoch {
          return Some(SpiDriverErr::StaleEpoch {
            expected: v.fenced_epoch,
            actual: epoch,
          });
        }
        return match v.serviceable {
          Some(s) if s.owner != owner => Some(SpiDriverErr::NotLeader {
            hint: Some(s.owner),
          }),
          None => Some(not_found(shard)),
          Some(_) => None,
        };
      }
      None
    }
  }
}

pub(super) fn map_drop_reason<
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  S: WitnessTopoSink + 'static,
  C: RpcConn + 'static,
>(
  host: &HostRef<D, L, S, C>,
  check_preempt: Option<(ShardId, SpiNodeId, Epoch)>,
  reason: DropReason,
) -> Option<SpiDriverErr> {
  map_lease_drop_reason(&host.borrow().lease_sm, check_preempt, reason)
}

pub(super) async fn backoff_sleep(
  backoff: &mut BackoffState,
  deadline_ns: u64,
  stop_tok: &AbortToken,
) -> SpiDriverResult<()> {
  let cur_ns = try_now_ns()
    .map_err(|_| SpiDriverErr::Internal("active hio executor clock required".into()))?;
  if cur_ns >= deadline_ns {
    return Err(SpiDriverErr::NoQuorum);
  }
  let rem_ns = deadline_ns.saturating_sub(cur_ns);
  let delay = backoff
    .next_equal_jitter()
    .min(Duration::from_nanos(rem_ns));
  if matches!(
    select(stop_tok.aborted(), sleep(delay)).await,
    Either::Left(())
  ) {
    return Err(SpiDriverErr::Fenced);
  }
  let after_ns = try_now_ns()
    .map_err(|_| SpiDriverErr::Internal("active hio executor clock required".into()))?;
  if after_ns >= deadline_ns {
    return Err(SpiDriverErr::NoQuorum);
  }
  Ok(())
}

#[derive(Default)]
pub(super) struct BarrierState {
  pub(super) slotless_cnt: u64,
}

pub(super) async fn acquire_read_barrier<D, L, S, C>(
  host: &HostRef<D, L, S, C>,
  stop_tok: &AbortToken,
) -> Result<(), WireLeaseErr>
where
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  S: WitnessTopoSink + 'static,
  C: RpcConn + 'static,
{
  if stop_tok.is_aborted() {
    return Err(WireLeaseErr::Fenced);
  }
  match WitnessLeaseHost::drain_events_async_checked(host).await {
    DrainStatus::Ready => {}
    DrainStatus::Transient(err) | DrainStatus::Latched(err) => return Err(err),
  }
  let witness = {
    let h = host.borrow();
    if let Some(err) = &h.corrupt_err {
      return Err(WireLeaseErr::from(err));
    }
    if h.witness.is_fenced() {
      return Err(WireLeaseErr::Fenced);
    }
    Rc::clone(&h.witness)
  };
  let now_ns = try_now_ns()
    .map_err(|_| WireLeaseErr::Internal("active hio executor clock required".into()))?;
  let deadline = Deadline::Ns(now_ns.saturating_add(LEASE_PROPOSE_TIMEOUT_NS));
  match witness.read_barrier(deadline, stop_tok).await {
    Ok(high_water) => {
      match WitnessLeaseHost::drain_events_async_checked(host).await {
        DrainStatus::Ready => {}
        DrainStatus::Transient(err) | DrainStatus::Latched(err) => return Err(err),
      }
      let mut h = host.borrow_mut();
      h.ensure_sm_caught_up(high_water)?;
      h.barrier.slotless_cnt = h.barrier.slotless_cnt.saturating_add(1);
      Ok(())
    }
    Err(err) => {
      let spi = SpiDriverErr::from(err);
      Err(WireLeaseErr::from(&spi))
    }
  }
}
