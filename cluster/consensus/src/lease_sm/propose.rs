//! Proposal submission, ticket wait loop, and cancellation guards for [`WitnessLeaseHost`].

use core::{future::poll_fn, task::Poll, time::Duration};
use std::rc::Rc;

use anydb_spi_cluster::{
  DriverErr as SpiDriverErr, DriverResult as SpiDriverResult, DropReason, LeaseGrant,
  ValueKey as SpiValueKey,
};
use anydb_spi_type::{Epoch, NodeId as SpiNodeId, ShardId};
use hio::{
  Either, select,
  time::{Deadline, sleep, timeout_at, try_now_ns},
};
use hio_sync::AbortToken;
use hio_trait::UdpDriver;
use quepaxa_io::ConsensusErr;

use super::{
  LeaseCmd, LeaseStateMachine,
  codec::MAX_LEASE_CMD_BYTES,
  encode_cmd_into,
  host::{
    HostRef, LEASE_PROPOSE_TIMEOUT, MAX_IN_FLIGHT_PROPOSE, TAG_LEASE, TicketSlot, WitnessTopoSink,
  },
  not_found,
  rpc::{LeaseRpcResp, WireLeaseErr},
};
use crate::{ProposeOutcome, error::DriverErr as ConsensusDriverErr, store::DurableLog};

struct ProposeInFlightGuard<'a, D: UdpDriver + 'static, L: DurableLog + 'static, S: WitnessTopoSink>(
  &'a HostRef<D, L, S>,
);

impl<D: UdpDriver + 'static, L: DurableLog + 'static, S: WitnessTopoSink> Drop
  for ProposeInFlightGuard<'_, D, L, S>
{
  fn drop(&mut self) {
    let mut h = self.0.borrow_mut();
    h.in_flight_propose = h.in_flight_propose.saturating_sub(1);
    if h.in_flight_propose == 0 {
      h.early_outcomes.clear();
    }
  }
}

struct TicketPendingGuard<'a, D: UdpDriver + 'static, L: DurableLog + 'static, S: WitnessTopoSink> {
  host: &'a HostRef<D, L, S>,
  key: SpiValueKey,
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, S: WitnessTopoSink> Drop
  for TicketPendingGuard<'_, D, L, S>
{
  fn drop(&mut self) {
    self.host.borrow_mut().ticket_li.remove(&self.key);
  }
}

fn tag_lease_cmd(cmd: LeaseCmd) -> Vec<u8> {
  let mut buf = [0_u8; MAX_LEASE_CMD_BYTES];
  let len = encode_cmd_into(cmd, &mut buf);
  let mut out = Vec::with_capacity(1 + len);
  out.push(TAG_LEASE);
  out.extend_from_slice(&buf[..len]);
  out
}

pub(super) fn grant_or_err(
  res: SpiDriverResult<Option<LeaseGrant>>,
  seq: u64,
  ttl_ms: u64,
) -> LeaseRpcResp {
  match res {
    Ok(Some(g)) => LeaseRpcResp::Grant {
      owner: g.owner.0,
      epoch: g.epoch.0,
      seq,
      ttl_ms,
    },
    Ok(None) => LeaseRpcResp::Err(WireLeaseErr::Internal("missing lease grant".into())),
    Err(err) => LeaseRpcResp::Err(WireLeaseErr::from(&err)),
  }
}

pub(super) async fn propose_cmd_and_wait<
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  S: WitnessTopoSink + 'static,
>(
  host: &HostRef<D, L, S>,
  make_cmd: impl Fn(&LeaseStateMachine, u64) -> LeaseCmd,
  check_preempt: Option<(ShardId, SpiNodeId, Epoch)>,
  stop_tok: &AbortToken,
) -> SpiDriverResult<Option<LeaseGrant>> {
  let dur_ns = u64::try_from(LEASE_PROPOSE_TIMEOUT.as_nanos()).unwrap_or(u64::MAX);
  let now_ns = try_now_ns()
    .map_err(|_| SpiDriverErr::Internal("active hio executor clock required".into()))?;
  let deadline_ns = now_ns.saturating_add(dur_ns);
  let deadline = Deadline::Ns(deadline_ns);
  let mut backoff_ms = 2_u64;
  loop {
    let (witness, tagged) = {
      let mut h = host.borrow_mut();
      h.drain_events();
      if let Some(err) = h.corrupt_err.clone() {
        return Err(err);
      }
      if h.witness.is_fenced() {
        return Err(SpiDriverErr::Fenced);
      }
      if h.in_flight_propose >= MAX_IN_FLIGHT_PROPOSE {
        return Err(SpiDriverErr::NoQuorum);
      }
      let now = h.now_ms()?;
      let cmd = make_cmd(&h.lease_sm, now);
      (Rc::clone(&h.witness), tag_lease_cmd(cmd))
    };

    let _propose_guard = {
      host.borrow_mut().in_flight_propose += 1;
      ProposeInFlightGuard(host)
    };
    let key = match select(
      stop_tok.aborted(),
      witness.propose_with_deadline(tagged, deadline),
    )
    .await
    {
      Either::Left(()) => return Err(SpiDriverErr::Fenced),
      Either::Right(Ok(ProposeOutcome::Persisted { key, .. })) => SpiValueKey {
        origin: SpiNodeId(key.origin.0),
        incarnation: key.incarnation,
        seq: key.seq,
      },
      Either::Right(Ok(ProposeOutcome::PersistTimedOut { key, .. })) => {
        let spi_key = SpiValueKey {
          origin: SpiNodeId(key.origin.0),
          incarnation: key.incarnation,
          seq: key.seq,
        };
        let settled = {
          let mut h = host.borrow_mut();
          h.drain_events();
          if let Some(err) = h.corrupt_err.clone() {
            return Err(err);
          }
          h.ticket_li
            .remove(&spi_key)
            .and_then(|s| s.outcome)
            .or_else(|| h.take_early_outcome(spi_key))
        };
        return match settled {
          Some(Ok(res)) => res,
          Some(Err(reason)) => {
            Err(map_drop_reason(host, check_preempt, reason).unwrap_or(SpiDriverErr::NoQuorum))
          }
          None => Err(SpiDriverErr::NoQuorum),
        };
      }
      Either::Right(Ok(ProposeOutcome::AdmissionTimedOut)) => return Err(SpiDriverErr::NoQuorum),
      Either::Right(Err(ConsensusDriverErr::Consensus(ConsensusErr::ReconfigInProgress))) => {
        drop(_propose_guard);
        backoff_sleep(&mut backoff_ms, deadline_ns, stop_tok).await?;
        continue;
      }
      Either::Right(Err(err)) => return Err(SpiDriverErr::from(err)),
    };

    let immediate = {
      let mut h = host.borrow_mut();
      h.drain_events();
      if let Some(err) = h.corrupt_err.clone() {
        return Err(err);
      }
      h.ticket_li
        .remove(&key)
        .and_then(|s| s.outcome)
        .or_else(|| h.take_early_outcome(key))
    };
    let outcome = if let Some(out) = immediate {
      drop(_propose_guard);
      out
    } else {
      let cur_ns = try_now_ns()
        .map_err(|_| SpiDriverErr::Internal("active hio executor clock required".into()))?;
      if cur_ns >= deadline_ns {
        return Err(SpiDriverErr::NoQuorum);
      }
      host.borrow_mut().ticket_li.insert(
        key,
        TicketSlot {
          outcome: None,
          waker: None,
        },
      );
      drop(_propose_guard);
      let _pending_guard = TicketPendingGuard { host, key };
      let wait_fut = poll_fn(|cx| {
        let mut h = host.borrow_mut();
        h.drain_events();
        if let Some(err) = h.corrupt_err.clone() {
          return Poll::Ready(Err(err));
        }
        let Some(slot) = h.ticket_li.get_mut(&key) else {
          return Poll::Ready(Err(SpiDriverErr::Internal("missing ticket slot".into())));
        };
        if let Some(out) = slot.outcome.take() {
          return Poll::Ready(Ok(out));
        }
        slot.waker = Some(cx.waker().clone());
        Poll::Pending
      });
      match select(stop_tok.aborted(), timeout_at(deadline, wait_fut)).await {
        Either::Left(()) => return Err(SpiDriverErr::Fenced),
        Either::Right(Ok(res)) => res?,
        Either::Right(Err(_)) => return Err(SpiDriverErr::NoQuorum),
      }
    };

    match outcome {
      Ok(res) => return res,
      Err(reason) => {
        if let Some(mapped) = map_drop_reason(host, check_preempt, reason) {
          return Err(mapped);
        }
        backoff_sleep(&mut backoff_ms, deadline_ns, stop_tok).await?;
      }
    }
  }
}

fn map_drop_reason<D: UdpDriver + 'static, L: DurableLog + 'static, S: WitnessTopoSink>(
  host: &HostRef<D, L, S>,
  check_preempt: Option<(ShardId, SpiNodeId, Epoch)>,
  reason: DropReason,
) -> Option<SpiDriverErr> {
  match reason {
    DropReason::Fenced => Some(SpiDriverErr::Fenced),
    DropReason::Preempted | DropReason::SnapshotCovered => {
      if let Some((shard, owner, epoch)) = check_preempt
        && let Some(v) = host.borrow().lease_sm.view(shard)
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

async fn backoff_sleep(
  backoff_ms: &mut u64,
  deadline_ns: u64,
  stop_tok: &AbortToken,
) -> SpiDriverResult<()> {
  let cur_ns = try_now_ns()
    .map_err(|_| SpiDriverErr::Internal("active hio executor clock required".into()))?;
  if cur_ns >= deadline_ns {
    return Err(SpiDriverErr::NoQuorum);
  }
  let rem_ns = deadline_ns.saturating_sub(cur_ns);
  let delay = Duration::from_millis(*backoff_ms).min(Duration::from_nanos(rem_ns));
  if matches!(
    select(stop_tok.aborted(), sleep(delay)).await,
    Either::Left(())
  ) {
    return Err(SpiDriverErr::Fenced);
  }
  *backoff_ms = backoff_ms.saturating_mul(2).min(128);
  let after_ns = try_now_ns()
    .map_err(|_| SpiDriverErr::Internal("active hio executor clock required".into()))?;
  if after_ns >= deadline_ns {
    return Err(SpiDriverErr::NoQuorum);
  }
  Ok(())
}
