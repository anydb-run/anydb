//! Proposal submission, ticket wait loop, and cancellation guards for [`WitnessLeaseHost`].

use core::{cell::RefCell, future::poll_fn, pin::pin, task::Poll, time::Duration};
use std::rc::Rc;

use anydb_spi_cluster::{
  DriverErr as SpiDriverErr, DriverResult as SpiDriverResult, DropReason, LeaseGrant,
  ValueKey as SpiValueKey,
};
use anydb_spi_type::{Epoch, NodeId as SpiNodeId, ShardId};
use hio_ctrl::{BackoffState, ExpBackoff};
use hio_exec::{
  Deadline, Either, select, sleep, spawn_local, timeout, timeout_at, try_now_ns, yield_now,
};
use hio_rpc::RpcConn;
use hio_sync::{AbortToken, Notify};
use hio_trait::UdpDriver;
use quepaxa_io::{ConsensusErr, Slot};

use super::{
  LeaseCmd, LeaseStateMachine,
  codec::MAX_LEASE_CMD_BYTES,
  encode_cmd_into,
  host::{
    COMPACT_TIMEOUT, HostRef, LEASE_PROPOSE_TIMEOUT, MAX_IN_FLIGHT_PROPOSE, TAG_LEASE,
    TicketOutcome, TicketSlot, WireJointSnapshot, WitnessLeaseHost, WitnessTopoSink,
  },
  not_found,
  rpc::{LeaseRpcResp, WireLeaseErr},
};
use crate::{ProposeOutcome, error::DriverErr as ConsensusDriverErr, store::DurableLog};

const LEASE_PROPOSE_TIMEOUT_NS: u64 = LEASE_PROPOSE_TIMEOUT.as_nanos() as u64;

struct ProposeInFlightGuard<
  'a,
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  S: WitnessTopoSink + 'static,
  C: RpcConn + 'static,
>(&'a HostRef<D, L, S, C>);

impl<
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  S: WitnessTopoSink + 'static,
  C: RpcConn + 'static,
> Drop for ProposeInFlightGuard<'_, D, L, S, C>
{
  fn drop(&mut self) {
    let mut h = self.0.borrow_mut();
    h.in_flight_propose = h.in_flight_propose.saturating_sub(1);
    if h.in_flight_propose == 0 {
      h.early_outcomes.clear();
      h.early_grant_seqs.clear();
    }
  }
}

struct TicketPendingGuard<
  'a,
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  S: WitnessTopoSink + 'static,
  C: RpcConn + 'static,
> {
  host: &'a HostRef<D, L, S, C>,
  key: SpiValueKey,
  settled: bool,
}

impl<
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  S: WitnessTopoSink + 'static,
  C: RpcConn + 'static,
> Drop for TicketPendingGuard<'_, D, L, S, C>
{
  fn drop(&mut self) {
    let mut h = self.host.borrow_mut();
    h.ticket_li.remove(&self.key);
    if !self.settled {
      h.abandon_key(self.key);
    }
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
  res: SpiDriverResult<Option<(LeaseGrant, u64)>>,
  ttl_ms: u64,
) -> LeaseRpcResp {
  match res {
    Ok(Some((g, seq))) => LeaseRpcResp::Grant {
      owner: g.owner.0,
      epoch: g.epoch.0,
      seq,
      ttl_ms,
    },
    Ok(None) => LeaseRpcResp::Err(WireLeaseErr::Internal("missing lease grant".into())),
    Err(err) => LeaseRpcResp::Err(WireLeaseErr::from(&err)),
  }
}

pub(super) enum DrainStatus {
  Ready,
  Transient(WireLeaseErr),
  Latched(WireLeaseErr),
}

enum WaitStep {
  Outcome((TicketOutcome, Option<u64>)),
  NeedDrain,
}

fn classify_drain_err<
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  S: WitnessTopoSink + 'static,
  C: RpcConn + 'static,
>(
  host: &HostRef<D, L, S, C>,
  err: ConsensusDriverErr,
) -> DrainStatus {
  match err {
    // Transient snapshot I/O failures leave events queued via DrainRestoreGuard for retry.
    ConsensusDriverErr::Io(msg) => {
      let wire = WireLeaseErr::Io(msg.to_string());
      host.borrow_mut().record_transient_drain_err(wire.clone());
      DrainStatus::Transient(wire)
    }
    other => {
      let spi = SpiDriverErr::from(other);
      let wire = WireLeaseErr::from(&spi);
      host.borrow_mut().latch_drain_error(spi);
      DrainStatus::Latched(wire)
    }
  }
}

impl<
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  S: WitnessTopoSink + 'static,
  C: RpcConn + 'static,
> WitnessLeaseHost<D, L, S, C>
{
  /// Verifies that `lease_sm` has applied all slots covered by `high_water` and is not fenced.
  pub(super) fn ensure_sm_caught_up(&self, high_water: Slot) -> Result<(), WireLeaseErr> {
    if let Some(err) = &self.corrupt_err {
      return Err(WireLeaseErr::from(err));
    }
    if self.witness.is_fenced() {
      return Err(WireLeaseErr::Fenced);
    }
    if high_water.0 == 0
      || self
        .lease_sm
        .last_slot
        .is_some_and(|s| s.0.saturating_add(1) >= high_water.0)
    {
      return Ok(());
    }
    Err(WireLeaseErr::Internal(format!(
      "lease state machine behind read barrier high water {}: {:?}",
      high_water.0, self.lease_sm.last_slot
    )))
  }

  /// Drains all queued consensus events asynchronously (including external snapshots)
  /// into [`LeaseStateMachine`] and `topo_sink`, latching fatal errors and recording
  /// transient failures in host diagnostics.
  pub async fn drain_events_async(host: &HostRef<D, L, S, C>) {
    match Self::drain_events_async_checked(host).await {
      DrainStatus::Ready | DrainStatus::Transient(_) | DrainStatus::Latched(_) => {}
    }
  }

  /// Drains queued consensus events asynchronously, returning explicit readiness,
  /// transient retryable errors (recorded in host diagnostics), or latched fatal errors.
  pub(super) async fn drain_events_async_checked(host: &HostRef<D, L, S, C>) -> DrainStatus {
    struct AsyncDrainGuard<
      D: UdpDriver + 'static,
      L: DurableLog + 'static,
      S: WitnessTopoSink + 'static,
      C: RpcConn + 'static,
    > {
      host: HostRef<D, L, S, C>,
      done: Rc<Notify>,
    }
    impl<
      D: UdpDriver + 'static,
      L: DurableLog + 'static,
      S: WitnessTopoSink + 'static,
      C: RpcConn + 'static,
    > Drop for AsyncDrainGuard<D, L, S, C>
    {
      fn drop(&mut self) {
        self.host.borrow_mut().draining_async = false;
        self.done.notify_waiter_li();
      }
    }
    let (witness, now) = loop {
      let wait_done = {
        let mut h = host.borrow_mut();
        if let Some(err) = &h.corrupt_err {
          return DrainStatus::Latched(WireLeaseErr::from(err));
        }
        if h.witness.is_fenced() {
          return DrainStatus::Latched(WireLeaseErr::Fenced);
        }
        if !h.draining_async {
          let now = match h.now_ms() {
            Ok(ms) => ms,
            Err(err) => {
              // Check clock before dequeuing so transient failures never drop committed events.
              let wire = WireLeaseErr::from(&err);
              h.record_transient_drain_err(wire.clone());
              return DrainStatus::Transient(wire);
            }
          };
          h.draining_async = true;
          break (Rc::clone(&h.witness), now);
        }
        Rc::clone(&h.drain_done)
      };
      let mut fut = pin!(wait_done.notified());
      fut.as_mut().enable();
      fut.await;
    };
    let done = { Rc::clone(&host.borrow().drain_done) };
    let _guard = AsyncDrainGuard {
      host: Rc::clone(host),
      done,
    };
    match witness.drain_events_async().await {
      Ok(event_li) => {
        let mut h = host.borrow_mut();
        h.apply_drained_events(event_li, now);
        if let Some(err) = &h.corrupt_err {
          DrainStatus::Latched(WireLeaseErr::from(err))
        } else if h.witness.is_fenced() {
          DrainStatus::Latched(WireLeaseErr::Fenced)
        } else {
          DrainStatus::Ready
        }
      }
      Err(err) => classify_drain_err(host, err),
    }
  }

  /// Waits until any in-flight background compaction spawned by [`Self::maybe_compact`] settles.
  pub async fn wait_compact_idle(host: &HostRef<D, L, S, C>) {
    loop {
      let done = {
        let h = host.borrow();
        if !h.compacting {
          return;
        }
        Rc::clone(&h.compact_done)
      };
      let mut fut = pin!(done.notified());
      fut.as_mut().enable();
      if !host.borrow().compacting {
        return;
      }
      fut.await;
    }
  }

  /// Spawns log compaction when enough uncompacted slots have accumulated.
  pub fn maybe_compact<F>(
    host: &Rc<RefCell<Self>>,
    stop_tok: &AbortToken,
    has_topo_snap: bool,
    get_topo_snap: F,
  ) where
    F: Fn() -> Vec<u8> + 'static,
  {
    let (witness, compact_done) = {
      let mut h = host.borrow_mut();
      if h.compacting || h.compact_target_slot(has_topo_snap).is_none() {
        return;
      }
      h.compacting = true;
      (Rc::clone(&h.witness), Rc::clone(&h.compact_done))
    };
    let h_ref = Rc::clone(host);
    let stop = stop_tok.clone();
    drop(spawn_local(async move {
      struct CompactGuard<
        D: UdpDriver + 'static,
        L: DurableLog + 'static,
        S: WitnessTopoSink + 'static,
        C: RpcConn + 'static,
      > {
        host: HostRef<D, L, S, C>,
        done: Rc<Notify>,
      }
      impl<
        D: UdpDriver + 'static,
        L: DurableLog + 'static,
        S: WitnessTopoSink + 'static,
        C: RpcConn + 'static,
      > Drop for CompactGuard<D, L, S, C>
      {
        fn drop(&mut self) {
          self.host.borrow_mut().compacting = false;
          self.done.notify_waiter_li();
        }
      }
      let _guard = CompactGuard {
        host: Rc::clone(&h_ref),
        done: compact_done,
      };
      yield_now().await;
      match Self::drain_events_async_checked(&h_ref).await {
        DrainStatus::Ready => {}
        DrainStatus::Transient(err) | DrainStatus::Latched(err) => {
          h_ref.borrow_mut().record_compact_err(err);
          return;
        }
      }
      let (through, joint_snap) = {
        let mut h = h_ref.borrow_mut();
        let Some(through) = h.compact_target_slot(has_topo_snap) else {
          return;
        };
        if h.last_compacted_slot.is_some_and(|prev| through.0 <= prev) {
          return;
        }
        let lease_bytes = match h.lease_sm.try_export_snapshot() {
          Ok(b) => b,
          Err(err) => {
            h.latch_drain_error(err);
            return;
          }
        };
        let topo_bytes = get_topo_snap();
        let packed = icode::encode(&WireJointSnapshot {
          lease_bytes: lease_bytes.as_slice(),
          topo_bytes: topo_bytes.as_slice(),
        });
        (through, packed)
      };
      let comp_fut = timeout(
        COMPACT_TIMEOUT,
        witness.compact_through(Slot(through.0), joint_snap),
      );
      match select(stop.aborted(), comp_fut).await {
        Either::Left(()) => {}
        Either::Right(Ok(Ok(_))) => {
          let mut h = h_ref.borrow_mut();
          h.last_compacted_slot = Some(
            h.last_compacted_slot
              .map_or(through.0, |p| p.max(through.0)),
          );
        }
        Either::Right(Ok(Err(err))) => {
          let mut h = h_ref.borrow_mut();
          let spi = SpiDriverErr::from(err.clone());
          h.record_compact_err(WireLeaseErr::from(&spi));
          match err {
            ConsensusDriverErr::CorruptSnapshot
            | ConsensusDriverErr::CorruptRecord(_)
            | ConsensusDriverErr::Codec(_) => {
              h.latch_drain_error(spi);
            }
            ConsensusDriverErr::Consensus(ConsensusErr::Fenced) => {
              h.topo_sink.on_state(None, true);
            }
            ConsensusDriverErr::Closed
            | ConsensusDriverErr::Consensus(ConsensusErr::StaleSnapshot { .. }) => {}
            _ if h.witness.is_fenced() => {
              h.topo_sink.on_state(None, true);
            }
            _ => {}
          }
        }
        Either::Right(Err(_)) => {
          h_ref.borrow_mut().record_compact_timeout();
        }
      }
    }));
  }
}

pub(super) async fn propose_cmd_and_wait<
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  S: WitnessTopoSink + 'static,
  C: RpcConn + 'static,
>(
  host: &HostRef<D, L, S, C>,
  make_cmd: impl Fn(&LeaseStateMachine, u64) -> LeaseCmd,
  check_preempt: Option<(ShardId, SpiNodeId, Epoch)>,
  stop_tok: &AbortToken,
) -> SpiDriverResult<Option<(LeaseGrant, u64)>> {
  let now_ns = try_now_ns()
    .map_err(|_| SpiDriverErr::Internal("active hio executor clock required".into()))?;
  let deadline_ns = now_ns.saturating_add(LEASE_PROPOSE_TIMEOUT_NS);
  let deadline = Deadline::Ns(deadline_ns);
  const PROPOSE_RETRY_BACKOFF: ExpBackoff = ExpBackoff::new(2_000, 128_000, 6);
  let mut backoff = PROPOSE_RETRY_BACKOFF.state();
  loop {
    match WitnessLeaseHost::drain_events_async_checked(host).await {
      DrainStatus::Ready => {}
      DrainStatus::Transient(_) => {
        backoff_sleep(&mut backoff, deadline_ns, stop_tok).await?;
        continue;
      }
      DrainStatus::Latched(err) => return Err(SpiDriverErr::from(err)),
    }
    let (witness, tagged) = {
      let mut h = host.borrow_mut();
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
        match WitnessLeaseHost::drain_events_async_checked(host).await {
          DrainStatus::Ready => {}
          DrainStatus::Transient(_) => {
            host.borrow_mut().abandon_key(spi_key);
            return Err(SpiDriverErr::NoQuorum);
          }
          DrainStatus::Latched(err) => {
            host.borrow_mut().abandon_key(spi_key);
            return Err(SpiDriverErr::from(err));
          }
        }
        let settled = {
          let mut h = host.borrow_mut();
          if let Some(err) = h.corrupt_err.clone() {
            h.abandon_key(spi_key);
            return Err(err);
          }
          let out = h
            .ticket_li
            .remove(&spi_key)
            .and_then(|s| s.outcome.map(|o| (o, s.seq)))
            .or_else(|| h.take_early_outcome(spi_key));
          if out.is_none() {
            h.abandon_key(spi_key);
          }
          out
        };
        return match settled {
          Some((Ok(res), seq_opt)) => match res {
            Ok(Some(g)) => Ok(seq_opt.map(|s| (g, s))),
            Ok(None) => Ok(None),
            Err(err) => Err(err),
          },
          Some((Err(reason), _)) => {
            Err(map_drop_reason(host, check_preempt, reason).unwrap_or(SpiDriverErr::NoQuorum))
          }
          None => Err(SpiDriverErr::NoQuorum),
        };
      }
      Either::Right(Ok(ProposeOutcome::AdmissionTimedOut)) => return Err(SpiDriverErr::NoQuorum),
      Either::Right(Err(ConsensusDriverErr::Consensus(
        ConsensusErr::ReconfigInProgress | ConsensusErr::PipelineFull { .. },
      ))) => {
        drop(_propose_guard);
        backoff_sleep(&mut backoff, deadline_ns, stop_tok).await?;
        continue;
      }
      Either::Right(Err(err)) => return Err(SpiDriverErr::from(err)),
    };

    host.borrow_mut().early_outcomes.track(key);
    match WitnessLeaseHost::drain_events_async_checked(host).await {
      DrainStatus::Ready => {}
      DrainStatus::Transient(_) => {}
      DrainStatus::Latched(err) => {
        host.borrow_mut().abandon_key(key);
        return Err(SpiDriverErr::from(err));
      }
    }
    let immediate = {
      let mut h = host.borrow_mut();
      if let Some(err) = h.corrupt_err.clone() {
        h.abandon_key(key);
        return Err(err);
      }
      h.ticket_li
        .remove(&key)
        .and_then(|s| s.outcome.map(|o| (o, s.seq)))
        .or_else(|| h.take_early_outcome(key))
    };
    let (outcome, seq_opt) = if let Some(out) = immediate {
      drop(_propose_guard);
      out
    } else {
      let cur_ns = match try_now_ns() {
        Ok(ns) => ns,
        Err(_) => {
          host.borrow_mut().abandon_key(key);
          return Err(SpiDriverErr::Internal(
            "active hio executor clock required".into(),
          ));
        }
      };
      if cur_ns >= deadline_ns {
        host.borrow_mut().abandon_key(key);
        return Err(SpiDriverErr::NoQuorum);
      }
      {
        let mut h = host.borrow_mut();
        h.early_outcomes.untrack(key);
        h.ticket_li.insert(
          key,
          TicketSlot {
            outcome: None,
            seq: None,
            waker: None,
          },
        );
      }
      drop(_propose_guard);
      let mut pending_guard = TicketPendingGuard {
        host,
        key,
        settled: false,
      };
      let res = loop {
        match WitnessLeaseHost::drain_events_async_checked(host).await {
          DrainStatus::Ready => {}
          DrainStatus::Transient(_) => {
            backoff_sleep(&mut backoff, deadline_ns, stop_tok).await?;
            continue;
          }
          DrainStatus::Latched(err) => return Err(SpiDriverErr::from(err)),
        }
        let settled_now = {
          let mut h = host.borrow_mut();
          if let Some(err) = h.corrupt_err.clone() {
            return Err(err);
          }
          if h.witness.is_fenced() {
            return Err(SpiDriverErr::Fenced);
          }
          let Some(slot) = h.ticket_li.get_mut(&key) else {
            return Err(SpiDriverErr::Internal("missing ticket slot".into()));
          };
          slot.outcome.take().map(|o| (o, slot.seq))
        };
        if let Some(out) = settled_now {
          pending_guard.settled = true;
          break out;
        }
        let event_notify = host.borrow().witness.event_notify();
        let mut ev_fut = pin!(event_notify.notified());
        ev_fut.as_mut().enable();
        let wait_fut = poll_fn(|cx| {
          let mut h = host.borrow_mut();
          if let Some(err) = h.corrupt_err.clone() {
            return Poll::Ready(Err(err));
          }
          if h.witness.is_fenced() {
            return Poll::Ready(Err(SpiDriverErr::Fenced));
          }
          let Some(slot) = h.ticket_li.get_mut(&key) else {
            return Poll::Ready(Err(SpiDriverErr::Internal("missing ticket slot".into())));
          };
          if let Some(out) = slot.outcome.take() {
            return Poll::Ready(Ok(WaitStep::Outcome((out, slot.seq))));
          }
          if ev_fut.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Ok(WaitStep::NeedDrain));
          }
          slot.waker = Some(cx.waker().clone());
          Poll::Pending
        });
        match select(stop_tok.aborted(), timeout_at(deadline, wait_fut)).await {
          Either::Left(()) => return Err(SpiDriverErr::Fenced),
          Either::Right(Ok(Ok(WaitStep::Outcome(out)))) => {
            pending_guard.settled = true;
            break out;
          }
          Either::Right(Ok(Ok(WaitStep::NeedDrain))) => continue,
          Either::Right(Ok(Err(err))) => return Err(err),
          Either::Right(Err(_)) => return Err(SpiDriverErr::NoQuorum),
        }
      };
      drop(pending_guard);
      res
    };

    match outcome {
      Ok(res) => {
        return match res {
          Ok(Some(g)) => Ok(seq_opt.map(|s| (g, s))),
          Ok(None) => Ok(None),
          Err(err) => Err(err),
        };
      }
      Err(reason) => {
        if let Some(mapped) = map_drop_reason(host, check_preempt, reason) {
          return Err(mapped);
        }
        backoff_sleep(&mut backoff, deadline_ns, stop_tok).await?;
      }
    }
  }
}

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

fn map_drop_reason<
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

async fn backoff_sleep(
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
