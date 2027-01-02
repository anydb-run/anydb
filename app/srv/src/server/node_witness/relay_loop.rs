//! Fair witness relay event loop, bounded task tracking, and ordered shutdown (`CS1_28`).

use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_cluster_consensus::{
  DriverErr as ConsensusDriverErr, HioFsDurableLog,
  lease_sm::{
    host::{TAG_TOPO, WitnessLeaseHost},
    rpc::{LeaseRpcResp, WireLeaseErr},
  },
};
use anydb_net::Shutdown;
use anydb_spi_cluster::{
  DriverErr as SpiDriverErr, DriverResult as SpiDriverResult, ProposalTicket, Slot as SpiSlot,
  ValueKey as SpiValueKey,
};
use anydb_spi_type::NodeId as SpiNodeId;
use hio::PlatDriver;
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_ctrl::ExpBackoff;
use hio_exec::{Either, cold_pin, select, sleep, timeout, try_spawn_local_in};
use hio_sync::{AbortSource, AbortToken, Gate, Notify, Semaphore};
use quepaxa_io::ConsensusErr;

use super::{
  ActiveWitnessNode, WitnessPeerConn,
  ctrl::exec_witness_ctrl,
  relay::{
    self, LeaseOpReq, RelayTopoSink, TopoProposeReq, WitnessCoreExtHandler, WitnessRelayMesh,
  },
};
use crate::{
  error::{Error, Result},
  server::{bootstrap::ListenerHandle, node_topo::WitnessTopoHooks, sched::BACKGROUND_GROUP},
};

const MAX_INFLIGHT_RELAY_TASKS: usize = 2048;
const KV_LEASE_SHUTDOWN_BUDGET: Duration = Duration::from_millis(1_200);

fn send_dispatch_reply<T: Send>(op: &str, reply: MAsyncTx<mpmc::One<T>>, val: T) {
  if reply.try_send(val).is_err() {
    log::warn!("witness `{op}` reply channel closed before completion");
  }
}

async fn propose_topo_with_retry(
  witness: &ActiveWitnessNode,
  stop: &Shutdown,
  abort_tok: &AbortToken,
  payload: Vec<u8>,
) -> SpiDriverResult<ProposalTicket> {
  const RETRY_BUDGET: Duration = Duration::from_secs(5);
  const TOPO_RETRY_BACKOFF: ExpBackoff = ExpBackoff::new(2_000, 128_000, 6);
  let dl = Instant::now() + RETRY_BUDGET;
  let mut backoff = TOPO_RETRY_BACKOFF.state();
  loop {
    match select(
      select(stop.wait(), abort_tok.aborted()),
      witness.propose(payload.clone()),
    )
    .await
    {
      Either::Left(_) => return Err(SpiDriverErr::Fenced),
      Either::Right(Ok((key, slot))) => {
        return Ok(ProposalTicket {
          key: SpiValueKey {
            origin: SpiNodeId(key.origin.0),
            incarnation: key.incarnation,
            seq: key.seq,
          },
          slot: SpiSlot(slot.0),
        });
      }
      Either::Right(Err(ConsensusDriverErr::Consensus(
        ConsensusErr::ReconfigInProgress | ConsensusErr::PipelineFull { .. },
      ))) => {
        let rem = dl.saturating_duration_since(Instant::now());
        if rem.is_zero() {
          return Err(SpiDriverErr::NoQuorum);
        }
        let step = backoff.next_equal_jitter().min(rem);
        if matches!(
          select(select(stop.wait(), abort_tok.aborted()), sleep(step)).await,
          Either::Left(_)
        ) {
          return Err(SpiDriverErr::Fenced);
        }
      }
      Either::Right(Err(err)) => return Err(SpiDriverErr::from(err)),
    }
  }
}

enum RelayEvent {
  Stopped,
  Notify,
  Topo(Option<TopoProposeReq>),
  Lease(Option<LeaseOpReq>),
}

async fn next_relay_event(
  event_stop: &Shutdown,
  event_notify: &Notify,
  topo_req_rx: &MAsyncRx<mpmc::Ring<TopoProposeReq>>,
  lease_req_rx: &MAsyncRx<mpmc::Ring<LeaseOpReq>>,
  turn: &mut usize,
) -> RelayEvent {
  let mut stop_fut = pin!(event_stop.wait());
  let mut notify_fut = pin!(event_notify.notified());
  let mut topo_fut = pin!(topo_req_rx.recv());
  let mut lease_fut = pin!(lease_req_rx.recv());
  let start = *turn;
  poll_fn(|cx| {
    if stop_fut.as_mut().poll(cx).is_ready() {
      return Poll::Ready(RelayEvent::Stopped);
    }
    for offset in 0..3 {
      let idx = (start + offset) % 3;
      match idx {
        0 => {
          if notify_fut.as_mut().poll(cx).is_ready() {
            *turn = (idx + 1) % 3;
            return Poll::Ready(RelayEvent::Notify);
          }
        }
        1 => {
          if let Poll::Ready(res) = topo_fut.as_mut().poll(cx) {
            *turn = (idx + 1) % 3;
            return Poll::Ready(RelayEvent::Topo(res.ok()));
          }
        }
        _ => {
          if let Poll::Ready(res) = lease_fut.as_mut().poll(cx) {
            *turn = (idx + 1) % 3;
            return Poll::Ready(RelayEvent::Lease(res.ok()));
          }
        }
      }
    }
    Poll::Pending
  })
  .await
}

pub(super) async fn spawn_witness_loops(
  witness: Rc<ActiveWitnessNode>,
  relay_mesh: WitnessRelayMesh,
  ext_handler: Rc<WitnessCoreExtHandler>,
  topo_hooks: WitnessTopoHooks,
  topo_handle: ListenerHandle,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  type Host =
    WitnessLeaseHost<PlatDriver, HioFsDurableLog<PlatDriver>, RelayTopoSink, WitnessPeerConn>;
  let sink = RelayTopoSink {
    hooks: topo_hooks.clone(),
  };
  let host = Rc::new(RefCell::new(Host::new(Rc::clone(&witness), sink)));
  Host::drain_events_async(&host).await;

  let event_notify = witness.event_notify();
  let relay_stop = Shutdown::new();
  let (event_stop, propose_stop, host_loop) = (relay_stop.clone(), stop.clone(), Rc::clone(&host));
  let stopped_tx = relay_mesh.stopped_tx_slot.try_recv().ok();
  let (ext_clear, loop_witness) = (Rc::clone(&ext_handler), Rc::clone(&witness));
  let event_relay = relay_mesh.clone();

  let event_handle = try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      let _stop_guard = stopped_tx;
      let abort_src = AbortSource::new();
      let stop_tok = abort_src.token();
      let task_gate = Rc::new(Gate::new());
      let inflight_sem = Rc::new(Semaphore::new(MAX_INFLIGHT_RELAY_TASKS));
      let mut turn = 0_usize;
      loop {
        match next_relay_event(
          &event_stop,
          &event_notify,
          &event_relay.topo_req_rx,
          &event_relay.lease_req_rx,
          &mut turn,
        )
        .await
        {
          RelayEvent::Stopped | RelayEvent::Topo(None) | RelayEvent::Lease(None) => break,
          RelayEvent::Notify => {
            Host::drain_events_async(&host_loop).await;
            let sf = topo_hooks.clone();
            Host::maybe_compact(&host_loop, &stop_tok, true, move || sf.encode_snapshot());
          }
          RelayEvent::Topo(Some((topo_payload, reply))) => {
            let Ok(permit) = inflight_sem.try_acquire_owned(1) else {
              log::warn!("witness topo_propose inflight limit reached");
              send_dispatch_reply("topo_propose_full", reply, Err(SpiDriverErr::NoQuorum));
              continue;
            };
            let Ok(guard) = task_gate.enter_owned() else {
              send_dispatch_reply("topo_propose_closed", reply, Err(SpiDriverErr::Fenced));
              break;
            };
            let (w, h, s, hooks, sr) = (
              Rc::clone(&loop_witness),
              Rc::clone(&host_loop),
              propose_stop.clone(),
              topo_hooks.clone(),
              stop_tok.clone(),
            );
            let reply_slot = Rc::new(Cell::new(Some(reply)));
            let task_reply = Rc::clone(&reply_slot);
            if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
              let _permit = permit;
              let _guard = guard;
              let reply = task_reply.take();
              let mut tagged = Vec::with_capacity(1 + topo_payload.len());
              tagged.push(TAG_TOPO);
              tagged.extend_from_slice(&topo_payload);
              let res = propose_topo_with_retry(&w, &s, &sr, tagged).await;
              Host::drain_events_async(&h).await;
              Host::maybe_compact(&h, &sr, true, move || hooks.encode_snapshot());
              if let Some(tx) = reply {
                send_dispatch_reply("topo_propose", tx, res);
              }
            }) {
              log::warn!("failed to spawn witness topo propose task: {err}");
              if let Some(tx) = reply_slot.take() {
                send_dispatch_reply("topo_propose_rejected", tx, Err(SpiDriverErr::Fenced));
              }
            }
          }
          RelayEvent::Lease(Some((op, reply, cancel_rx))) => {
            if cancel_rx.is_closed() {
              log::debug!("witness `lease_op` canceled before dispatch");
              continue;
            }
            let Ok(permit) = inflight_sem.try_acquire_owned(1) else {
              log::warn!("witness lease_op inflight limit reached");
              relay::send_lease_reply(
                reply,
                LeaseRpcResp::Err(WireLeaseErr::NoQuorum),
                cancel_rx.is_closed(),
              );
              continue;
            };
            let Ok(guard) = task_gate.enter_owned() else {
              relay::send_lease_reply(
                reply,
                LeaseRpcResp::Err(WireLeaseErr::NoQuorum),
                cancel_rx.is_closed(),
              );
              break;
            };
            let (h, hooks, sr) = (Rc::clone(&host_loop), topo_hooks.clone(), stop_tok.clone());
            let reply_slot = Rc::new(Cell::new(Some(reply)));
            let (task_reply, task_cancel) = (Rc::clone(&reply_slot), cancel_rx.clone());
            if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
              let _permit = permit;
              let _guard = guard;
              let reply = task_reply.take();
              let req_abort = sr.child();
              let req_tok = req_abort.token();
              let resp =
                relay::race_cancel(&req_abort, &task_cancel, Host::execute_op(&h, op, &req_tok))
                  .await;
              Host::drain_events_async(&h).await;
              Host::maybe_compact(&h, &sr, true, move || hooks.encode_snapshot());
              if let Some(tx) = reply {
                if let Some(resp) = resp {
                  relay::send_lease_reply(tx, resp, task_cancel.is_closed());
                } else {
                  log::debug!("witness `lease_op` canceled by client");
                }
              }
            }) {
              log::warn!("failed to spawn witness lease op task: {err}");
              if let Some(tx) = reply_slot.take() {
                relay::send_lease_reply(
                  tx,
                  LeaseRpcResp::Err(WireLeaseErr::NoQuorum),
                  cancel_rx.is_closed(),
                );
              }
            }
          }
        }
      }
      // Strict ordered teardown: stop receiving -> abort -> await child tasks -> drain.
      abort_src.abort();
      task_gate.close().await;
      Host::wait_compact_idle(&host_loop).await;
      drop(_stop_guard);
      while let Ok((_payload, reply)) = event_relay.topo_req_rx.try_recv() {
        send_dispatch_reply("topo_propose_drain", reply, Err(SpiDriverErr::Fenced));
      }
      while let Ok((_op, reply, cancel_rx)) = event_relay.lease_req_rx.try_recv() {
        relay::send_lease_reply(
          reply,
          LeaseRpcResp::Err(WireLeaseErr::NoQuorum),
          cancel_rx.is_closed(),
        );
      }
      *ext_clear.topo_hooks.borrow_mut() = None;
      Ok::<(), Error>(())
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn witness relay loop: {err}")))?;

  let (ctrl_stop, ctrl_witness, ctrl_rx) = (
    stop.clone(),
    Rc::clone(&witness),
    relay_mesh.ctrl_rx.clone(),
  );
  let ctrl_handle = try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      loop {
        match select(ctrl_stop.wait(), ctrl_rx.recv()).await {
          Either::Left(()) | Either::Right(Err(_)) => break,
          Either::Right(Ok(cmd)) => {
            if matches!(
              select(ctrl_stop.wait(), exec_witness_ctrl(&ctrl_witness, cmd)).await,
              Either::Left(())
            ) {
              break;
            }
          }
        }
      }
      while let Ok(cmd) = ctrl_rx.try_recv() {
        drop(cmd);
      }
      Ok::<(), Error>(())
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn witness control loop: {err}")))?;

  let task_stop = stop.clone();
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      task_stop.wait().await;
      let mut kv_waiters = Vec::new();
      while let Ok(rx) = relay_mesh.kv_reg_rx.try_recv() {
        kv_waiters.push(rx);
      }
      if !kv_waiters.is_empty() {
        let dl = Instant::now() + KV_LEASE_SHUTDOWN_BUDGET;
        for rx in kv_waiters {
          let rem = dl.saturating_duration_since(Instant::now());
          if rem.is_zero() {
            break;
          }
          match timeout(rem, rx.recv()).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
              log::debug!("witness kv waiter closed during shutdown: {err}");
            }
            Err(err) => {
              log::debug!("witness kv waiter shutdown timed out: {err}");
              break;
            }
          }
        }
      }
      relay_stop.trigger();
      for (name, res) in [
        ("event", event_handle.await),
        ("ctrl", ctrl_handle.await),
        ("topo", topo_handle.await),
      ] {
        match res {
          Ok(Ok(())) => {}
          Ok(Err(err)) => log::warn!("witness {name} loop exited with error: {err}"),
          Err(err) => log::warn!("witness {name} loop failed: {err}"),
        }
      }
      witness.shutdown().await;
      drop(witness);
      Ok(())
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn witness lifecycle loop: {err}")))
}
