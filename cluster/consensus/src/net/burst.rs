//! Bounded outbound RPC burst scheduler, jittered reconnect backoff, and sender loop.

use std::{cell::Cell, future::poll_fn, pin::Pin, rc::Rc, task::Poll, time::Duration};

use hio_ctrl::ExpBackoff;
use hio_exec::{Either, JoinHandle, select, sleep, try_spawn_local};
use hio_rpc::{CallOpts, ConnRpcClient, RpcConn, RpcErr, RpcResult};
use hio_trait::UdpDriver;

use super::{
  NodeInner,
  outbox::OutItem,
  peer::{PeerLink, ensure_conn},
};
use crate::{
  proto::{EnvelopeAck, M_ENVELOPE, SVC_WITNESS, envelope_to_wire},
  store::DurableLog,
};

const MAX_PEER_INFLIGHT: usize = 8;

struct RetireWakeGuard<C: RpcConn + 'static>(Rc<PeerLink<C>>);

impl<C: RpcConn + 'static> Drop for RetireWakeGuard<C> {
  fn drop(&mut self) {
    self.0.wake_retiring();
  }
}

struct StreamCountGuard(Rc<Cell<usize>>);

impl StreamCountGuard {
  fn enter(cnt: Rc<Cell<usize>>) -> Self {
    cnt.set(cnt.get().saturating_add(1));
    Self(cnt)
  }
}

impl Drop for StreamCountGuard {
  fn drop(&mut self) {
    self.0.set(self.0.get().saturating_sub(1));
  }
}

struct InFlightSend {
  item: OutItem,
  task: JoinHandle<RpcResult<EnvelopeAck>>,
}

struct BurstInFlightGuard<'a, C: RpcConn + 'static> {
  link: &'a PeerLink<C>,
  in_flight: Vec<InFlightSend>,
}

impl<C: RpcConn + 'static> Drop for BurstInFlightGuard<'_, C> {
  fn drop(&mut self) {
    let aborted_any = !self.in_flight.is_empty();
    for slot in self.in_flight.drain(..) {
      slot.task.abort();
    }
    if aborted_any {
      self.link.wake_retiring();
    }
  }
}

fn dispatch_send<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static>(
  inner: &NodeInner<D, L, C>,
  link: &Rc<PeerLink<C>>,
  spec: &BurstSpec<C>,
  item: OutItem,
  guard: &mut BurstInFlightGuard<'_, C>,
  state: &mut BurstState,
) {
  let client = ConnRpcClient::new(spec.conn.clone());
  let wire = envelope_to_wire(&item.env);
  let opts = CallOpts::default()
    .with_timeout(inner.cfg.rpc_timeout)
    .with_idem_key(item.idem_key);
  let wake_link = Rc::clone(link);
  let stream_guard = StreamCountGuard::enter(Rc::clone(&spec.active_streams));
  match try_spawn_local(async move {
    let _retire_wake = RetireWakeGuard(wake_link);
    let _stream_guard = stream_guard;
    client
      .unary_with_opts(SVC_WITNESS, M_ENVELOPE, &wire, opts)
      .await
  }) {
    Ok(task) => guard.in_flight.push(InFlightSend { item, task }),
    Err(_) => handle_send_outcome(inner, link, spec, Err(RpcErr::Overloaded), item, state),
  }
}

struct BurstState {
  consec_fail: u32,
  retry_items: Vec<OutItem>,
  saw_fatal_err: bool,
}

struct BurstSpec<C: RpcConn> {
  conn: C,
  conn_gen: u64,
  active_streams: Rc<Cell<usize>>,
  allow_pull: bool,
  allow_retry: bool,
}

fn handle_send_outcome<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static>(
  inner: &NodeInner<D, L, C>,
  link: &PeerLink<C>,
  spec: &BurstSpec<C>,
  res: RpcResult<EnvelopeAck>,
  item: OutItem,
  state: &mut BurstState,
) {
  match res {
    Ok(ack) if ack.ok => {
      if link.conn_gen.get() == spec.conn_gen {
        link.consec_timeouts.set(0);
      }
      state.consec_fail = 0;
      inner.update_stats(|s| {
        s.sent_envelopes = s.sent_envelopes.saturating_add(1);
      });
    }
    Err(RpcErr::Closed | RpcErr::Transport(_) | RpcErr::Draining)
      if spec.allow_retry
        && !inner.closed.get()
        && !link.is_removed()
        && !inner.is_blocked(link.peer) =>
    {
      let _ = link.invalidate_and_rotate_gen(spec.conn_gen);
      state.retry_items.push(item);
    }
    Err(RpcErr::Timeout) => {
      if link.conn_gen.get() == spec.conn_gen {
        let timeouts = link.consec_timeouts.get().saturating_add(1);
        link.consec_timeouts.set(timeouts);
        if timeouts >= 2
          && link.has_endpoints()
          && !inner.closed.get()
          && !link.is_removed()
          && !inner.is_blocked(link.peer)
        {
          // Evict stale half-open connections after consecutive timeouts even for single-endpoint
          // peers (e.g. a peer restarted on the same address without sending CONNECTION_CLOSE).
          let _ = link.invalidate_and_rotate_gen(spec.conn_gen);
          if spec.allow_retry {
            state.retry_items.push(item);
            return;
          }
        }
      }
      state.consec_fail = 0;
      inner.update_stats(|s| {
        s.dropped_envelopes = s.dropped_envelopes.saturating_add(1);
      });
    }
    Err(
      RpcErr::Overloaded
      | RpcErr::StreamLimit
      | RpcErr::Canceled
      | RpcErr::Status { .. }
      | RpcErr::Codec(_),
    )
    | Ok(_) => {
      if link.conn_gen.get() == spec.conn_gen {
        link.consec_timeouts.set(0);
      }
      state.consec_fail = 0;
      inner.update_stats(|s| {
        s.dropped_envelopes = s.dropped_envelopes.saturating_add(1);
      });
    }
    Err(RpcErr::Closed | RpcErr::Transport(_) | RpcErr::Draining) => {
      let _ = link.invalidate_and_rotate_gen(spec.conn_gen);
      inner.update_stats(|s| {
        s.dropped_envelopes = s.dropped_envelopes.saturating_add(1);
      });
      state.consec_fail = state.consec_fail.saturating_add(1);
      state.saw_fatal_err = true;
    }
  }
}

async fn send_burst<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static>(
  inner: &NodeInner<D, L, C>,
  link: &Rc<PeerLink<C>>,
  spec: BurstSpec<C>,
  initial: Vec<OutItem>,
  consec_fail: u32,
) -> BurstState {
  let mut state = BurstState {
    consec_fail,
    retry_items: Vec::new(),
    saw_fatal_err: false,
  };
  let mut guard = BurstInFlightGuard {
    link,
    in_flight: Vec::with_capacity(initial.len().min(MAX_PEER_INFLIGHT)),
  };
  for item in initial {
    dispatch_send(inner, link, &spec, item, &mut guard, &mut state);
  }
  poll_fn(|cx| {
    if inner.closed.get() || link.is_removed() {
      for slot in guard.in_flight.drain(..) {
        slot.task.abort();
      }
      return Poll::Ready(());
    }
    loop {
      let mut progressed = false;
      let mut idx = 0;
      while idx < guard.in_flight.len() {
        match Pin::new(&mut guard.in_flight[idx].task).poll(cx) {
          Poll::Ready(res) => {
            let slot = guard.in_flight.swap_remove(idx);
            progressed = true;
            let rpc_res = match res {
              Ok(r) => r,
              Err(_) => Err(RpcErr::Canceled),
            };
            handle_send_outcome(inner, link, &spec, rpc_res, slot.item, &mut state);
          }
          Poll::Pending => idx += 1,
        }
      }
      let can_pull = spec.allow_pull
        && state.retry_items.is_empty()
        && !state.saw_fatal_err
        && link.conn_gen.get() == spec.conn_gen
        && !inner.closed.get()
        && !link.is_removed()
        && !inner.is_blocked(link.peer);
      if can_pull && guard.in_flight.len() < MAX_PEER_INFLIGHT {
        if let Some(next_item) = link.pop() {
          dispatch_send(inner, link, &spec, next_item, &mut guard, &mut state);
          progressed = true;
        } else {
          link.outbox.borrow_mut().set_waker(cx.waker());
        }
      }
      if !progressed {
        break;
      }
    }
    if guard.in_flight.is_empty() {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  })
  .await;
  state
}

async fn backoff_sleep<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static>(
  inner: &NodeInner<D, L, C>,
  link: &PeerLink<C>,
  consec_fail: u32,
) -> bool {
  let cap = Duration::from_millis(500);
  let base = inner
    .cfg
    .reconnect_backoff
    .clamp(Duration::from_millis(20), cap);
  let attempt = consec_fail.saturating_sub(1).min(30);
  let delay = ExpBackoff::from_duration(base, cap).equal_jitter_delay(attempt);
  matches!(
    select(
      sleep(delay),
      select(inner.wait_shutdown(), link.wait_removed()),
    )
    .await,
    Either::Right(_)
  )
}

struct ActiveTaskGuard<'a, D: UdpDriver, L: DurableLog, C: RpcConn> {
  inner: &'a NodeInner<D, L, C>,
  link: &'a PeerLink<C>,
}

impl<D: UdpDriver, L: DurableLog, C: RpcConn> Drop for ActiveTaskGuard<'_, D, L, C> {
  fn drop(&mut self) {
    self
      .inner
      .active_peer_tasks
      .set(self.inner.active_peer_tasks.get().saturating_sub(1));
    self.link.finished.set(true);
  }
}

pub(super) async fn peer_sender_loop<
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  C: RpcConn + 'static,
>(
  inner: Rc<NodeInner<D, L, C>>,
  link: Rc<PeerLink<C>>,
) {
  inner
    .active_peer_tasks
    .set(inner.active_peer_tasks.get().saturating_add(1));
  let _guard = ActiveTaskGuard {
    inner: &inner,
    link: &link,
  };
  let mut consec_fail = 0_u32;
  while let Some(item) = link.wait_item(&inner.closed).await {
    if inner.closed.get() || link.is_removed() {
      break;
    }
    if inner.is_blocked(link.peer) {
      link.invalidate_conn();
      inner.update_stats(|s| {
        s.dropped_envelopes = s.dropped_envelopes.saturating_add(1);
      });
      continue;
    }
    let Some((conn, conn_gen, active_streams)) = ensure_conn(&inner, &link).await else {
      if inner.closed.get() || link.is_removed() {
        break;
      }
      if !inner.is_blocked(link.peer) {
        inner.update_stats(|s| {
          s.dropped_envelopes = s.dropped_envelopes.saturating_add(1);
        });
        consec_fail = consec_fail.saturating_add(1);
        if backoff_sleep(&inner, &link, consec_fail).await {
          break;
        }
      }
      continue;
    };
    let spec = BurstSpec {
      conn,
      conn_gen,
      active_streams,
      allow_pull: true,
      allow_retry: true,
    };
    let mut state = match select(
      send_burst(&inner, &link, spec, vec![item], consec_fail),
      select(inner.wait_shutdown(), link.wait_removed()),
    )
    .await
    {
      Either::Left(s) => s,
      Either::Right(_) => break,
    };
    consec_fail = state.consec_fail;
    if inner.closed.get() || link.is_removed() {
      break;
    }
    if !state.retry_items.is_empty() {
      if let Some((fresh_conn, retry_gen, retry_active)) = ensure_conn(&inner, &link).await {
        let retry_spec = BurstSpec {
          conn: fresh_conn,
          conn_gen: retry_gen,
          active_streams: retry_active,
          allow_pull: false,
          allow_retry: false,
        };
        let retry_state = match select(
          send_burst(&inner, &link, retry_spec, state.retry_items, consec_fail),
          select(inner.wait_shutdown(), link.wait_removed()),
        )
        .await
        {
          Either::Left(s) => s,
          Either::Right(_) => break,
        };
        consec_fail = retry_state.consec_fail;
        state.saw_fatal_err |= retry_state.saw_fatal_err;
      } else {
        if inner.closed.get() || link.is_removed() {
          break;
        }
        if !inner.is_blocked(link.peer) {
          let cnt = state.retry_items.len() as u64;
          inner.update_stats(|s| {
            s.dropped_envelopes = s.dropped_envelopes.saturating_add(cnt);
          });
          consec_fail = consec_fail.saturating_add(1);
          state.saw_fatal_err = true;
        }
      }
    }
    if inner.closed.get() || link.is_removed() {
      break;
    }
    if state.saw_fatal_err && backoff_sleep(&inner, &link, consec_fail).await {
      break;
    }
  }
  let _ = link.clear_queue();
  if let Some(c) = link.take_conn() {
    inner.transport.close_conn(c).await;
  }
}
