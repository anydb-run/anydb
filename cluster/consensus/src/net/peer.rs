//! Outbound peer link state, bounded FIFO queue, reconnect logic, and sender loop.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  future::{Future, poll_fn},
  net::SocketAddr,
  pin::Pin,
  rc::Rc,
  task::{Poll, Waker},
  time::Duration,
};

use hio::{
  Either, select,
  time::{sleep, timeout},
};
use hio_quic_plain::PlainConn;
use hio_rpc::{CallOpts, RpcClient, RpcErr, RpcResult};
use hio_sync::AbortSource;
use hio_trait::UdpDriver;
use memento_hash::NodeId;
use quepaxa_io::{Envelope, Msg};

use crate::{
  net::NodeInner,
  proto::{EnvelopeAck, M_ENVELOPE, SVC_WITNESS, envelope_to_wire},
  spool::SnapSpoolStore,
};

pub(super) struct OutItem {
  pub(super) idem_key: u64,
  pub(super) approx_bytes: usize,
  pub(super) env: Envelope,
}

pub(super) struct PeerOutbox {
  ctrl_queue: VecDeque<OutItem>,
  catchup_queue: VecDeque<OutItem>,
  pub(super) ctrl_bytes: usize,
  pub(super) catchup_bytes: usize,
  pub(super) queued_bytes: usize,
  ctrl_burst: u8,
  waker: Option<Waker>,
}

const MAX_CTRL_BURST: u8 = 8;
const MAX_PEER_INFLIGHT: usize = 8;

type SendFut = Pin<Box<dyn Future<Output = RpcResult<EnvelopeAck>>>>;

struct InFlightSend {
  item: OutItem,
  fut: SendFut,
}

fn coalesce_ctrl(box_mut: &mut PeerOutbox, item: &OutItem) -> bool {
  match &item.env.msg {
    Msg::Heartbeat { .. } => {
      let mut idx = 0;
      while idx < box_mut.ctrl_queue.len() {
        if matches!(box_mut.ctrl_queue[idx].env.msg, Msg::Heartbeat { .. }) {
          if let Some(old) = box_mut.ctrl_queue.remove(idx) {
            box_mut.ctrl_bytes = box_mut.ctrl_bytes.saturating_sub(old.approx_bytes);
          }
        } else {
          idx += 1;
        }
      }
      true
    }
    Msg::CatchUpReq { from_slot } => {
      let mut idx = 0;
      while idx < box_mut.ctrl_queue.len() {
        if matches!(
          box_mut.ctrl_queue[idx].env.msg,
          Msg::CatchUpReq { from_slot: old } if old <= *from_slot
        ) {
          if let Some(old) = box_mut.ctrl_queue.remove(idx) {
            box_mut.ctrl_bytes = box_mut.ctrl_bytes.saturating_sub(old.approx_bytes);
          }
        } else {
          idx += 1;
        }
      }
      true
    }
    Msg::RecordReq {
      slot,
      step,
      cfg_epoch,
      req_incarnation,
      ..
    } => {
      if box_mut.ctrl_queue.iter().any(|existing| {
        matches!(
          existing.env.msg,
          Msg::Decided { slot: d_slot, .. } if d_slot == *slot
        )
      }) {
        return false;
      }
      let mut idx = 0;
      while idx < box_mut.ctrl_queue.len() {
        if let Msg::RecordReq {
          slot: o_slot,
          step: o_step,
          cfg_epoch: o_ep,
          req_incarnation: o_inc,
          ..
        } = &box_mut.ctrl_queue[idx].env.msg
          && *o_slot == *slot
        {
          if (*o_ep, *o_inc, *o_step) >= (*cfg_epoch, *req_incarnation, *step) {
            return false;
          }
          if let Some(old) = box_mut.ctrl_queue.remove(idx) {
            box_mut.ctrl_bytes = box_mut.ctrl_bytes.saturating_sub(old.approx_bytes);
          }
        } else {
          idx += 1;
        }
      }
      true
    }
    Msg::Decided { slot, .. } => {
      if box_mut.ctrl_queue.iter().any(|existing| {
        matches!(
          existing.env.msg,
          Msg::Decided { slot: d_slot, .. } if d_slot == *slot
        )
      }) {
        return false;
      }
      let mut idx = 0;
      while idx < box_mut.ctrl_queue.len() {
        if matches!(
          box_mut.ctrl_queue[idx].env.msg,
          Msg::RecordReq { slot: o_slot, .. } if o_slot == *slot
        ) {
          if let Some(old) = box_mut.ctrl_queue.remove(idx) {
            box_mut.ctrl_bytes = box_mut.ctrl_bytes.saturating_sub(old.approx_bytes);
          }
        } else {
          idx += 1;
        }
      }
      true
    }
    _ => true,
  }
}

fn has_covered_catchup(box_mut: &PeerOutbox, item: &OutItem) -> bool {
  match &item.env.msg {
    Msg::CatchUpReply {
      entry_li,
      snap_slot: None,
    } if !entry_li.is_empty() => {
      let first_s = entry_li[0].0;
      let last_s = entry_li[entry_li.len() - 1].0;
      box_mut.catchup_queue.iter().any(|existing| {
        matches!(
          &existing.env.msg,
          Msg::CatchUpReply {
            entry_li: q_li,
            snap_slot: None,
          } if !q_li.is_empty() && q_li[0].0 <= first_s && q_li[q_li.len() - 1].0 >= last_s
        )
      })
    }
    Msg::CatchUpReply {
      snap_slot: Some(s), ..
    } => box_mut.catchup_queue.iter().any(|existing| {
      matches!(
        existing.env.msg,
        Msg::CatchUpReply {
          snap_slot: Some(q_s),
          ..
        } if q_s >= *s
      )
    }),
    _ => false,
  }
}

pub(super) type PeerConnSlot<D> = RefCell<Option<(u64, PlainConn<D>)>>;

pub(super) struct PeerLink<D: UdpDriver> {
  pub(super) peer: NodeId,
  pub(super) addr: RefCell<Option<SocketAddr>>,
  conn_gen: Cell<u64>,
  pub(super) conn: PeerConnSlot<D>,
  pub(super) outbox: RefCell<PeerOutbox>,
  total_outbox_bytes: Rc<Cell<usize>>,
  removed: Cell<bool>,
  finished: Cell<bool>,
  abort_src: AbortSource,
}

impl<D: UdpDriver + 'static> PeerLink<D> {
  pub(super) fn new(peer: NodeId, total_outbox_bytes: Rc<Cell<usize>>) -> Self {
    Self {
      peer,
      addr: RefCell::new(None),
      conn_gen: Cell::new(0),
      conn: RefCell::new(None),
      outbox: RefCell::new(PeerOutbox {
        ctrl_queue: VecDeque::new(),
        catchup_queue: VecDeque::new(),
        ctrl_bytes: 0,
        catchup_bytes: 0,
        queued_bytes: 0,
        ctrl_burst: 0,
        waker: None,
      }),
      total_outbox_bytes,
      removed: Cell::new(false),
      finished: Cell::new(false),
      abort_src: AbortSource::new(),
    }
  }

  #[inline]
  pub(super) fn is_removed(&self) -> bool {
    self.removed.get()
  }

  #[inline]
  pub(super) fn is_finished(&self) -> bool {
    self.finished.get()
  }

  pub(super) async fn wait_removed(&self) {
    self.abort_src.aborted().await;
  }

  pub(super) fn mark_removed(&self) -> usize {
    self.removed.set(true);
    self.conn_gen.set(self.conn_gen.get().wrapping_add(1));
    self.abort_src.abort();
    let dropped = self.clear_queue();
    self.wake();
    dropped
  }

  pub(super) fn wake(&self) {
    if let Some(w) = self.outbox.borrow_mut().waker.take() {
      w.wake();
    }
  }

  pub(super) fn set_addr(&self, addr: SocketAddr) {
    if self.removed.get() {
      return;
    }
    let changed = {
      let mut slot = self.addr.borrow_mut();
      let c = *slot != Some(addr);
      *slot = Some(addr);
      c
    };
    if changed {
      self.conn_gen.set(self.conn_gen.get().wrapping_add(1));
      let _ = self.conn.borrow_mut().take();
      self.wake();
    }
  }

  pub(super) fn invalidate_conn(&self) {
    self.conn_gen.set(self.conn_gen.get().wrapping_add(1));
    let _ = self.conn.borrow_mut().take();
  }

  fn sync_total_bytes(&self, prev: usize, next: usize) {
    let total = self
      .total_outbox_bytes
      .get()
      .saturating_sub(prev)
      .saturating_add(next);
    self.total_outbox_bytes.set(total);
  }

  pub(super) fn clear_queue(&self) -> usize {
    let mut box_mut = self.outbox.borrow_mut();
    let prev = box_mut.queued_bytes;
    let dropped = box_mut
      .ctrl_queue
      .len()
      .saturating_add(box_mut.catchup_queue.len());
    box_mut.ctrl_queue.clear();
    box_mut.catchup_queue.clear();
    box_mut.ctrl_bytes = 0;
    box_mut.catchup_bytes = 0;
    box_mut.queued_bytes = 0;
    box_mut.ctrl_burst = 0;
    drop(box_mut);
    self.sync_total_bytes(prev, 0);
    dropped
  }

  pub(super) fn push(&self, item: OutItem, max_bytes: usize) -> (usize, usize) {
    if self.removed.get() {
      return (1, 0);
    }
    let mut box_mut = self.outbox.borrow_mut();
    let prev = box_mut.queued_bytes;
    let mut dropped = 0_usize;
    if matches!(item.env.msg, Msg::CatchUpReply { .. }) {
      if has_covered_catchup(&box_mut, &item) {
        return (0, box_mut.queued_bytes);
      }
      // Preserve queued catch-up slices at the head and always allow a single
      // oversized CatchUpReply into an empty catch-up lane.
      if !box_mut.catchup_queue.is_empty()
        && box_mut.catchup_bytes.saturating_add(item.approx_bytes) > max_bytes
      {
        let cur = box_mut.queued_bytes;
        return (1, cur);
      }
      box_mut.catchup_bytes = box_mut.catchup_bytes.saturating_add(item.approx_bytes);
      box_mut.catchup_queue.push_back(item);
    } else {
      if !coalesce_ctrl(&mut box_mut, &item) {
        return (0, box_mut.queued_bytes);
      }
      let max_b = max_bytes.max(item.approx_bytes);
      while !box_mut.ctrl_queue.is_empty()
        && box_mut.ctrl_bytes.saturating_add(item.approx_bytes) > max_b
      {
        if let Some(old) = box_mut.ctrl_queue.pop_front() {
          box_mut.ctrl_bytes = box_mut.ctrl_bytes.saturating_sub(old.approx_bytes);
          dropped += 1;
        }
      }
      box_mut.ctrl_bytes = box_mut.ctrl_bytes.saturating_add(item.approx_bytes);
      box_mut.ctrl_queue.push_back(item);
    }
    box_mut.queued_bytes = box_mut.ctrl_bytes.saturating_add(box_mut.catchup_bytes);
    let cur = box_mut.queued_bytes;
    let waker = box_mut.waker.take();
    drop(box_mut);
    self.sync_total_bytes(prev, cur);
    if let Some(w) = waker {
      w.wake();
    }
    (dropped, cur)
  }

  fn pop(&self) -> Option<OutItem> {
    let mut box_mut = self.outbox.borrow_mut();
    let prev = box_mut.queued_bytes;
    let take_catchup = !box_mut.catchup_queue.is_empty()
      && (box_mut.ctrl_queue.is_empty() || box_mut.ctrl_burst >= MAX_CTRL_BURST);
    let item = if take_catchup {
      box_mut.ctrl_burst = 0;
      let item = box_mut.catchup_queue.pop_front()?;
      box_mut.catchup_bytes = box_mut.catchup_bytes.saturating_sub(item.approx_bytes);
      item
    } else {
      let item = box_mut.ctrl_queue.pop_front()?;
      box_mut.ctrl_bytes = box_mut.ctrl_bytes.saturating_sub(item.approx_bytes);
      box_mut.ctrl_burst = box_mut.ctrl_burst.saturating_add(1);
      item
    };
    box_mut.queued_bytes = box_mut.ctrl_bytes.saturating_add(box_mut.catchup_bytes);
    let next = box_mut.queued_bytes;
    drop(box_mut);
    self.sync_total_bytes(prev, next);
    Some(item)
  }

  fn set_waker(&self, waker: &Waker) {
    let mut box_mut = self.outbox.borrow_mut();
    match &mut box_mut.waker {
      Some(existing) if existing.will_wake(waker) => {}
      Some(existing) => existing.clone_from(waker),
      None => box_mut.waker = Some(waker.clone()),
    }
  }

  async fn wait_item(&self, closed: &Cell<bool>) -> Option<OutItem> {
    poll_fn(|cx| {
      if closed.get() || self.removed.get() {
        return Poll::Ready(None);
      }
      if let Some(item) = self.pop() {
        return Poll::Ready(Some(item));
      }
      self.outbox.borrow_mut().waker = Some(cx.waker().clone());
      Poll::Pending
    })
    .await
  }
}

pub(super) async fn ensure_conn<D: UdpDriver + 'static, S: SnapSpoolStore>(
  inner: &NodeInner<D, S>,
  link: &PeerLink<D>,
) -> Option<PlainConn<D>> {
  if inner.closed.get() || link.is_removed() || inner.is_blocked(link.peer) {
    return None;
  }
  let cur_gen = link.conn_gen.get();
  if let Some((gen_id, conn)) = link.conn.borrow().as_ref()
    && *gen_id == cur_gen
  {
    return Some(conn.clone());
  }
  let addr = (*link.addr.borrow())?;
  let dialed = match select(
    timeout(inner.cfg.connect_timeout, inner.client_ep.connect(addr)),
    select(inner.wait_shutdown(), link.wait_removed()),
  )
  .await
  {
    Either::Left(Ok(Ok(conn))) => conn,
    _ => return None,
  };
  if inner.closed.get()
    || link.is_removed()
    || inner.is_blocked(link.peer)
    || link.conn_gen.get() != cur_gen
  {
    dialed.close().await;
    return None;
  }
  *link.conn.borrow_mut() = Some((cur_gen, dialed.clone()));
  Some(dialed)
}

fn start_send<D: UdpDriver + 'static, S: SnapSpoolStore>(
  conn: &PlainConn<D>,
  inner: &NodeInner<D, S>,
  item: OutItem,
) -> InFlightSend {
  let client = RpcClient::new(conn.clone());
  let wire = envelope_to_wire(&item.env);
  let opts = CallOpts::default()
    .with_timeout(inner.cfg.rpc_timeout)
    .with_idem_key(item.idem_key);
  let fut = Box::pin(async move {
    client
      .unary_with_opts(SVC_WITNESS, M_ENVELOPE, &wire, opts)
      .await
  });
  InFlightSend { item, fut }
}

struct BurstState {
  consec_fail: u32,
  retry_items: Vec<OutItem>,
  saw_fatal_err: bool,
}

impl BurstState {
  fn new(consec_fail: u32) -> Self {
    Self {
      consec_fail,
      retry_items: Vec::new(),
      saw_fatal_err: false,
    }
  }
}

struct BurstSpec<D: UdpDriver> {
  conn: PlainConn<D>,
  conn_gen: u64,
  allow_pull: bool,
  allow_retry: bool,
}

fn handle_send_outcome<D: UdpDriver + 'static, S: SnapSpoolStore>(
  inner: &NodeInner<D, S>,
  link: &PeerLink<D>,
  res: RpcResult<EnvelopeAck>,
  item: OutItem,
  allow_retry: bool,
  state: &mut BurstState,
) {
  match res {
    Ok(ack) if ack.ok => {
      state.consec_fail = 0;
      inner.update_stats(|s| {
        s.sent_envelopes = s.sent_envelopes.saturating_add(1);
      });
    }
    Err(RpcErr::Closed | RpcErr::Transport(_) | RpcErr::Draining)
      if allow_retry
        && !inner.closed.get()
        && !link.is_removed()
        && !inner.is_blocked(link.peer) =>
    {
      link.invalidate_conn();
      state.retry_items.push(item);
    }
    Err(RpcErr::Timeout) | Ok(_) | Err(RpcErr::Status { .. } | RpcErr::Codec(_)) => {
      state.consec_fail = 0;
      inner.update_stats(|s| {
        s.dropped_envelopes = s.dropped_envelopes.saturating_add(1);
      });
    }
    Err(_) => {
      link.invalidate_conn();
      inner.update_stats(|s| {
        s.dropped_envelopes = s.dropped_envelopes.saturating_add(1);
      });
      state.consec_fail = state.consec_fail.saturating_add(1);
      state.saw_fatal_err = true;
    }
  }
}

async fn send_burst<D: UdpDriver + 'static, S: SnapSpoolStore>(
  inner: &NodeInner<D, S>,
  link: &PeerLink<D>,
  spec: BurstSpec<D>,
  initial: Vec<OutItem>,
  consec_fail: u32,
) -> BurstState {
  let mut in_flight: Vec<InFlightSend> = initial
    .into_iter()
    .map(|item| start_send(&spec.conn, inner, item))
    .collect();
  let mut state = BurstState::new(consec_fail);
  poll_fn(|cx| {
    if inner.closed.get() || link.is_removed() {
      in_flight.clear();
      return Poll::Ready(());
    }
    loop {
      let mut progressed = false;
      let mut idx = 0;
      while idx < in_flight.len() {
        match in_flight[idx].fut.as_mut().poll(cx) {
          Poll::Ready(res) => {
            let slot = in_flight.swap_remove(idx);
            progressed = true;
            handle_send_outcome(inner, link, res, slot.item, spec.allow_retry, &mut state);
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
      if can_pull && in_flight.len() < MAX_PEER_INFLIGHT {
        if let Some(next_item) = link.pop() {
          in_flight.push(start_send(&spec.conn, inner, next_item));
          progressed = true;
        } else {
          link.set_waker(cx.waker());
        }
      }
      if !progressed {
        break;
      }
    }
    if in_flight.is_empty() {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  })
  .await;
  state
}

async fn backoff_sleep<D: UdpDriver + 'static, S: SnapSpoolStore>(
  inner: &NodeInner<D, S>,
  link: &PeerLink<D>,
  consec_fail: u32,
) -> bool {
  let shift = consec_fail.saturating_sub(1).min(5);
  let base = inner.cfg.reconnect_backoff.max(Duration::from_millis(20));
  let delay = base
    .saturating_mul(1_u32 << shift)
    .min(Duration::from_millis(500));
  matches!(
    select(
      sleep(delay),
      select(inner.wait_shutdown(), link.wait_removed()),
    )
    .await,
    Either::Right(_)
  )
}

struct ActiveTaskGuard<'a, D: UdpDriver, S: SnapSpoolStore> {
  inner: &'a NodeInner<D, S>,
  link: &'a PeerLink<D>,
}

impl<'a, D: UdpDriver, S: SnapSpoolStore> ActiveTaskGuard<'a, D, S> {
  fn new(inner: &'a NodeInner<D, S>, link: &'a PeerLink<D>) -> Self {
    inner
      .active_peer_tasks
      .set(inner.active_peer_tasks.get().saturating_add(1));
    Self { inner, link }
  }
}

impl<D: UdpDriver, S: SnapSpoolStore> Drop for ActiveTaskGuard<'_, D, S> {
  fn drop(&mut self) {
    self
      .inner
      .active_peer_tasks
      .set(self.inner.active_peer_tasks.get().saturating_sub(1));
    self.link.finished.set(true);
  }
}

pub(super) async fn peer_sender_loop<D: UdpDriver + 'static, S: SnapSpoolStore>(
  inner: Rc<NodeInner<D, S>>,
  link: Rc<PeerLink<D>>,
) {
  let _guard = ActiveTaskGuard::new(&inner, &link);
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
    let Some(conn) = ensure_conn(&inner, &link).await else {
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
      conn_gen: link.conn_gen.get(),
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
      if let Some(fresh_conn) = ensure_conn(&inner, &link).await {
        let retry_spec = BurstSpec {
          conn: fresh_conn,
          conn_gen: link.conn_gen.get(),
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
  let conn = link.conn.borrow_mut().take();
  if let Some((_, c)) = conn {
    c.close().await;
  }
}
