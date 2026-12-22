//! Outbound peer link state, bounded FIFO queue, reconnect logic, and sender loop.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  future::poll_fn,
  net::SocketAddr,
  rc::Rc,
  task::{Poll, Waker},
};

use hio::{
  Either, select,
  time::{sleep, timeout},
};
use hio_quic_plain::PlainConn;
use hio_rpc::{CallOpts, RpcClient, RpcErr, RpcResult};
use hio_trait::UdpDriver;
use memento_hash::NodeId;
use quepaxa_io::Envelope;

use crate::{
  net::NodeInner,
  proto::{EnvelopeAck, M_ENVELOPE, SVC_WITNESS, envelope_to_wire},
  store::DurableLog,
};

pub(super) struct OutItem {
  pub(super) idem_key: u64,
  pub(super) approx_bytes: usize,
  pub(super) env: Envelope,
}

pub(super) struct PeerOutbox {
  queue: VecDeque<OutItem>,
  pub(super) queued_bytes: usize,
  waker: Option<Waker>,
}

pub(super) type PeerConnSlot<D> = RefCell<Option<(u64, PlainConn<D>)>>;

pub(super) struct PeerLink<D: UdpDriver> {
  pub(super) peer: NodeId,
  pub(super) addr: RefCell<Option<SocketAddr>>,
  conn_gen: Cell<u64>,
  pub(super) conn: PeerConnSlot<D>,
  pub(super) outbox: RefCell<PeerOutbox>,
}

impl<D: UdpDriver + 'static> PeerLink<D> {
  pub(super) fn new(peer: NodeId) -> Self {
    Self {
      peer,
      addr: RefCell::new(None),
      conn_gen: Cell::new(0),
      conn: RefCell::new(None),
      outbox: RefCell::new(PeerOutbox {
        queue: VecDeque::new(),
        queued_bytes: 0,
        waker: None,
      }),
    }
  }

  pub(super) fn wake(&self) {
    if let Some(w) = self.outbox.borrow_mut().waker.take() {
      w.wake();
    }
  }

  pub(super) fn set_addr(&self, addr: SocketAddr) {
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

  pub(super) fn clear_queue(&self) -> usize {
    let mut box_mut = self.outbox.borrow_mut();
    let dropped = box_mut.queue.len();
    box_mut.queue.clear();
    box_mut.queued_bytes = 0;
    dropped
  }

  pub(super) fn push(&self, item: OutItem, max_bytes: usize) -> (usize, usize) {
    let mut box_mut = self.outbox.borrow_mut();
    let mut dropped = 0_usize;
    let max_b = max_bytes.max(item.approx_bytes);
    while !box_mut.queue.is_empty()
      && box_mut.queued_bytes.saturating_add(item.approx_bytes) > max_b
    {
      if let Some(old) = box_mut.queue.pop_front() {
        box_mut.queued_bytes = box_mut.queued_bytes.saturating_sub(old.approx_bytes);
        dropped += 1;
      }
    }
    box_mut.queued_bytes = box_mut.queued_bytes.saturating_add(item.approx_bytes);
    let cur = box_mut.queued_bytes;
    box_mut.queue.push_back(item);
    let waker = box_mut.waker.take();
    drop(box_mut);
    if let Some(w) = waker {
      w.wake();
    }
    (dropped, cur)
  }

  fn pop(&self) -> Option<OutItem> {
    let mut box_mut = self.outbox.borrow_mut();
    let item = box_mut.queue.pop_front()?;
    box_mut.queued_bytes = box_mut.queued_bytes.saturating_sub(item.approx_bytes);
    Some(item)
  }

  async fn wait_item(&self, closed: &Cell<bool>) -> Option<OutItem> {
    poll_fn(|cx| {
      if closed.get() {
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

pub(super) async fn ensure_conn<D: UdpDriver + 'static, L: DurableLog + 'static>(
  inner: &NodeInner<D, L>,
  link: &PeerLink<D>,
) -> Option<PlainConn<D>> {
  if inner.closed.get() || inner.is_blocked(link.peer) {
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
    inner.wait_shutdown(),
  )
  .await
  {
    Either::Left(Ok(Ok(conn))) => conn,
    _ => return None,
  };
  if inner.closed.get() || inner.is_blocked(link.peer) || link.conn_gen.get() != cur_gen {
    dialed.close().await;
    return None;
  }
  *link.conn.borrow_mut() = Some((cur_gen, dialed.clone()));
  Some(dialed)
}

async fn send_item_once<D: UdpDriver + 'static, L: DurableLog + 'static>(
  inner: &NodeInner<D, L>,
  link: &PeerLink<D>,
  item: &OutItem,
) -> RpcResult<EnvelopeAck> {
  let Some(conn) = ensure_conn(inner, link).await else {
    return Err(RpcErr::Closed);
  };
  let client = RpcClient::new(conn);
  let wire = envelope_to_wire(&item.env);
  let opts = CallOpts::default()
    .with_timeout(inner.cfg.rpc_timeout)
    .with_idem_key(item.idem_key);
  client
    .unary_with_opts(SVC_WITNESS, M_ENVELOPE, &wire, opts)
    .await
}

pub(super) async fn peer_sender_loop<D: UdpDriver + 'static, L: DurableLog + 'static>(
  inner: Rc<NodeInner<D, L>>,
  link: Rc<PeerLink<D>>,
) {
  while let Some(item) = link.wait_item(&inner.closed).await {
    if inner.closed.get() {
      break;
    }
    if inner.is_blocked(link.peer) {
      link.invalidate_conn();
      inner.update_stats(|s| {
        s.dropped_envelopes = s.dropped_envelopes.saturating_add(1);
      });
      continue;
    }
    let mut res = send_item_once(&inner, &link, &item).await;
    if matches!(
      res,
      Err(RpcErr::Closed | RpcErr::Transport(_) | RpcErr::Draining | RpcErr::Timeout)
    ) && !inner.closed.get()
      && !inner.is_blocked(link.peer)
    {
      link.invalidate_conn();
      res = send_item_once(&inner, &link, &item).await;
    }
    match res {
      Ok(ack) if ack.ok => {
        inner.update_stats(|s| {
          s.sent_envelopes = s.sent_envelopes.saturating_add(1);
        });
      }
      _ => {
        link.invalidate_conn();
        inner.update_stats(|s| {
          s.dropped_envelopes = s.dropped_envelopes.saturating_add(1);
        });
        let _ = select(sleep(inner.cfg.reconnect_backoff), inner.wait_shutdown()).await;
      }
    }
  }
}
