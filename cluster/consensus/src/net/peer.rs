//! Outbound peer link state, bounded FIFO queue, reconnect logic, and sender loop.

use std::{
  cell::{Cell, RefCell},
  cmp::Reverse,
  collections::VecDeque,
  future::poll_fn,
  net::SocketAddr,
  rc::Rc,
  task::Poll,
  time::Duration,
};

use anydb_spi_type::{NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet, PlaneMask};
use hio_ctrl::ExpBackoff;
use hio_exec::{Either, JoinHandle, select, sleep, timeout, try_now_ns, try_spawn_local};
use hio_rpc::{NetClass, RpcConn};
use hio_sync::{AbortSource, Notify};
use hio_trait::UdpDriver;
use memento_hash::NodeId;

use super::{
  outbox::{OutItem, PeerOutbox, PushOutcome},
  witness_server::WitnessTransportOps,
};
use crate::{
  error::{DriverErr, DriverResult},
  net::NodeInner,
  store::DurableLog,
};

const MAX_RETIRING_CONNS: usize = 64;
const RETIRE_FLUSH_GRACE_NS: u64 = 250_000_000;
const MIN_RETIRE_WAIT_NS: u64 = 1_000_000;

pub(super) struct ActiveStreamGuard(Rc<Cell<usize>>);

impl ActiveStreamGuard {
  pub(super) fn enter(cnt: Rc<Cell<usize>>) -> Self {
    cnt.set(cnt.get().saturating_add(1));
    Self(cnt)
  }
}

impl Drop for ActiveStreamGuard {
  fn drop(&mut self) {
    self.0.set(self.0.get().saturating_sub(1));
  }
}

pub(super) fn reconnect_backoff_delay(
  reconnect_backoff: Duration,
  cap: Duration,
  failures: u32,
) -> Duration {
  let base = reconnect_backoff.clamp(Duration::from_millis(20), cap);
  let attempt = failures.saturating_sub(1).min(30);
  ExpBackoff::from_duration(base, cap).equal_jitter_delay(attempt)
}

pub(super) type PeerConnSlot<C> = RefCell<Option<(u64, C, Rc<Cell<usize>>)>>;

type RetiringItem<C> = (C, Rc<Cell<usize>>, bool, Option<u64>);

struct RetiringConns<C: RpcConn> {
  transport: Rc<dyn WitnessTransportOps<C>>,
  queue: RefCell<VecDeque<RetiringItem<C>>>,
  evicted: RefCell<VecDeque<C>>,
  draining: Cell<bool>,
  task: RefCell<Option<JoinHandle<()>>>,
  wake: Notify,
  spawn_errs: Rc<Cell<u64>>,
  evict_drops: Rc<Cell<u64>>,
}

struct DrainGuard<C: RpcConn> {
  retiring: Rc<RetiringConns<C>>,
}

impl<C: RpcConn> Drop for DrainGuard<C> {
  fn drop(&mut self) {
    self.retiring.draining.set(false);
  }
}

#[derive(Clone, PartialEq, Eq)]
struct PeerEndpointState {
  set: NodeEndpointSet,
  cand_li: Vec<(SocketAddr, NetClass)>,
  cur_idx: usize,
  active_addr: Option<SocketAddr>,
  last_connected_addr: Option<SocketAddr>,
}

fn map_net_class(nc: SpiNetClass) -> NetClass {
  match nc {
    SpiNetClass::Private => NetClass::Private,
    SpiNetClass::Public => NetClass::Public,
  }
}

fn order_control_addrs(set: &NodeEndpointSet) -> DriverResult<Vec<(SocketAddr, NetClass)>> {
  set
    .validate()
    .map_err(|err| DriverErr::InvalidState(err.to_string().into()))?;
  let mut ctrl_li: Vec<&NodeEndpoint> = set.for_plane(PlaneMask::CONTROL).collect();
  if ctrl_li.is_empty() {
    return Err(DriverErr::InvalidState(
      "peer endpoint set contains no CONTROL endpoint".into(),
    ));
  }
  ctrl_li.sort_unstable_by_key(|ep| (ep.net_class, Reverse(ep.weight), ep.addr));
  Ok(
    ctrl_li
      .into_iter()
      .map(|ep| (ep.addr, map_net_class(ep.net_class)))
      .collect(),
  )
}

pub(super) struct PeerLink<C: RpcConn> {
  pub(super) peer: NodeId,
  endpoints: RefCell<Option<PeerEndpointState>>,
  pub(super) conn_gen: Cell<u64>,
  pub(super) consec_timeouts: Cell<u32>,
  pub(super) conn: PeerConnSlot<C>,
  retiring: Rc<RetiringConns<C>>,
  pub(super) outbox: RefCell<PeerOutbox>,
  total_outbox_bytes: Rc<Cell<usize>>,
  removed: Cell<bool>,
  pub(super) finished: Cell<bool>,
  abort_src: AbortSource,
}

impl<C: RpcConn + 'static> PeerLink<C> {
  pub(super) fn new(
    peer: NodeId,
    total_outbox_bytes: Rc<Cell<usize>>,
    transport: Rc<dyn WitnessTransportOps<C>>,
    spawn_errs: Rc<Cell<u64>>,
    evict_drops: Rc<Cell<u64>>,
  ) -> Self {
    Self {
      peer,
      endpoints: RefCell::new(None),
      conn_gen: Cell::new(0),
      consec_timeouts: Cell::new(0),
      conn: RefCell::new(None),
      retiring: Rc::new(RetiringConns {
        transport,
        queue: RefCell::new(VecDeque::new()),
        evicted: RefCell::new(VecDeque::new()),
        draining: Cell::new(false),
        task: RefCell::new(None),
        wake: Notify::new(),
        spawn_errs,
        evict_drops,
      }),
      outbox: RefCell::new(PeerOutbox::new()),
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
    self.invalidate_conn();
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

  pub(super) fn has_endpoints(&self) -> bool {
    self
      .endpoints
      .borrow()
      .as_ref()
      .is_some_and(|st| !st.cand_li.is_empty())
  }

  pub(super) fn active_addr(&self) -> Option<SocketAddr> {
    self
      .endpoints
      .borrow()
      .as_ref()
      .and_then(|st| st.active_addr)
  }

  pub(super) fn endpoint_set(&self) -> Option<NodeEndpointSet> {
    self.endpoints.borrow().as_ref().map(|st| st.set.clone())
  }

  pub(super) fn set_endpoints(&self, set: NodeEndpointSet) -> DriverResult<()> {
    let cand_li = order_control_addrs(&set)?;
    if self.removed.get() {
      return Ok(());
    }
    let unchanged = {
      let mut slot = self.endpoints.borrow_mut();
      if slot
        .as_ref()
        .is_some_and(|prev| prev.set == set && prev.cand_li == cand_li)
      {
        true
      } else {
        *slot = Some(PeerEndpointState {
          set,
          cand_li,
          cur_idx: 0,
          active_addr: None,
          last_connected_addr: None,
        });
        false
      }
    };
    if !unchanged {
      self.conn_gen.set(self.conn_gen.get().wrapping_add(1));
      self.consec_timeouts.set(0);
      let prev = self.conn.borrow_mut().take();
      self.retire_conn(prev, false);
      self.wake();
    }
    Ok(())
  }

  pub(super) fn invalidate_conn(&self) {
    self.conn_gen.set(self.conn_gen.get().wrapping_add(1));
    self.consec_timeouts.set(0);
    if let Some(st) = self.endpoints.borrow_mut().as_mut() {
      st.active_addr = None;
    }
    let prev = self.conn.borrow_mut().take();
    self.retire_conn(prev, true);
    self.retiring.wake.notify_one();
  }

  pub(super) fn invalidate_and_rotate_gen(&self, expected_gen: u64) -> bool {
    if self.conn_gen.get() != expected_gen {
      return false;
    }
    self.conn_gen.set(expected_gen.wrapping_add(1));
    self.consec_timeouts.set(0);
    if let Some(st) = self.endpoints.borrow_mut().as_mut() {
      st.active_addr = None;
      if st.cand_li.len() > 1 {
        st.cur_idx = (st.cur_idx + 1) % st.cand_li.len();
      }
    }
    let prev = self.conn.borrow_mut().take();
    self.retire_conn(prev, false);
    true
  }

  fn retire_conn(&self, conn: Option<(u64, C, Rc<Cell<usize>>)>, force: bool) {
    let Some((_, conn, active_streams)) = conn else {
      return;
    };
    if conn.is_closed() {
      return;
    }
    let retired_ns = if force { None } else { try_now_ns().ok() };
    let mut overflowed = Vec::new();
    {
      let mut queue = self.retiring.queue.borrow_mut();
      while queue.len() >= MAX_RETIRING_CONNS {
        if let Some((old_conn, ..)) = queue.pop_front() {
          overflowed.push(old_conn);
        }
      }
      queue.push_back((conn, active_streams, force, retired_ns));
    }
    let had_overflow = !overflowed.is_empty();
    if had_overflow {
      let mut ev = self.retiring.evicted.borrow_mut();
      let mut dropped = 0_u64;
      for old_conn in overflowed {
        while ev.len() >= MAX_RETIRING_CONNS {
          if ev.pop_front().is_some() {
            dropped = dropped.saturating_add(1);
          }
        }
        ev.push_back(old_conn);
      }
      if dropped > 0 {
        self
          .retiring
          .evict_drops
          .set(self.retiring.evict_drops.get().saturating_add(dropped));
      }
    }
    if self.retiring.draining.get() {
      if force || had_overflow || retired_ns.is_none() {
        self.retiring.wake.notify_one();
      }
      return;
    }
    self.retiring.draining.set(true);
    let state = Rc::clone(&self.retiring);
    let retiring = Rc::clone(&self.retiring);
    let abort_tok = self.abort_src.token();
    match try_spawn_local(async move {
      let _guard = DrainGuard {
        retiring: Rc::clone(&retiring),
      };
      loop {
        let evicted: Vec<C> = retiring.evicted.borrow_mut().drain(..).collect();
        for old_conn in evicted {
          retiring.transport.close_conn(old_conn).await;
        }
        let batch: Vec<RetiringItem<C>> = retiring.queue.borrow_mut().drain(..).collect();
        let aborted = abort_tok.is_aborted();
        let now_ns_opt = try_now_ns().ok();
        let mut keep = Vec::new();
        let mut min_rem_ns: Option<u64> = None;
        for (conn, active_streams, force, retired_ns) in batch {
          let grace_rem_ns = match (now_ns_opt, retired_ns) {
            (Some(now_ns), Some(start_ns)) => {
              RETIRE_FLUSH_GRACE_NS.saturating_sub(now_ns.saturating_sub(start_ns))
            }
            // Clock unavailable at enqueue or check time: treat grace period as elapsed.
            _ => 0,
          };
          let grace_elapsed = grace_rem_ns == 0;
          let pending_transport = !grace_elapsed && retiring.transport.has_pending_streams(&conn);
          if aborted
            || force
            || conn.is_closed()
            || grace_elapsed
            || (active_streams.get() == 0 && !pending_transport)
          {
            retiring.transport.close_conn(conn).await;
          } else {
            min_rem_ns = Some(min_rem_ns.map_or(grace_rem_ns, |cur| cur.min(grace_rem_ns)));
            keep.push((conn, active_streams, force, retired_ns));
          }
        }
        if !keep.is_empty() {
          let mut overflow = Vec::new();
          {
            let mut queue = retiring.queue.borrow_mut();
            for item in keep {
              queue.push_back(item);
            }
            while queue.len() > MAX_RETIRING_CONNS {
              if let Some((old_conn, ..)) = queue.pop_front() {
                overflow.push(old_conn);
              }
            }
          }
          for old_conn in overflow {
            retiring.transport.close_conn(old_conn).await;
          }
        } else if retiring.queue.borrow().is_empty() && retiring.evicted.borrow().is_empty() {
          break;
        }
        if abort_tok.is_aborted() || !retiring.evicted.borrow().is_empty() || min_rem_ns.is_none() {
          continue;
        }
        if let Some(rem_ns) = min_rem_ns {
          let wait = Duration::from_nanos(rem_ns.max(MIN_RETIRE_WAIT_NS));
          let _ = select(
            abort_tok.aborted(),
            select(retiring.wake.notified(), sleep(wait)),
          )
          .await;
        }
      }
      let _ = retiring.task.borrow_mut().take();
    }) {
      Ok(handle) => {
        if state.draining.get() {
          *state.task.borrow_mut() = Some(handle);
        }
      }
      Err(_err) => {
        state
          .spawn_errs
          .set(state.spawn_errs.get().saturating_add(1));
        state.draining.set(false);
        state.queue.borrow_mut().clear();
        state.evicted.borrow_mut().clear();
      }
    }
  }

  pub(super) fn wake_retiring(&self) {
    self.retiring.wake.notify_one();
  }

  pub(super) fn take_conn(&self) -> Option<C> {
    self.conn.borrow_mut().take().map(|(_, c, _)| c)
  }

  pub(super) fn take_retiring(&self) -> (Vec<C>, Option<JoinHandle<()>>) {
    let mut conns: Vec<C> = self
      .retiring
      .queue
      .borrow_mut()
      .drain(..)
      .map(|(conn, ..)| conn)
      .collect();
    conns.extend(self.retiring.evicted.borrow_mut().drain(..));
    let task = self.retiring.task.borrow_mut().take();
    (conns, task)
  }

  pub(super) fn abort_retiring(&self) {
    self.retiring.queue.borrow_mut().clear();
    self.retiring.evicted.borrow_mut().clear();
    let task = self.retiring.task.borrow_mut().take();
    if let Some(t) = task {
      t.abort();
    }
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
    let (prev, dropped) = self.outbox.borrow_mut().clear();
    self.sync_total_bytes(prev, 0);
    dropped
  }

  pub(super) fn push(&self, item: OutItem, max_bytes: usize) -> (usize, usize) {
    if self.removed.get() {
      return (1, 0);
    }
    let mut box_mut = self.outbox.borrow_mut();
    match box_mut.push(item, max_bytes) {
      PushOutcome::Skipped(dropped) => (dropped, box_mut.queued_bytes),
      PushOutcome::Pushed {
        dropped,
        prev_bytes,
        cur_bytes,
      } => {
        let waker = box_mut.waker.take();
        drop(box_mut);
        self.sync_total_bytes(prev_bytes, cur_bytes);
        if let Some(w) = waker {
          w.wake();
        }
        (dropped, cur_bytes)
      }
    }
  }

  pub(super) fn pop(&self) -> Option<OutItem> {
    let (item, prev, next) = self.outbox.borrow_mut().pop()?;
    self.sync_total_bytes(prev, next);
    Some(item)
  }

  pub(super) async fn wait_item(&self, closed: &Cell<bool>) -> Option<OutItem> {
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

pub(super) async fn ensure_conn<
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  C: RpcConn + 'static,
>(
  inner: &NodeInner<D, L, C>,
  link: &PeerLink<C>,
) -> Option<(C, u64, Rc<Cell<usize>>)> {
  for _ in 0..4 {
    if inner.closed.get() || link.is_removed() || inner.is_blocked(link.peer) {
      return None;
    }
    let cur_gen = link.conn_gen.get();
    if let Some((gen_id, conn, active)) = link.conn.borrow().as_ref()
      && *gen_id == cur_gen
      && !conn.is_closed()
    {
      return Some((conn.clone(), cur_gen, Rc::clone(active)));
    }
    let (cand_li, start_idx) = {
      let ep = link.endpoints.borrow();
      let st = ep.as_ref()?;
      if st.cand_li.is_empty() {
        return None;
      }
      (st.cand_li.clone(), st.cur_idx % st.cand_li.len())
    };
    let mut gen_changed = false;
    for offset in 0..cand_li.len() {
      if inner.closed.get() || link.is_removed() || inner.is_blocked(link.peer) {
        return None;
      }
      if link.conn_gen.get() != cur_gen {
        gen_changed = true;
        break;
      }
      let idx = (start_idx + offset) % cand_li.len();
      let (addr, net_class) = cand_li[idx];
      inner.update_stats(|s| {
        s.dial_attempts = s.dial_attempts.saturating_add(1);
      });
      let dialed = match select(
        timeout(
          inner.cfg.connect_timeout,
          inner.transport.dial(addr, net_class),
        ),
        select(inner.wait_shutdown(), link.wait_removed()),
      )
      .await
      {
        Either::Left(Ok(Ok(conn))) => conn,
        Either::Left(_) => continue,
        Either::Right(_) => return None,
      };
      if inner.closed.get() || link.is_removed() || inner.is_blocked(link.peer) {
        inner.transport.close_conn(dialed).await;
        return None;
      }
      if link.conn_gen.get() != cur_gen {
        inner.transport.close_conn(dialed).await;
        gen_changed = true;
        break;
      }
      let switched = {
        let mut ep = link.endpoints.borrow_mut();
        if let Some(st) = ep.as_mut() {
          let sw = offset > 0 || st.last_connected_addr.is_some_and(|prev| prev != addr);
          st.cur_idx = idx;
          st.active_addr = Some(addr);
          st.last_connected_addr = Some(addr);
          Some(sw)
        } else {
          None
        }
      };
      let Some(switched) = switched else {
        inner.transport.close_conn(dialed).await;
        return None;
      };
      if switched {
        inner.update_stats(|s| {
          s.endpoint_failovers = s.endpoint_failovers.saturating_add(1);
        });
      }
      link.consec_timeouts.set(0);
      let active = Rc::new(Cell::new(0));
      *link.conn.borrow_mut() = Some((cur_gen, dialed.clone(), Rc::clone(&active)));
      return Some((dialed, cur_gen, active));
    }
    if !gen_changed {
      if link.conn_gen.get() == cur_gen
        && let Some(st) = link.endpoints.borrow_mut().as_mut()
      {
        st.cur_idx = 0;
        st.active_addr = None;
      }
      return None;
    }
  }
  None
}
