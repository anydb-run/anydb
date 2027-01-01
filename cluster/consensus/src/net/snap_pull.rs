//! Out-of-band snapshot pull scheduler and jittered failure backoff for `NodeInner`.

use std::{cell::Cell, rc::Rc, time::Duration};

use hio_ctrl::{DeadlineNs, ExpBackoff};
use hio_exec::{Either, JoinHandle, select, spawn_local, try_now_ns};
use hio_rpc::{ConnRpcClient, RpcConn};
use hio_trait::UdpDriver;
use memento_hash::NodeId;
use quepaxa_io::{ConsensusErr, Input, Slot};

use super::{
  NodeInner,
  peer::{PeerLink, ensure_conn},
};
use crate::{
  error::DriverErr,
  snap::{PulledSnapshot, SnapPullCtx, fetch_snap_stream},
  spool::{SnapSpoolStore, finish_spool_cleanup},
  store::DurableLog,
};

struct SnapPullGuard<'a, D: UdpDriver + 'static, L: DurableLog, C: RpcConn + 'static> {
  inner: &'a NodeInner<D, L, C>,
  link: Rc<PeerLink<C>>,
  id: u64,
}

impl<D: UdpDriver + 'static, L: DurableLog, C: RpcConn + 'static> Drop
  for SnapPullGuard<'_, D, L, C>
{
  fn drop(&mut self) {
    {
      let mut slot = self.inner.snap_pull.borrow_mut();
      if slot.as_ref().is_some_and(|reg| reg.id == self.id) {
        slot.take();
      }
    }
    self.link.wake_retiring();
  }
}

pub(super) struct SnapPullReg {
  id: u64,
  peer: NodeId,
  task: JoinHandle<()>,
}

struct SnapStreamGuard(Rc<Cell<usize>>);

impl SnapStreamGuard {
  fn enter(cnt: Rc<Cell<usize>>) -> Self {
    cnt.set(cnt.get().saturating_add(1));
    Self(cnt)
  }
}

impl Drop for SnapStreamGuard {
  fn drop(&mut self) {
    self.0.set(self.0.get().saturating_sub(1));
  }
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static> NodeInner<D, L, C> {
  fn alloc_snap_pull_id(&self) -> u64 {
    let id = self.next_snap_pull_id.get();
    self.next_snap_pull_id.set(id.wrapping_add(1).max(1));
    id
  }

  pub(super) fn snap_pull_active(&self) -> bool {
    self.snap_pull.borrow().is_some()
  }

  pub(super) fn cancel_snap_pull_for_peer(&self, peer: NodeId) {
    let reg = {
      let mut slot = self.snap_pull.borrow_mut();
      if slot.as_ref().is_some_and(|reg| reg.peer == peer) {
        slot.take()
      } else {
        None
      }
    };
    if let Some(reg) = reg {
      reg.task.cancel();
    }
  }

  pub(super) async fn cancel_snap_pull(&self) {
    let task = self.snap_pull.borrow_mut().take().map(|reg| reg.task);
    if let Some(task) = task {
      task.cancel();
      let _ = task.await;
    }
  }

  pub(super) fn abort_snap_pull(&self) {
    if let Some(reg) = self.snap_pull.borrow_mut().take() {
      reg.task.abort();
    }
  }

  pub(super) fn is_snap_backoff(&self, peer: NodeId, min_slot: Slot, now_ns: u64) -> bool {
    self
      .snap_backoff
      .borrow()
      .active(&peer, now_ns)
      .is_some_and(|entry| *entry.meta() == min_slot)
  }

  pub(super) fn record_snap_failure(&self, peer: NodeId, min_slot: Slot) {
    let Ok(now_ns) = try_now_ns() else {
      self.update_stats(|s| {
        s.snap_pull_err = s.snap_pull_err.saturating_add(1);
      });
      return;
    };
    let cap = Duration::from_secs(2);
    let clamped = self
      .cfg
      .reconnect_backoff
      .clamp(Duration::from_millis(20), cap);
    let mut table = self.snap_backoff.borrow_mut();
    let failures = match table.get(&peer) {
      Some(entry) if *entry.meta() == min_slot => entry.attempts().saturating_add(1),
      _ => 1,
    };
    let attempt = failures.saturating_sub(1).min(30);
    let delay = ExpBackoff::from_duration(clamped, cap).equal_jitter_delay(attempt);
    let delay_ns = u64::try_from(delay.as_nanos()).unwrap_or(u64::MAX);
    table.insert(
      peer,
      DeadlineNs::at(now_ns.saturating_add(delay_ns)),
      failures,
      min_slot,
    );
  }

  pub(super) fn start_snap_pull(self: &Rc<Self>, peer: NodeId, min_slot: Slot) {
    let link = self.peers.borrow().get(&peer).map(|e| Rc::clone(&e.link));
    let Some(link) = link else {
      return;
    };
    let pull_id = self.alloc_snap_pull_id();
    let inner = Rc::clone(self);
    let handle = spawn_local(async move {
      let _guard = SnapPullGuard {
        inner: &inner,
        link: Rc::clone(&link),
        id: pull_id,
      };
      inner
        .snap_spool
        .drain_pending_unlinks(&inner.snap_spool_cleanup_errs)
        .await;
      if inner.closed.get() || link.is_removed() || inner.is_blocked(peer) {
        return;
      }
      let Some((conn, snap_gen, active_streams)) = ensure_conn(&inner, &link).await else {
        if !inner.closed.get() && !link.is_removed() && !inner.is_blocked(peer) {
          inner.update_stats(|s| {
            s.snap_pull_err = s.snap_pull_err.saturating_add(1);
          });
          inner.record_snap_failure(peer, min_slot);
        }
        return;
      };
      let pulled = {
        let _stream_guard = SnapStreamGuard::enter(active_streams);
        let client = ConnRpcClient::new(conn);
        match select(
          fetch_snap_stream(
            &client,
            inner.self_id,
            min_slot,
            inner.cfg.snap_stream_cfg(),
            SnapPullCtx {
              budget: &inner.snap_recv_budget,
              spool_store: &inner.snap_spool,
              cleanup_errs: &inner.snap_spool_cleanup_errs,
            },
          ),
          select(inner.wait_shutdown(), link.wait_removed()),
        )
        .await
        {
          Either::Left(Ok(s)) => s,
          Either::Left(Err(_)) => {
            let _ = link.invalidate_and_rotate_gen(snap_gen);
            inner.update_stats(|s| {
              s.snap_pull_err = s.snap_pull_err.saturating_add(1);
            });
            inner.record_snap_failure(peer, min_slot);
            return;
          }
          Either::Right(_) => return,
        }
      };
      let permit_res = match select(
        inner.acquire_drained_persist_permit_at(None, || {
          if inner.closed.get() || link.is_removed() {
            Err(DriverErr::Closed)
          } else {
            Ok(())
          }
        }),
        link.wait_removed(),
      )
      .await
      {
        Either::Left(Ok(Some(p))) => Some(p),
        Either::Left(Ok(None) | Err(_)) | Either::Right(()) => None,
      };
      let Some(permit) = permit_res else {
        if let PulledSnapshot::Spooled { reader, .. } = pulled {
          finish_spool_cleanup(reader, &inner.snap_spool_cleanup_errs).await;
        }
        return;
      };
      let waiter = match pulled {
        PulledSnapshot::Inline(snap) => {
          let step_res = {
            let mut rep = inner.replica.borrow_mut();
            rep.step(Input::InstallSnapshot(snap))
          };
          match step_res {
            Ok(acts) => inner.apply_actions(acts, vec![permit]),
            Err(ConsensusErr::StaleSnapshot { .. }) => {
              let _ = inner.snap_backoff.borrow_mut().remove(&peer);
              return;
            }
            Err(_) => {
              inner.update_stats(|s| {
                s.snap_install_err = s.snap_install_err.saturating_add(1);
              });
              inner.record_snap_failure(peer, min_slot);
              return;
            }
          }
        }
        PulledSnapshot::Spooled { meta, reader } => {
          let step_res = {
            let mut rep = inner.replica.borrow_mut();
            rep.step(Input::InstallSnapshotMeta(meta))
          };
          match step_res {
            Ok(acts) => inner.apply_actions_with_spool(acts, vec![permit], Some(reader)),
            Err(ConsensusErr::StaleSnapshot { .. }) => {
              finish_spool_cleanup(reader, &inner.snap_spool_cleanup_errs).await;
              let _ = inner.snap_backoff.borrow_mut().remove(&peer);
              return;
            }
            Err(_) => {
              finish_spool_cleanup(reader, &inner.snap_spool_cleanup_errs).await;
              inner.update_stats(|s| {
                s.snap_install_err = s.snap_install_err.saturating_add(1);
              });
              inner.record_snap_failure(peer, min_slot);
              return;
            }
          }
        }
      };
      if let Some(w) = waiter {
        match w.wait().await {
          Ok(()) => {
            let _ = inner.snap_backoff.borrow_mut().remove(&peer);
            inner.update_stats(|s| {
              s.snap_installed = s.snap_installed.saturating_add(1);
            });
          }
          Err(DriverErr::Consensus(ConsensusErr::StaleSnapshot { .. })) => {
            let _ = inner.snap_backoff.borrow_mut().remove(&peer);
          }
          Err(_) => {
            inner.update_stats(|s| {
              s.snap_install_err = s.snap_install_err.saturating_add(1);
            });
            inner.record_snap_failure(peer, min_slot);
          }
        }
      }
    });
    *self.snap_pull.borrow_mut() = Some(SnapPullReg {
      id: pull_id,
      peer,
      task: handle,
    });
  }
}
