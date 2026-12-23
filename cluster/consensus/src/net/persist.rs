//! Configuration, stats, and serial persistence queue types for `WitnessNode`.

use std::{
  cell::RefCell,
  collections::VecDeque,
  future::poll_fn,
  rc::Rc,
  task::{Poll, Waker},
  time::Duration,
};

use hio_rpc::ServerLimits;
use hio_trait::UdpDriver;
use quepaxa_io::{Envelope, Input, PersistId, PersistMode, PersistRecord};

use super::NodeInner;
use crate::{
  error::{DriverErr, DriverResult},
  snap::SnapStreamCfg,
  store::DurableLog,
};

/// Configuration controlling witness networking, tick driving, deduplication, and snapshot limits.
#[derive(Debug, Clone)]
pub struct WitnessNetCfg {
  /// Interval between logical `Input::Tick` steps.
  pub tick_interval: Duration,
  /// Per-envelope unary RPC timeout.
  pub rpc_timeout: Duration,
  /// Timeout for establishing a peer plaintext QUIC connection.
  pub connect_timeout: Duration,
  /// Delay after a failed dial before retrying a peer.
  pub reconnect_backoff: Duration,
  /// Overall timeout for a single snapshot stream transfer.
  pub snap_timeout: Duration,
  /// Maximum payload bytes per snapshot chunk frame.
  pub snap_chunk_byte: usize,
  /// Strict upper bound on simultaneous in-flight snapshot queue bytes per node.
  pub max_snap_queue_bytes: usize,
  /// Upper bound on total accepted snapshot payload size.
  pub max_snap_total_bytes: usize,
  /// Approximate serialized byte cap for each sliced `CatchUpReply` envelope.
  pub max_catchup_batch_bytes: usize,
  /// Maximum queued outbound bytes per peer before dropping oldest entries.
  pub max_peer_queue_bytes: usize,
  /// Maximum tracked entries in the RPC idempotency table.
  pub idem_cap: usize,
  /// Retention window for RPC idempotency entries.
  pub idem_ttl: Duration,
  /// Maximum tracked entries in the semantic envelope deduplication cache.
  pub dedup_cap: usize,
  /// Server admission limits for the embedded `hio_rpc::RpcServer`.
  pub server_limits: ServerLimits,
}

impl Default for WitnessNetCfg {
  fn default() -> Self {
    Self {
      tick_interval: Duration::from_millis(50),
      rpc_timeout: Duration::from_millis(500),
      connect_timeout: Duration::from_millis(500),
      reconnect_backoff: Duration::from_millis(50),
      snap_timeout: Duration::from_secs(5),
      snap_chunk_byte: 8 * 1024,
      max_snap_queue_bytes: 32 * 1024,
      max_snap_total_bytes: 16 * 1024 * 1024,
      max_catchup_batch_bytes: 64 * 1024,
      max_peer_queue_bytes: 1024 * 1024,
      idem_cap: 4096,
      idem_ttl: Duration::from_secs(30),
      dedup_cap: 4096,
      server_limits: ServerLimits::default(),
    }
  }
}

impl WitnessNetCfg {
  pub(super) fn snap_stream_cfg(&self) -> SnapStreamCfg {
    SnapStreamCfg {
      chunk_byte: self.snap_chunk_byte,
      max_queue_bytes: self.max_snap_queue_bytes,
      max_total_bytes: self.max_snap_total_bytes,
      timeout: self.snap_timeout,
    }
  }
}

/// Live networking, deduplication, and snapshot budget counters for a [`super::WitnessNode`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WitnessNetStats {
  /// Outbound envelopes sent successfully.
  pub sent_envelopes: u64,
  /// Outbound envelopes dropped due to blocked peer, full outbox, or send failure.
  pub dropped_envelopes: u64,
  /// Inbound envelopes accepted and delivered to the driver.
  pub recv_envelopes: u64,
  /// Inbound RPC retries deduplicated by `hio_rpc::IdemTable`.
  pub rpc_dedup_hits: u64,
  /// Inbound envelopes skipped by semantic deduplication.
  pub semantic_dedup_hits: u64,
  /// Outbound snapshot chunk frames served.
  pub snap_sent_chunks: u64,
  /// Completed inbound snapshot installations.
  pub snap_installed: u64,
  /// Peak simultaneously queued outbound bytes across peers.
  pub peak_outbox_bytes: usize,
  /// Current reserved snapshot queue bytes.
  pub cur_snap_queue_bytes: usize,
  /// Peak simultaneously reserved snapshot queue bytes.
  pub peak_snap_queue_bytes: usize,
  /// Number of `CatchUpReply` envelopes produced after batch slicing.
  pub catchup_slices: u64,
}

struct PersistWaiterInner {
  done: Option<DriverResult<()>>,
  waker: Option<Waker>,
}

#[derive(Clone)]
pub(super) struct PersistWaiter(Rc<RefCell<PersistWaiterInner>>);

impl PersistWaiter {
  pub(super) fn new() -> Self {
    Self(Rc::new(RefCell::new(PersistWaiterInner {
      done: None,
      waker: None,
    })))
  }

  pub(super) fn finish(&self, res: DriverResult<()>) {
    let mut st = self.0.borrow_mut();
    st.done = Some(res);
    if let Some(w) = st.waker.take() {
      w.wake();
    }
  }

  pub(super) async fn wait(&self) -> DriverResult<()> {
    poll_fn(|cx| {
      let mut st = self.0.borrow_mut();
      if let Some(res) = st.done.clone() {
        return Poll::Ready(res);
      }
      st.waker = Some(cx.waker().clone());
      Poll::Pending
    })
    .await
  }
}

pub(super) struct PersistJob {
  pub(super) id: PersistId,
  pub(super) mode: PersistMode,
  pub(super) records: Vec<PersistRecord>,
  pub(super) then: Vec<Envelope>,
  pub(super) waiter: PersistWaiter,
}

pub(super) struct PersistQueue {
  pub(super) queue: VecDeque<PersistJob>,
  pub(super) failed: Option<DriverErr>,
  pub(super) task_waker: Option<Waker>,
}

impl PersistQueue {
  pub(super) fn new() -> Self {
    Self {
      queue: VecDeque::new(),
      failed: None,
      task_waker: None,
    }
  }
}

pub(super) async fn persist_loop<D: UdpDriver + 'static, L: DurableLog + 'static>(
  inner: Rc<NodeInner<D>>,
  mut log: L,
) {
  while let Some(job) = inner.next_persist_job().await {
    if inner.closed.get() {
      job.waiter.finish(Err(DriverErr::Closed));
      break;
    }
    let res = match job.mode {
      PersistMode::Append => log.append_batch(&job.records).await,
      PersistMode::Replace => log.replace_checkpoint(&job.records).await,
    };
    match res {
      Ok(()) => {
        for rec in &job.records {
          if let PersistRecord::Snapshot(snap) = rec {
            let mut ls = inner.last_snapshot.borrow_mut();
            if ls
              .as_ref()
              .is_none_or(|prev| snap.through_slot >= prev.through_slot)
            {
              *ls = Some(snap.clone());
            }
          }
        }
        if job.mode.is_replace()
          && let Some(through) = job.records.iter().find_map(|r| match r {
            PersistRecord::Snapshot(s) => Some(s.through_slot),
            _ => None,
          })
        {
          inner.prune_committed(through);
        }
        inner.send_envelopes(job.then);
        let follow_res = inner.replica.borrow_mut().step(Input::Persisted(job.id));
        match follow_res {
          Ok(follow) => {
            let _ = inner.apply_actions(follow);
            job.waiter.finish(Ok(()));
          }
          Err(err) => {
            job.waiter.finish(Err(DriverErr::from(err)));
          }
        }
      }
      Err(err) => {
        let fence_acts = inner.replica.borrow_mut().fence();
        let _ = inner.apply_actions(fence_acts);
        inner.fail_all_persist(err.clone());
        job.waiter.finish(Err(err));
        break;
      }
    }
  }
}
