//! Cross-core query message transport built on hio queues.

use core::cell::Cell;
use std::path::PathBuf;

use hio::{
  chan::{MAsyncRx, MAsyncTx, mpmc},
  mesh::{InboxRx, InboxTx, inbox_channel},
};

use crate::parallel::{hash_join::ParallelJoinDesc, plan::ParallelAggDesc, wire::WireChunk};

/// Capacity of the bounded request queue owned by each SQL worker core.
pub const PARALLEL_QUEUE_CAP: usize = 8;

/// Capacity of the bounded reply queue owned by each join coordinator core.
pub(crate) const PARALLEL_REPLY_CAP: usize = 4;

/// Bounded reply sender used by parallel hash join workers.
pub(crate) type JoinReplyTx = MAsyncTx<mpmc::Ring<ParallelReply>>;

/// Bounded reply receiver used by parallel hash join coordinators.
pub(crate) type JoinReplyRx = MAsyncRx<mpmc::Ring<ParallelReply>>;

/// Creates the bounded reply channel of one parallel hash join run.
pub(crate) fn join_reply_channel() -> (JoinReplyTx, JoinReplyRx) {
  mpmc::bounded_async::<ParallelReply>(PARALLEL_REPLY_CAP)
}

/// Compact failure kind returned by a peer core.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParallelError {
  /// The coordinator cancelled the job.
  Canceled,
  /// The peer exceeded its memory share.
  WorkMemExceeded,
  /// A batch row width did not match its schema.
  RowWidth,
  /// The peer could not evaluate or fold the job.
  Invalid,
}

/// One message delivered to a SQL worker core.
pub(crate) enum ParallelJob {
  /// Starts one aggregate job on the target core.
  Init {
    /// Coordinator-local job identifier.
    job_id: u64,
    /// Self-contained aggregate description.
    desc: ParallelAggDesc,
    /// Optional spill directory owned by the coordinator context.
    spill_dir: Option<PathBuf>,
    /// Reply channel of the coordinator.
    reply: InboxTx<ParallelReply>,
  },
  /// Folds one ownership-transferred column batch.
  Chunk {
    /// Coordinator-local job identifier.
    job_id: u64,
    /// Rows already partitioned for this core.
    chunk: WireChunk,
  },
  /// Shuffles one encoded batch of partial groups to its final partition.
  Partial {
    /// Coordinator-local job identifier.
    job_id: u64,
    /// Encoded localized groups owned by this partition.
    group_bytes: Vec<u8>,
  },
  /// Returns the local partial groups and drops the job state.
  Finish {
    /// Coordinator-local job identifier.
    job_id: u64,
  },
  /// Starts one parallel hash join job on the target core.
  JoinInit {
    /// Coordinator-local job identifier.
    job_id: u64,
    /// Self-contained join description.
    desc: Box<ParallelJoinDesc>,
    /// Optional spill directory owned by the coordinator context.
    spill_dir: Option<PathBuf>,
    /// Bounded reply channel of the coordinator.
    reply: JoinReplyTx,
  },
  /// Feeds one build-side batch to a join worker.
  JoinBuild {
    /// Coordinator-local job identifier.
    job_id: u64,
    /// Encoded build batch.
    chunk: WireChunk,
  },
  /// Seals the build side and builds the local join filter/table.
  JoinBuildDone {
    /// Coordinator-local job identifier.
    job_id: u64,
  },
  /// Feeds one probe-side batch to a join worker.
  JoinProbe {
    /// Coordinator-local job identifier.
    job_id: u64,
    /// Encoded probe batch.
    chunk: WireChunk,
  },
  /// Seals the probe side and streams trailing unmatched output.
  JoinProbeDone {
    /// Coordinator-local job identifier.
    job_id: u64,
  },
}

/// One reply message returned to the coordinator core.
pub(crate) enum ParallelReply {
  /// Confirms that one batch was folded.
  ChunkDone {
    /// Coordinator-local job identifier.
    job_id: u64,
    /// Whether the local group table passed its memory share.
    overflow: bool,
  },
  /// Returns the localized groups of a finished job.
  Done {
    /// Coordinator-local job identifier.
    job_id: u64,
    /// Dense index of the replying worker.
    worker: usize,
    /// Encoded localized groups owned by this core.
    group_bytes: Vec<u8>,
    /// Whether this is the last group batch of the current phase.
    last: bool,
  },
  /// Reports a failed job.
  Error {
    /// Compact failure kind.
    kind: ParallelError,
  },
  /// Confirms that a join worker finished its build phase.
  JoinBuildDone {
    /// Coordinator-local job identifier.
    job_id: u64,
    /// Dense index of the replying worker.
    worker: usize,
  },
  /// Streams one join output batch or marks the end of a request.
  JoinOut {
    /// Coordinator-local job identifier.
    job_id: u64,
    /// Dense index of the replying worker.
    worker: usize,
    /// Encoded output batch when present.
    chunk: Option<WireChunk>,
    /// Whether this is the final reply of the current request.
    last: bool,
  },
  /// Returns broadcast build match bits from one join worker.
  JoinMatched {
    /// Coordinator-local job identifier.
    job_id: u64,
    /// Packed little-endian match bitset in build row order.
    bits: Vec<u8>,
  },
}

/// Per-core endpoint transferred from the Infra core to one SQL worker.
pub struct ParallelEndpoint {
  worker_idx: usize,
  worker_cnt: usize,
  rx: MAsyncRx<mpmc::Ring<ParallelJob>>,
  cancel_rx: InboxRx<u64>,
  tx_li: Vec<Option<MAsyncTx<mpmc::Ring<ParallelJob>>>>,
  cancel_tx_li: Vec<Option<InboxTx<u64>>>,
}

/// Coordinator-side handle stored by the engine of one core.
pub struct ParallelClient {
  worker_idx: usize,
  worker_cnt: usize,
  tx_li: Vec<Option<MAsyncTx<mpmc::Ring<ParallelJob>>>>,
  cancel_tx_li: Vec<Option<InboxTx<u64>>>,
  next_job: Cell<u64>,
}

/// Worker-side service owning the request queue of one core.
pub struct ParallelWorker {
  pub(crate) worker_idx: usize,
  pub(crate) rx: MAsyncRx<mpmc::Ring<ParallelJob>>,
  pub(crate) cancel_rx: InboxRx<u64>,
}

impl ParallelEndpoint {
  /// Builds one endpoint per SQL worker when at least two worker cores exist.
  #[must_use]
  pub fn build(worker_cnt: usize, queue_cap: usize) -> Vec<Self> {
    if worker_cnt < 2 {
      return Vec::new();
    }
    let cap = queue_cap.max(2);
    let mut tx_li = Vec::with_capacity(worker_cnt);
    let mut rx_li = Vec::with_capacity(worker_cnt);
    for _ in 0..worker_cnt {
      let (tx, rx) = mpmc::bounded_async::<ParallelJob>(cap);
      tx_li.push(tx);
      rx_li.push(rx);
    }
    let mut cancel_tx_li = Vec::with_capacity(worker_cnt);
    let mut cancel_rx_li = Vec::with_capacity(worker_cnt);
    for _ in 0..worker_cnt {
      let (tx, rx) = inbox_channel::<u64>();
      cancel_tx_li.push(tx);
      cancel_rx_li.push(rx);
    }
    let mut rx_iter = rx_li.into_iter();
    let mut cancel_rx_iter = cancel_rx_li.into_iter();
    let mut endpoint_li = Vec::with_capacity(worker_cnt);
    for worker_idx in 0..worker_cnt {
      let Some(rx) = rx_iter.next() else {
        break;
      };
      let Some(cancel_rx) = cancel_rx_iter.next() else {
        break;
      };
      let peer_tx_li = tx_li
        .iter()
        .enumerate()
        .map(|(peer, tx)| (peer != worker_idx).then(|| MAsyncTx::clone(tx)))
        .collect();
      let peer_cancel_tx_li = cancel_tx_li
        .iter()
        .enumerate()
        .map(|(peer, tx)| (peer != worker_idx).then(|| InboxTx::clone(tx)))
        .collect();
      endpoint_li.push(Self {
        worker_idx,
        worker_cnt,
        rx,
        cancel_rx,
        tx_li: peer_tx_li,
        cancel_tx_li: peer_cancel_tx_li,
      });
    }
    endpoint_li
  }

  /// Splits the endpoint into a coordinator client and a worker service.
  #[must_use]
  pub fn split(self) -> (ParallelClient, ParallelWorker) {
    let Self {
      worker_idx,
      worker_cnt,
      rx,
      cancel_rx,
      tx_li,
      cancel_tx_li,
    } = self;
    (
      ParallelClient {
        worker_idx,
        worker_cnt,
        tx_li,
        cancel_tx_li,
        next_job: Cell::new(0),
      },
      ParallelWorker {
        worker_idx,
        rx,
        cancel_rx,
      },
    )
  }
}

impl ParallelClient {
  /// Dense index of the coordinating worker core.
  #[inline]
  pub const fn worker_idx(&self) -> usize {
    self.worker_idx
  }

  /// Total number of SQL worker cores in the topology.
  #[inline]
  pub const fn worker_cnt(&self) -> usize {
    self.worker_cnt
  }

  /// Number of peer cores that can receive aggregate batches.
  #[inline]
  pub const fn peer_cnt(&self) -> usize {
    self.worker_cnt.saturating_sub(1)
  }

  /// Allocates a process-unique job identifier for this coordinating core.
  pub fn next_job_id(&self) -> u64 {
    let next = self.next_job.get().wrapping_add(1).max(1);
    self.next_job.set(next);
    ((self.worker_idx as u64) << 32) | next
  }

  /// Borrows the request sender of one dense worker index.
  #[inline]
  pub(crate) fn tx(&self, worker: usize) -> Option<&MAsyncTx<mpmc::Ring<ParallelJob>>> {
    self.tx_li.get(worker).and_then(Option::as_ref)
  }

  /// Delivers a request to one worker, awaiting bounded queue capacity.
  pub(crate) async fn send(&self, worker: usize, job: ParallelJob) -> bool {
    let Some(tx) = self.tx(worker) else {
      return false;
    };
    tx.send(job).await.is_ok()
  }

  /// Asks every peer to drop local state for `job_id`.
  pub(crate) fn cancel(&self, job_id: u64) {
    for tx in self.cancel_tx_li.iter().flatten() {
      let _ = tx.send(job_id);
    }
  }

  /// Whether the client has at least one peer core.
  #[inline]
  pub const fn is_available(&self) -> bool {
    self.peer_cnt() > 0
  }
}
