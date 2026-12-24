//! Cross-core query message transport built on lock-free per-pair SPSC rings.

use core::cell::Cell;
use std::{path::PathBuf, rc::Rc};

use hio::{Either, JoinHandle, spawn_local};
use hio_chan::{AsyncTx, Mux, RecvErr, TryRecvErr, spsc};
use hio_sync::Mutex;
use ihash::HashMap;

use crate::{
  context::{ExecBackend, ExecContext},
  error::{Error, Result},
  eval::SysViewHostSpi,
  parallel::{
    agg_worker::run_agg_job,
    hash_join::{ParallelJoinDesc, run_join_job},
    plan::ParallelAggDesc,
    wire::SendChunk,
  },
};

/// Maximum in-flight batches queued per peer before draining replies.
pub(crate) const PARALLEL_PIPELINE_DEPTH: usize = 3;

/// Capacity of the bounded request queue owned by each SQL worker core.
pub const PARALLEL_QUEUE_CAP: usize = 8;

/// Capacity of the bounded reply queue owned by each join coordinator core.
pub(crate) const PARALLEL_REPLY_CAP: usize = 4;

/// Capacity of the bounded cancellation queue between two cores.
const PARALLEL_CANCEL_CAP: usize = 64;

/// Maximum streams one `hio` `Mux` can bind, mirrored from its slot bitmap.
///
/// The `hio` facade does not re-export `sel_state::SLOT_CAP`, so construction
/// checks the worker count against the same 64 inline plus 32 x 1024 overflow
/// slot budget before attaching peer rings.
const PARALLEL_SLOT_CAP: usize = 64 + 32 * 1024;

/// Directed SPSC request sender from one core to a peer worker core.
pub(crate) type RequestTx = AsyncTx<spsc::Ring<ParallelJob>>;

/// Directed SPSC cancellation sender from one core to a peer worker core.
type CancelTx = AsyncTx<spsc::Ring<u64>>;

/// Bounded reply sender used by parallel hash join workers.
pub(crate) type JoinReplyTx = AsyncTx<spsc::Ring<ParallelReply>>;

/// Bounded reply receiver used by parallel hash join coordinators.
pub(crate) type JoinReplyRx = Mux<spsc::Ring<ParallelReply>>;

/// Creates the empty reply multiplexer of one parallel run.
pub(crate) fn join_reply_channel() -> JoinReplyRx {
  Mux::new()
}

/// Attaches one per-peer bounded reply ring to a run's reply multiplexer.
pub(crate) fn join_reply_tx(reply_rx: &mut JoinReplyRx) -> JoinReplyTx {
  reply_rx.bounded_async_tx(PARALLEL_REPLY_CAP)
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
    /// Bounded reply sender of the coordinator.
    reply: JoinReplyTx,
  },
  /// Folds one ownership-transferred column batch.
  Chunk {
    /// Coordinator-local job identifier.
    job_id: u64,
    /// Rows already partitioned for this core.
    chunk: SendChunk,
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
    /// When `> 1`, pre-partition encoded groups across `0..part_cnt` targets.
    part_cnt: usize,
  },
  /// Starts one parallel hash join job on the target core.
  JoinInit {
    /// Coordinator-local job identifier.
    job_id: u64,
    /// Self-contained join description.
    desc: Box<ParallelJoinDesc>,
    /// Optional spill directory owned by the coordinator context.
    spill_dir: Option<PathBuf>,
    /// Bounded reply sender of the coordinator.
    reply: JoinReplyTx,
  },
  /// Feeds one build-side batch to a join worker.
  JoinBuild {
    /// Coordinator-local job identifier.
    job_id: u64,
    /// Transferred build batch.
    chunk: SendChunk,
    /// Precomputed key hashes from partition routing when available.
    hash_li: Option<Vec<Option<u64>>>,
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
    /// Transferred probe batch.
    chunk: SendChunk,
    /// Precomputed key hashes from partition routing when available.
    hash_li: Option<Vec<Option<u64>>>,
  },
  /// Seals the probe side and streams trailing unmatched output.
  JoinProbeDone {
    /// Coordinator-local job identifier.
    job_id: u64,
  },
}

impl ParallelJob {
  /// Coordinator-local job identifier of this message.
  pub(crate) fn job_id(&self) -> u64 {
    match self {
      Self::Init { job_id, .. }
      | Self::Chunk { job_id, .. }
      | Self::Partial { job_id, .. }
      | Self::Finish { job_id, .. }
      | Self::JoinInit { job_id, .. }
      | Self::JoinBuild { job_id, .. }
      | Self::JoinBuildDone { job_id }
      | Self::JoinProbe { job_id, .. }
      | Self::JoinProbeDone { job_id } => *job_id,
    }
  }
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
    /// Target peer slot when pre-partitioned for two-phase shuffle.
    target: Option<usize>,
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
    /// Transferred output batch when present.
    chunk: Option<SendChunk>,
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
  rx: Mux<spsc::Ring<ParallelJob>>,
  cancel_rx: Mux<spsc::Ring<u64>>,
  tx_li: Vec<Option<RequestTx>>,
  cancel_tx_li: Vec<Option<CancelTx>>,
}

/// Coordinator-side handle stored by the engine of one core.
pub struct ParallelClient {
  worker_idx: usize,
  worker_cnt: usize,
  tx_li: Vec<Option<Rc<Mutex<RequestTx>>>>,
  cancel_tx_li: Vec<Option<CancelTx>>,
  next_job: Cell<u64>,
}

/// Worker-side service owning the request queues of one core.
pub struct ParallelWorker {
  pub(crate) worker_idx: usize,
  pub(crate) rx: Mux<spsc::Ring<ParallelJob>>,
  pub(crate) cancel_rx: Mux<spsc::Ring<u64>>,
}

impl ParallelEndpoint {
  /// Builds one endpoint per SQL worker when at least two worker cores exist.
  ///
  /// Every ordered core pair gets a dedicated bounded SPSC ring so concurrent
  /// senders never share an MPMC queue. Each receiver multiplexes the rings of
  /// its peers through one `Mux`.
  ///
  /// A worker count below two or above the `Mux` slot cap yields no endpoints
  /// so the caller keeps using its local execution fallback.
  #[must_use]
  pub fn build(worker_cnt: usize, queue_cap: usize) -> Vec<Self> {
    if !(2..=PARALLEL_SLOT_CAP).contains(&worker_cnt) {
      return Vec::new();
    }
    let cap = queue_cap.max(2);
    let mut rx_mux_li: Vec<Mux<spsc::Ring<ParallelJob>>> =
      (0..worker_cnt).map(|_| Mux::new()).collect();
    let mut cancel_rx_mux_li: Vec<Mux<spsc::Ring<u64>>> =
      (0..worker_cnt).map(|_| Mux::new()).collect();
    let mut tx_matrix: Vec<Vec<Option<RequestTx>>> = (0..worker_cnt)
      .map(|_| (0..worker_cnt).map(|_| None).collect())
      .collect();
    let mut cancel_matrix: Vec<Vec<Option<CancelTx>>> = (0..worker_cnt)
      .map(|_| (0..worker_cnt).map(|_| None).collect())
      .collect();
    for from in 0..worker_cnt {
      for to in 0..worker_cnt {
        if from == to {
          continue;
        }
        let Some(target_rx) = rx_mux_li.get_mut(to) else {
          continue;
        };
        let Some(cell) = tx_matrix.get_mut(from).and_then(|row| row.get_mut(to)) else {
          continue;
        };
        *cell = Some(target_rx.bounded_async_tx(cap));
        let Some(target_cancel_rx) = cancel_rx_mux_li.get_mut(to) else {
          continue;
        };
        let Some(cancel_cell) = cancel_matrix.get_mut(from).and_then(|row| row.get_mut(to)) else {
          continue;
        };
        *cancel_cell = Some(target_cancel_rx.bounded_async_tx(PARALLEL_CANCEL_CAP));
      }
    }
    let mut rx_iter = rx_mux_li.into_iter();
    let mut cancel_rx_iter = cancel_rx_mux_li.into_iter();
    let mut endpoint_li = Vec::with_capacity(worker_cnt);
    for (worker_idx, (tx_li, cancel_tx_li)) in tx_matrix.into_iter().zip(cancel_matrix).enumerate()
    {
      let Some(rx) = rx_iter.next() else {
        break;
      };
      let Some(cancel_rx) = cancel_rx_iter.next() else {
        break;
      };
      endpoint_li.push(Self {
        worker_idx,
        worker_cnt,
        rx,
        cancel_rx,
        tx_li,
        cancel_tx_li,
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
    let tx_li = tx_li
      .into_iter()
      .map(|tx| tx.map(|tx| Rc::new(Mutex::new(tx))))
      .collect();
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
  fn tx(&self, worker: usize) -> Option<&Rc<Mutex<RequestTx>>> {
    self.tx_li.get(worker).and_then(Option::as_ref)
  }

  /// Delivers a request to one worker, awaiting bounded queue capacity.
  pub(crate) async fn send(&self, worker: usize, job: ParallelJob) -> bool {
    let Some(tx) = self.tx(worker) else {
      return false;
    };
    let mut tx = tx.lock().await;
    tx.send(job).await.is_ok()
  }

  /// Asks every peer to drop local state for `job_id`.
  pub(crate) fn cancel(&self, job_id: u64) {
    for tx in self.cancel_tx_li.iter().flatten() {
      let _ = tx.try_send(job_id);
    }
  }

  /// Whether the client has at least one peer core.
  #[inline]
  pub const fn is_available(&self) -> bool {
    self.peer_cnt() > 0
  }
}

/// Maps a compact peer failure kind into the executor [`Error`].
#[inline]
pub(crate) fn map_parallel_error(kind: ParallelError, invalid_msg: &'static str) -> Error {
  match kind {
    ParallelError::Canceled => Error::Canceled,
    ParallelError::WorkMemExceeded => Error::WorkMemExceeded,
    ParallelError::RowWidth => Error::RowWidth,
    ParallelError::Invalid => Error::Invalid(invalid_msg),
  }
}

/// Starts a job across all peer cores, cancelling on partial send failure.
pub(crate) async fn start_peer_jobs(
  client: &ParallelClient,
  mut make_job: impl FnMut(u64, JoinReplyTx) -> ParallelJob,
) -> Option<(u64, JoinReplyRx, Vec<usize>)> {
  if !client.is_available() {
    return None;
  }
  let job_id = client.next_job_id();
  let mut reply_rx = join_reply_channel();
  let peer_li: Vec<usize> = (0..client.worker_cnt())
    .filter(|&worker| worker != client.worker_idx())
    .collect();
  if peer_li.is_empty() {
    return None;
  }
  for &peer in &peer_li {
    let reply = join_reply_tx(&mut reply_rx);
    let job = make_job(job_id, reply);
    if !client.send(peer, job).await {
      client.cancel(job_id);
      return None;
    }
  }
  Some((job_id, reply_rx, peer_li))
}

/// Awaits one reply, cancelling peers and mapping closed-channel or worker errors.
pub(crate) async fn recv_reply_checked<
  D: anydb_sql_dialect::SqlDialect,
  P: SysViewHostSpi,
  B: ExecBackend,
>(
  client: &ParallelClient,
  job_id: u64,
  reply_rx: &mut JoinReplyRx,
  ctx: &mut ExecContext<D, P, B>,
  closed_msg: &'static str,
  invalid_msg: &'static str,
) -> Result<ParallelReply> {
  let reply = match ctx.race_abort(reply_rx.recv_async()).await? {
    Ok(reply) => reply,
    Err(RecvErr) => {
      client.cancel(job_id);
      return Err(Error::Invalid(closed_msg));
    }
  };
  if let ParallelReply::Error { kind } = reply {
    client.cancel(job_id);
    return Err(map_parallel_error(kind, invalid_msg));
  }
  Ok(reply)
}

/// Non-blocking poll for one reply, cancelling peers on channel close or worker error.
pub(crate) fn try_recv_reply_checked(
  client: &ParallelClient,
  job_id: u64,
  reply_rx: &mut JoinReplyRx,
  closed_msg: &'static str,
  invalid_msg: &'static str,
) -> Result<Option<ParallelReply>> {
  let reply = match reply_rx.try_recv() {
    Ok(reply) => reply,
    Err(TryRecvErr::Empty) => return Ok(None),
    Err(TryRecvErr::Closed) => {
      client.cancel(job_id);
      return Err(Error::Invalid(closed_msg));
    }
  };
  if let ParallelReply::Error { kind } = reply {
    client.cancel(job_id);
    return Err(map_parallel_error(kind, invalid_msg));
  }
  Ok(Some(reply))
}

/// Same-core job mailbox sender owned by the worker dispatcher.
type LocalJobTx = AsyncTx<spsc::Seg<ParallelJob>>;

/// One spawned per-job task tracked by the worker dispatcher.
struct JobRoute {
  tx: LocalJobTx,
  handle: JoinHandle<()>,
}

/// Runs the non-blocking worker dispatcher until its queues close.
///
/// The dispatcher never awaits a job body: it spawns one same-core task per
/// job id and forwards later messages through that job's local mailbox, so a
/// job blocked on bounded reply backpressure cannot stall another job.
pub(crate) async fn run_worker(mut worker: ParallelWorker) {
  let mut routes: HashMap<u64, JobRoute> = HashMap::default();
  loop {
    routes.retain(|_, route| !route.handle.is_finished());
    let event = {
      let ParallelWorker { rx, cancel_rx, .. } = &mut worker;
      hio::select(rx.recv_async(), cancel_rx.recv_async()).await
    };
    match event {
      Either::Left(Ok(job)) => dispatch_worker_job(&mut routes, worker.worker_idx, job),
      Either::Left(Err(_)) | Either::Right(Err(_)) => break,
      Either::Right(Ok(job_id)) => {
        if let Some(route) = routes.remove(&job_id) {
          route.handle.cancel();
        }
      }
    }
  }
  for (_, route) in routes.drain() {
    route.handle.cancel();
  }
}

/// Routes one worker message to a fresh or already spawned job task.
fn dispatch_worker_job(routes: &mut HashMap<u64, JobRoute>, worker_idx: usize, job: ParallelJob) {
  match job {
    job @ ParallelJob::Init { job_id, .. } => {
      let (tx, rx) = spsc::unbounded_async::<ParallelJob>();
      let handle = spawn_local(run_agg_job(worker_idx, rx, job));
      routes.insert(job_id, JobRoute { tx, handle });
    }
    job @ ParallelJob::JoinInit { job_id, .. } => {
      let (tx, rx) = spsc::unbounded_async::<ParallelJob>();
      let handle = spawn_local(run_join_job(worker_idx, rx, job));
      routes.insert(job_id, JobRoute { tx, handle });
    }
    job => {
      let job_id = job.job_id();
      let Some(route) = routes.get(&job_id) else {
        return;
      };
      if route.tx.try_send(job).is_err()
        && let Some(route) = routes.remove(&job_id)
      {
        route.handle.cancel();
      }
    }
  }
}
