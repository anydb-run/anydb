//! Worker-core dispatcher running isolated per-job bounded mailboxes.

use core::{
  cell::{Cell, RefCell},
  pin::pin,
};
use std::rc::Rc;

use hio_chan::{Mux, spsc};
use hio_exec::{Either, JoinHandle, select, spawn_local, try_spawn_local};
use hio_sync::{ClosedError, Notify, TrySendError, mpsc};
use ihash::{HashMap, HashSet};

use crate::{
  parallel::{
    agg_worker::run_agg_job,
    bus::{PARALLEL_QUEUE_CAP, ParallelJob, ParallelWorker},
    hash_join::run_join_job,
  },
  spill::SpillDiscardTracker,
};

/// Per-job local mailbox capacity matching the previous ring plus overflow depth.
const LOCAL_JOB_QUEUE_CAP: usize = PARALLEL_QUEUE_CAP * 2;

/// Same-core bounded job mailbox sender owned by the worker dispatcher.
type LocalJobTx = mpsc::Sender<ParallelJob>;

/// Same-core bounded job mailbox receiver owned by one spawned job task.
pub(super) struct LocalJobRx {
  rx: mpsc::Receiver<ParallelJob>,
  space: Rc<Notify>,
}

impl LocalJobRx {
  /// Receives the next message and wakes the dispatcher after freeing a slot.
  pub(super) async fn recv(&mut self) -> Result<ParallelJob, ClosedError> {
    let message = self.rx.recv().await;
    self.space.notify_one();
    message.ok_or(ClosedError)
  }
}

impl Drop for LocalJobRx {
  fn drop(&mut self) {
    self.space.notify_one();
  }
}

/// One spawned per-job task tracked by the worker dispatcher.
struct JobRoute {
  tx: LocalJobTx,
  space: Rc<Notify>,
  handle: JoinHandle<()>,
}

struct JobDoneSignal {
  job_id: u64,
  done_li: Rc<RefCell<Vec<u64>>>,
  done_notify: Rc<Notify>,
}

impl Drop for JobDoneSignal {
  fn drop(&mut self) {
    self.done_li.borrow_mut().push(self.job_id);
    self.done_notify.notify_one();
  }
}

struct JobDoneGuard {
  spill_tracker: SpillDiscardTracker,
  signal: Option<JobDoneSignal>,
}

impl Drop for JobDoneGuard {
  fn drop(&mut self) {
    let Some(signal) = self.signal.take() else {
      return;
    };
    if self.spill_tracker.pending_cnt() == 0 {
      drop(signal);
      return;
    }
    let tracker = self.spill_tracker.clone();
    let _ = try_spawn_local(async move {
      let _signal = signal;
      tracker.wait_empty().await;
    });
  }
}

fn teardown_route(route: JobRoute) {
  route.handle.cancel();
}

struct WorkerState {
  worker_idx: usize,
  routes: HashMap<u64, JobRoute>,
  dying: HashSet<u64>,
  route_cnt: Rc<Cell<usize>>,
  done_li: Rc<RefCell<Vec<u64>>>,
  done_notify: Rc<Notify>,
}

impl WorkerState {
  fn sync_route_cnt(&self) {
    self
      .route_cnt
      .set(self.routes.len().saturating_add(self.dying.len()));
  }

  fn drain_done(&mut self) {
    let mut done_li = self.done_li.borrow_mut();
    if done_li.is_empty() {
      return;
    }
    let finished: Vec<u64> = done_li.drain(..).collect();
    drop(done_li);
    for job_id in finished {
      self.dying.remove(&job_id);
      if let Some(route) = self.routes.remove(&job_id) {
        teardown_route(route);
      }
    }
    self.sync_route_cnt();
  }

  fn cancel_route(&mut self, job_id: u64) {
    if let Some(route) = self.routes.remove(&job_id) {
      self.dying.insert(job_id);
      teardown_route(route);
      self.sync_route_cnt();
    }
  }

  fn spawn_route(&mut self, job_id: u64, is_join: bool, init: ParallelJob) {
    let (tx, rx) = mpsc::channel::<ParallelJob>(LOCAL_JOB_QUEUE_CAP);
    let space = Rc::new(Notify::new());
    let job_rx = LocalJobRx {
      rx,
      space: Rc::clone(&space),
    };
    let spill_tracker = SpillDiscardTracker::new();
    let guard = JobDoneGuard {
      spill_tracker: spill_tracker.clone(),
      signal: Some(JobDoneSignal {
        job_id,
        done_li: Rc::clone(&self.done_li),
        done_notify: Rc::clone(&self.done_notify),
      }),
    };
    let worker_idx = self.worker_idx;
    let handle = if is_join {
      spawn_local(async move {
        let _guard = guard;
        run_join_job(worker_idx, job_rx, init, spill_tracker).await;
      })
    } else {
      spawn_local(async move {
        let _guard = guard;
        run_agg_job(worker_idx, job_rx, init, spill_tracker).await;
      })
    };
    self.routes.insert(job_id, JobRoute { tx, space, handle });
    self.sync_route_cnt();
  }
}

/// Runs the non-blocking worker dispatcher until its queues close.
///
/// Each job gets a bounded local mailbox. A blocked job parks only its own
/// sender retry so sibling jobs and `Finish` or `Cancel` keep flowing.
pub(crate) async fn run_worker(mut worker: ParallelWorker) {
  let route_cnt = Rc::clone(&worker.route_cnt);
  let mut state = WorkerState {
    worker_idx: worker.worker_idx,
    routes: HashMap::default(),
    dying: HashSet::default(),
    route_cnt,
    done_li: Rc::new(RefCell::new(Vec::new())),
    done_notify: Rc::new(Notify::new()),
  };
  loop {
    state.drain_done();
    while let Ok(job_id) = worker.cancel_rx.try_recv() {
      state.cancel_route(job_id);
    }
    let event = {
      let ParallelWorker { rx, cancel_rx, .. } = &mut worker;
      select(
        select(rx.recv_async(), cancel_rx.recv_async()),
        state.done_notify.notified(),
      )
      .await
    };
    state.drain_done();
    match event {
      Either::Left(Either::Left(Ok(job))) => {
        if !dispatch_worker_job(&mut state, &mut worker.cancel_rx, job).await {
          break;
        }
      }
      Either::Left(Either::Left(Err(_))) | Either::Left(Either::Right(Err(_))) => break,
      Either::Left(Either::Right(Ok(job_id))) => state.cancel_route(job_id),
      Either::Right(()) => {}
    }
  }
  for (_, route) in state.routes.drain() {
    teardown_route(route);
  }
  state.dying.clear();
  state.sync_route_cnt();
}

/// Waits for one job mailbox slot while keeping `cancel_rx` armed across polls.
async fn wait_job_slot(
  state: &mut WorkerState,
  cancel_rx: &mut Mux<spsc::Ring<u64>>,
  job_id: u64,
  tx: LocalJobTx,
  space: Rc<Notify>,
  mut pending_job: ParallelJob,
) -> bool {
  'rearm: loop {
    let mut cancel_fut = pin!(cancel_rx.recv_async());
    loop {
      state.drain_done();
      if !state.routes.contains_key(&job_id) {
        return true;
      }
      match tx.try_send(pending_job) {
        Ok(()) => return true,
        Err(TrySendError::Closed(_)) => {
          state.cancel_route(job_id);
          return true;
        }
        Err(TrySendError::Full(job)) => pending_job = job,
      }
      let mut wait_fut = pin!(space.notified());
      match select(&mut wait_fut, &mut cancel_fut).await {
        Either::Left(()) => {}
        Either::Right(Ok(cancel_id)) => {
          state.cancel_route(cancel_id);
          if cancel_id == job_id {
            return true;
          }
          continue 'rearm;
        }
        Either::Right(Err(_)) => return false,
      }
    }
  }
}

/// Routes one worker message to a fresh or existing bounded job mailbox.
///
/// Returns `false` when `cancel_rx` closes so the outer worker shuts down cleanly.
async fn dispatch_worker_job(
  state: &mut WorkerState,
  cancel_rx: &mut Mux<spsc::Ring<u64>>,
  job: ParallelJob,
) -> bool {
  let job_id = job.job_id();
  match job {
    job @ ParallelJob::Init { .. } if !state.routes.contains_key(&job_id) => {
      state.spawn_route(job_id, false, job);
      true
    }
    job @ ParallelJob::JoinInit { .. } if !state.routes.contains_key(&job_id) => {
      state.spawn_route(job_id, true, job);
      true
    }
    job => {
      let (tx, space) = {
        let Some(route) = state.routes.get(&job_id) else {
          return true;
        };
        (route.tx.clone(), Rc::clone(&route.space))
      };
      match tx.try_send(job) {
        Ok(()) => true,
        Err(TrySendError::Closed(_)) => {
          state.cancel_route(job_id);
          true
        }
        Err(TrySendError::Full(job)) => {
          wait_job_slot(state, cancel_rx, job_id, tx, space, job).await
        }
      }
    }
  }
}
