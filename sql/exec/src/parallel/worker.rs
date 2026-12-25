//! Worker-core dispatcher running isolated per-job bounded mailboxes.

use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  pin::pin,
  result::Result as CoreResult,
  task::Poll,
};
use std::rc::Rc;

use hio::{Either, JoinHandle, spawn_local};
use hio_chan::{LocalTx, Mux, RecvErr, SendErr, TrySendErr, spsc};
use hio_sync::Notify;
use ihash::HashMap;

use crate::parallel::{
  agg_worker::run_agg_job,
  bus::{LocalJobRx, PARALLEL_QUEUE_CAP, ParallelJob, ParallelWorker},
  hash_join::run_join_job,
};

/// Same-core bounded job mailbox sender owned by the worker dispatcher.
type LocalJobTx = LocalTx<spsc::Ring<ParallelJob>>;

/// One spawned per-job task tracked by the worker dispatcher.
struct JobRoute {
  tx: LocalJobTx,
  handle: JoinHandle<()>,
}

struct JobDoneGuard {
  job_id: u64,
  done_li: Rc<RefCell<Vec<u64>>>,
  done_notify: Rc<Notify>,
}

impl Drop for JobDoneGuard {
  fn drop(&mut self) {
    self.done_li.borrow_mut().push(self.job_id);
    self.done_notify.notify_waiter_li();
  }
}

struct WorkerState {
  worker_idx: usize,
  routes: HashMap<u64, JobRoute>,
  route_cnt: Rc<Cell<usize>>,
  done_li: Rc<RefCell<Vec<u64>>>,
  done_notify: Rc<Notify>,
}

impl WorkerState {
  fn sync_route_cnt(&self, extra: usize) {
    self.route_cnt.set(self.routes.len().saturating_add(extra));
  }

  fn drain_done(&mut self) {
    let mut done_li = self.done_li.borrow_mut();
    if done_li.is_empty() {
      return;
    }
    for job_id in done_li.drain(..) {
      self.routes.remove(&job_id);
    }
    drop(done_li);
    self.sync_route_cnt(0);
  }

  fn cancel_route(&mut self, job_id: u64) {
    if let Some(route) = self.routes.remove(&job_id) {
      route.handle.cancel();
      self.sync_route_cnt(0);
    }
  }

  fn spawn_route(
    &mut self,
    job_id: u64,
    is_join: bool,
    init: ParallelJob,
    rx: LocalJobRx,
    tx: LocalJobTx,
  ) {
    let guard = JobDoneGuard {
      job_id,
      done_li: Rc::clone(&self.done_li),
      done_notify: Rc::clone(&self.done_notify),
    };
    let worker_idx = self.worker_idx;
    let handle = if is_join {
      spawn_local(async move {
        let _guard = guard;
        run_join_job(worker_idx, rx, init).await;
      })
    } else {
      spawn_local(async move {
        let _guard = guard;
        run_agg_job(worker_idx, rx, init).await;
      })
    };
    self.routes.insert(job_id, JobRoute { tx, handle });
    self.sync_route_cnt(0);
  }
}

/// Runs the non-blocking worker dispatcher until its queues close.
///
/// Each job gets a bounded local ring (`PARALLEL_QUEUE_CAP`). When a blocked job
/// saturates its local ring, delivery awaits local capacity while continuing to
/// process cancellations, pushing real backpressure back to slow coordinators.
pub(crate) async fn run_worker(mut worker: ParallelWorker) {
  let route_cnt = Rc::clone(&worker.route_cnt);
  let mut state = WorkerState {
    worker_idx: worker.worker_idx,
    routes: HashMap::default(),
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
      hio::select(
        hio::select(rx.recv_async(), cancel_rx.recv_async()),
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
    route.handle.cancel();
  }
  state.sync_route_cnt(0);
}

enum DeliverStep {
  Sent(CoreResult<(), SendErr<ParallelJob>>),
  Cancel(CoreResult<u64, RecvErr>),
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
      let (tx, rx) = spsc::bounded_local_async::<ParallelJob>(PARALLEL_QUEUE_CAP);
      state.spawn_route(job_id, false, job, rx, tx);
      true
    }
    job @ ParallelJob::JoinInit { .. } if !state.routes.contains_key(&job_id) => {
      let (tx, rx) = spsc::bounded_local_async::<ParallelJob>(PARALLEL_QUEUE_CAP);
      state.spawn_route(job_id, true, job, rx, tx);
      true
    }
    job => {
      let Some(mut route) = state.routes.remove(&job_id) else {
        return true;
      };
      let pending_job = match route.tx.try_send(job) {
        Ok(()) => {
          state.routes.insert(job_id, route);
          return true;
        }
        Err(TrySendErr::Closed(_)) => {
          route.handle.cancel();
          state.sync_route_cnt(0);
          return true;
        }
        Err(TrySendErr::Full(pending_job)) => pending_job,
      };
      state.sync_route_cnt(1);
      enum DeliverOutcome {
        Sent,
        Closed,
        CancelSelf,
        CancelRxClosed,
      }
      let outcome = {
        let mut send_fut = pin!(route.tx.send(pending_job));
        loop {
          let step = poll_fn(|cx| {
            if let Poll::Ready(res) = send_fut.as_mut().poll(cx) {
              return Poll::Ready(DeliverStep::Sent(res));
            }
            let mut cancel_fut = pin!(cancel_rx.recv_async());
            if let Poll::Ready(res) = cancel_fut.as_mut().poll(cx) {
              return Poll::Ready(DeliverStep::Cancel(res));
            }
            Poll::Pending
          })
          .await;
          match step {
            DeliverStep::Sent(Ok(())) => break DeliverOutcome::Sent,
            DeliverStep::Sent(Err(_)) => break DeliverOutcome::Closed,
            DeliverStep::Cancel(Ok(cancel_id)) => {
              if cancel_id == job_id {
                break DeliverOutcome::CancelSelf;
              }
              state.cancel_route(cancel_id);
              state.sync_route_cnt(1);
            }
            DeliverStep::Cancel(Err(_)) => break DeliverOutcome::CancelRxClosed,
          }
        }
      };
      match outcome {
        DeliverOutcome::Sent => {
          state.routes.insert(job_id, route);
          state.sync_route_cnt(0);
          true
        }
        DeliverOutcome::Closed | DeliverOutcome::CancelSelf => {
          route.handle.cancel();
          state.sync_route_cnt(0);
          true
        }
        DeliverOutcome::CancelRxClosed => {
          state.routes.insert(job_id, route);
          state.sync_route_cnt(0);
          false
        }
      }
    }
  }
}
