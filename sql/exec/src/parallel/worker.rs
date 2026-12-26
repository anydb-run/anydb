//! Worker-core dispatcher running isolated per-job bounded mailboxes.

use core::{
  cell::{Cell, RefCell},
  pin::pin,
};
use std::{collections::VecDeque, rc::Rc};

use hio::{Either, JoinHandle, select, spawn_local};
use hio_chan::{LocalTx, Mux, TrySendErr, spsc};
use hio_sync::Notify;
use ihash::{HashMap, HashSet};

use crate::parallel::{
  agg_worker::run_agg_job,
  bus::{LocalJobRx, PARALLEL_QUEUE_CAP, ParallelJob, ParallelWorker},
  hash_join::run_join_job,
};

/// Same-core bounded job mailbox sender owned by the worker dispatcher.
type LocalJobTx = LocalTx<spsc::Ring<ParallelJob>>;

struct JobOverflow {
  queue: RefCell<VecDeque<ParallelJob>>,
  space_wake: Notify,
  closed: Cell<bool>,
}

/// One spawned per-job task and optional overflow forwarder tracked by the worker dispatcher.
struct JobRoute {
  tx: Rc<RefCell<Option<LocalJobTx>>>,
  overflow: Rc<JobOverflow>,
  handle: JoinHandle<()>,
  deliver_handle: Option<JoinHandle<()>>,
}

struct JobDoneGuard {
  job_id: u64,
  overflow: Rc<JobOverflow>,
  done_li: Rc<RefCell<Vec<u64>>>,
  done_notify: Rc<Notify>,
}

impl Drop for JobDoneGuard {
  fn drop(&mut self) {
    self.overflow.closed.set(true);
    self.overflow.queue.borrow_mut().clear();
    self.overflow.space_wake.notify_one();
    self.done_li.borrow_mut().push(self.job_id);
    self.done_notify.notify_one();
  }
}

fn teardown_route(route: JobRoute) {
  route.overflow.closed.set(true);
  route.overflow.queue.borrow_mut().clear();
  route.overflow.space_wake.notify_one();
  if let Some(deliver) = route.deliver_handle {
    deliver.cancel();
  }
  route.handle.cancel();
}

async fn run_job_forwarder(tx_slot: Rc<RefCell<Option<LocalJobTx>>>, overflow: Rc<JobOverflow>) {
  let Some(mut tx) = tx_slot.borrow_mut().take() else {
    return;
  };
  loop {
    let next = overflow.queue.borrow_mut().pop_front();
    if let Some(job) = next {
      overflow.space_wake.notify_one();
      if tx.send(job).await.is_err() {
        overflow.closed.set(true);
        overflow.queue.borrow_mut().clear();
        overflow.space_wake.notify_one();
        return;
      }
      continue;
    }
    // Hand `tx` back once all staged messages drained so the fast path avoids spawning.
    if overflow.queue.borrow().is_empty() {
      *tx_slot.borrow_mut() = Some(tx);
      return;
    }
  }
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
  fn ensure_forwarder(&mut self, job_id: u64) {
    let Some(route) = self.routes.get_mut(&job_id) else {
      return;
    };
    if route.tx.borrow().is_some() {
      let tx_slot = Rc::clone(&route.tx);
      let overflow = Rc::clone(&route.overflow);
      route.deliver_handle = Some(spawn_local(run_job_forwarder(tx_slot, overflow)));
    }
  }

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

  fn spawn_route(
    &mut self,
    job_id: u64,
    is_join: bool,
    init: ParallelJob,
    rx: LocalJobRx,
    tx: LocalJobTx,
  ) {
    let overflow = Rc::new(JobOverflow {
      queue: RefCell::new(VecDeque::new()),
      space_wake: Notify::new(),
      closed: Cell::new(false),
    });
    let guard = JobDoneGuard {
      job_id,
      overflow: Rc::clone(&overflow),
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
    self.routes.insert(
      job_id,
      JobRoute {
        tx: Rc::new(RefCell::new(Some(tx))),
        overflow,
        handle,
        deliver_handle: None,
      },
    );
    self.sync_route_cnt();
  }
}

/// Runs the non-blocking worker dispatcher until its queues close.
///
/// Each job gets a bounded local ring (`PARALLEL_QUEUE_CAP`). Overflowed jobs
/// hand off through a bounded per-job forwarder so blocked jobs never stall
/// `Finish` or `Cancel` delivery for sibling jobs on the same worker core.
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

/// Waits for a bounded per-job overflow slot while keeping `cancel_rx` armed across polls.
async fn wait_overflow_slot(
  state: &mut WorkerState,
  cancel_rx: &mut Mux<spsc::Ring<u64>>,
  job_id: u64,
  overflow: Rc<JobOverflow>,
  pending_job: ParallelJob,
) -> bool {
  'rearm: loop {
    let mut cancel_fut = pin!(cancel_rx.recv_async());
    loop {
      state.drain_done();
      if overflow.closed.get() || !state.routes.contains_key(&job_id) {
        state.cancel_route(job_id);
        return true;
      }
      if overflow.queue.borrow().len() < PARALLEL_QUEUE_CAP {
        overflow.queue.borrow_mut().push_back(pending_job);
        state.ensure_forwarder(job_id);
        return true;
      }
      let mut wait_fut = pin!(overflow.space_wake.notified());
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
      let (overflow, tx_slot) = {
        let Some(route) = state.routes.get(&job_id) else {
          return true;
        };
        (Rc::clone(&route.overflow), Rc::clone(&route.tx))
      };
      if overflow.closed.get() {
        state.cancel_route(job_id);
        return true;
      }
      let mut pending_slot = Some(job);
      let mut closed = false;
      if overflow.queue.borrow().is_empty()
        && let Some(tx) = tx_slot.borrow().as_ref()
        && let Some(job) = pending_slot.take()
      {
        match tx.try_send(job) {
          Ok(()) => return true,
          Err(TrySendErr::Closed(_)) => closed = true,
          Err(TrySendErr::Full(job)) => pending_slot = Some(job),
        }
      }
      if closed {
        state.cancel_route(job_id);
        return true;
      }

      if overflow.queue.borrow().len() < PARALLEL_QUEUE_CAP
        && let Some(pending_job) = pending_slot.take()
      {
        overflow.queue.borrow_mut().push_back(pending_job);
      }
      state.ensure_forwarder(job_id);
      let Some(pending_job) = pending_slot else {
        return true;
      };
      wait_overflow_slot(state, cancel_rx, job_id, overflow, pending_job).await
    }
  }
}
