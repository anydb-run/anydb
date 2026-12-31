//! Persistent worker pool of the blocking channel matrix.
//!
//! A timed batch must not pay `pthread_create` for every producer and consumer,
//! because the rival suites keep their worker threads alive. The pool starts
//! once per process and each batch only queues closures on it; the measured
//! region therefore covers the channel data path and one job hand-off, not
//! thread creation and teardown.

use std::{
  sync::{
    OnceLock,
    atomic::{AtomicUsize, Ordering},
    mpsc::{Receiver, Sender, channel},
  },
  thread,
};

/// Threads of the shared pool, above the largest producer/consumer fan-out.
pub(crate) const POOL_THREAD_CNT: usize = 64;

/// One queued closure.
type Job = Box<dyn FnOnce() + Send + 'static>;

/// Handle of one queued job.
pub(crate) struct JobJoin<T> {
  /// Receives the closure output once the worker finished it.
  rx: Receiver<T>,
}

impl<T> JobJoin<T> {
  /// Waits for the queued job and returns its output.
  ///
  /// # Panics
  ///
  /// Panics when the worker panicked before sending its output.
  pub(crate) fn recv(self) -> T {
    self.rx.recv().expect("channel worker panicked")
  }
}

/// Worker queues of the process-wide pool.
struct Pool {
  /// One producer side per worker, picked round robin.
  tx_li: Vec<Sender<Job>>,
  /// Next worker index.
  next: AtomicUsize,
}

/// Starts the pool on first use.
fn pool() -> &'static Pool {
  static POOL: OnceLock<Pool> = OnceLock::new();
  POOL.get_or_init(|| {
    let mut tx_li = Vec::with_capacity(POOL_THREAD_CNT);
    for _ in 0..POOL_THREAD_CNT {
      let (tx, rx) = channel::<Job>();
      tx_li.push(tx);
      thread::spawn(move || {
        while let Ok(job) = rx.recv() {
          job();
        }
      });
    }
    Pool {
      tx_li,
      next: AtomicUsize::new(0),
    }
  })
}

/// Queues `f` on the persistent pool and returns a handle to its output.
pub(crate) fn spawn<F, T>(f: F) -> JobJoin<T>
where
  F: FnOnce() -> T + Send + 'static,
  T: Send + 'static,
{
  let (tx, rx) = channel::<T>();
  let pool = pool();
  let idx = pool.next.fetch_add(1, Ordering::Relaxed) % pool.tx_li.len();
  pool.tx_li[idx]
    .send(Box::new(move || {
      let _ = tx.send(f());
    }))
    .expect("channel pool alive");
  JobJoin { rx }
}
