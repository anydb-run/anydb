//! Single-core synchronization primitive scenes, one adapter per library.
//!
//! Every scene body is written twice, once against `hio_sync` and once
//! against `tokio::sync`, and each pair runs on its own runtime adapter, so
//! the rows compare the uncontended fast path of the primitive itself.

#[cfg(any(feature = "bench-hiosync", feature = "bench-tokio"))]
use std::{future::Future, hint::black_box, marker::PhantomData, rc::Rc};

#[cfg(feature = "bench-hiosync")]
use hio_chan::oneshot as qsync_oneshot;
#[cfg(feature = "bench-hiosync")]
use hio_sync::mpsc as qsync_mpsc;
#[cfg(feature = "bench-tokio")]
use tokio::sync::{
  Mutex as TkMutex, Notify as TkNotify, RwLock as TkRwLock, Semaphore as TkSemaphore,
  mpsc as tk_mpsc, oneshot as tk_oneshot,
};

#[cfg(feature = "bench-hiosync")]
use crate::lib_meta::META_HIO_SYNC;
#[cfg(feature = "bench-tokio")]
use crate::lib_meta::META_TOKIO_CT;
#[cfg(feature = "bench-hiosync")]
use crate::rt::hio_rt::HioCore;
#[cfg(feature = "bench-tokio")]
use crate::rt::tokio_rt::TokioCt;
use crate::{
  Registry, RowMeta,
  base::{Drive, SyncCase, Work},
};

/// Bounded capacity of the mpsc round trip scene.
#[cfg(any(feature = "bench-hiosync", feature = "bench-tokio"))]
const MPSC_BOUND: usize = 1024;

/// Case wrapper pairing the hio runtime adapter with one scene body.
#[cfg(feature = "bench-hiosync")]
struct HioSyncCase<B> {
  rt: HioCore,
  body: fn(u64) -> B,
  _marker: PhantomData<B>,
}

#[cfg(feature = "bench-hiosync")]
impl<B: Future<Output = u64> + 'static> SyncCase for HioSyncCase<B> {
  const NAME: &'static str = HioCore::NAME;
  fn run(&mut self, iter: u64) -> u64 {
    self.rt.drive((self.body)(iter))
  }
}

/// Case wrapper pairing the tokio runtime adapter with one scene body.
#[cfg(feature = "bench-tokio")]
struct TokioSyncCase<B> {
  rt: TokioCt,
  body: fn(u64) -> B,
  _marker: PhantomData<B>,
}

#[cfg(feature = "bench-tokio")]
impl<B: Future<Output = u64> + 'static> SyncCase for TokioSyncCase<B> {
  const NAME: &'static str = TokioCt::NAME;
  fn run(&mut self, iter: u64) -> u64 {
    self.rt.drive((self.body)(iter))
  }
}

/// Uncontended mutex lock-unlock rounds on `hio_sync`.
#[cfg(feature = "bench-hiosync")]
async fn hio_mutex_round(iter: u64) -> u64 {
  let m = hio_sync::Mutex::new(0_u64);
  let mut acc = 0_u64;
  for _ in 0..iter {
    let mut g = m.lock().await;
    *g += 1;
    acc = acc.wrapping_add(*g);
    drop(g);
  }
  black_box(acc);
  iter
}

/// Uncontended mutex lock-unlock rounds on `tokio::sync`.
#[cfg(feature = "bench-tokio")]
async fn tk_mutex_round(iter: u64) -> u64 {
  let m = TkMutex::new(0_u64);
  let mut acc = 0_u64;
  for _ in 0..iter {
    let mut g = m.lock().await;
    *g += 1;
    acc = acc.wrapping_add(*g);
    drop(g);
  }
  black_box(acc);
  iter
}

/// Uncontended shared read rounds on `hio_sync::RwLock`.
#[cfg(feature = "bench-hiosync")]
async fn hio_rwlock_read_round(iter: u64) -> u64 {
  let lock = hio_sync::RwLock::new(0_u64);
  let mut acc = 0_u64;
  for _ in 0..iter {
    let guard = lock.read().await;
    acc = acc.wrapping_add(*guard);
    drop(guard);
  }
  black_box(acc);
  iter
}

/// Uncontended shared read rounds on `tokio::sync::RwLock`.
#[cfg(feature = "bench-tokio")]
async fn tk_rwlock_read_round(iter: u64) -> u64 {
  let lock = TkRwLock::new(0_u64);
  let mut acc = 0_u64;
  for _ in 0..iter {
    let guard = lock.read().await;
    acc = acc.wrapping_add(*guard);
    drop(guard);
  }
  black_box(acc);
  iter
}

/// Uncontended exclusive write rounds on `hio_sync::RwLock`.
#[cfg(feature = "bench-hiosync")]
async fn hio_rwlock_write_round(iter: u64) -> u64 {
  let lock = hio_sync::RwLock::new(0_u64);
  let mut acc = 0_u64;
  for _ in 0..iter {
    let mut guard = lock.write().await;
    *guard = guard.wrapping_add(1);
    acc = acc.wrapping_add(*guard);
    drop(guard);
  }
  black_box(acc);
  iter
}

/// Uncontended exclusive write rounds on `tokio::sync::RwLock`.
#[cfg(feature = "bench-tokio")]
async fn tk_rwlock_write_round(iter: u64) -> u64 {
  let lock = TkRwLock::new(0_u64);
  let mut acc = 0_u64;
  for _ in 0..iter {
    let mut guard = lock.write().await;
    *guard = guard.wrapping_add(1);
    acc = acc.wrapping_add(*guard);
    drop(guard);
  }
  black_box(acc);
  iter
}

/// Semaphore permit acquire-release rounds on `hio_sync`.
#[cfg(feature = "bench-hiosync")]
async fn hio_sem_round(iter: u64) -> u64 {
  let s = hio_sync::Semaphore::new(1);
  let mut acc = 0_u64;
  for i in 0..iter {
    let permit = s.acquire(1).await.expect("permit");
    acc = acc.wrapping_add(permit.cnt() as u64 + i);
    drop(permit);
  }
  black_box(acc);
  iter
}

/// Semaphore permit acquire-release rounds on `tokio::sync`.
#[cfg(feature = "bench-tokio")]
async fn tk_sem_round(iter: u64) -> u64 {
  let s = TkSemaphore::new(1);
  let mut acc = 0_u64;
  for i in 0..iter {
    let permit = s.acquire().await.expect("permit");
    acc = acc.wrapping_add(i);
    drop(permit);
  }
  black_box(acc);
  iter
}

/// Oneshot create-send-await round trips on `hio_sync`.
#[cfg(feature = "bench-hiosync")]
async fn hio_oneshot_round(iter: u64) -> u64 {
  let mut checksum = 0_u64;
  for i in 0..iter {
    let (tx, rx) = qsync_oneshot::channel::<u64>();
    tx.send(i).expect("oneshot send");
    checksum = checksum.wrapping_add(rx.await.expect("oneshot recv"));
  }
  black_box(checksum);
  iter
}

/// Oneshot create-send-await round trips on `tokio::sync`.
#[cfg(feature = "bench-tokio")]
async fn tk_oneshot_round(iter: u64) -> u64 {
  let mut checksum = 0_u64;
  for i in 0..iter {
    let (tx, rx) = tk_oneshot::channel::<u64>();
    tx.send(i).expect("oneshot send");
    checksum = checksum.wrapping_add(rx.await.expect("oneshot recv"));
  }
  black_box(checksum);
  iter
}

/// Producer task and consumer drain over one bounded channel on `hio_sync`.
#[cfg(feature = "bench-hiosync")]
async fn hio_mpsc_round(iter: u64) -> u64 {
  let (tx, mut rx) = qsync_mpsc::channel::<u64>(MPSC_BOUND);
  let prod = HioCore::spawn(async move {
    for i in 0..iter {
      // The consumer drains every item, so the channel cannot close early.
      tx.send(i).await.expect("mpsc send");
    }
  });
  let mut sum = 0_u64;
  for _ in 0..iter {
    sum = sum.wrapping_add(rx.recv().await.expect("mpsc recv"));
  }
  prod.await;
  black_box(sum);
  iter
}

/// Producer task and consumer drain over one bounded channel on `tokio::sync`.
#[cfg(feature = "bench-tokio")]
async fn tk_mpsc_round(iter: u64) -> u64 {
  let (tx, mut rx) = tk_mpsc::channel::<u64>(MPSC_BOUND);
  let prod = TokioCt::spawn(async move {
    for i in 0..iter {
      tx.send(i).await.expect("mpsc send");
    }
  });
  let mut sum = 0_u64;
  for _ in 0..iter {
    sum = sum.wrapping_add(rx.recv().await.expect("mpsc recv"));
  }
  prod.await;
  black_box(sum);
  iter
}

/// Two tasks ping-ponging through two `Notify` instances on `hio_sync`.
#[cfg(feature = "bench-hiosync")]
async fn hio_notify_round(iter: u64) -> u64 {
  let n1 = Rc::new(hio_sync::Notify::new());
  let n2 = Rc::new(hio_sync::Notify::new());
  let peer = HioCore::spawn({
    let (n1, n2) = (Rc::clone(&n1), Rc::clone(&n2));
    async move {
      for _ in 0..iter {
        n1.notified().await;
        n2.notify_one();
      }
    }
  });
  for _ in 0..iter {
    n1.notify_one();
    n2.notified().await;
  }
  peer.await;
  iter
}

/// Two tasks ping-ponging through two `Notify` instances on `tokio::sync`.
#[cfg(feature = "bench-tokio")]
async fn tk_notify_round(iter: u64) -> u64 {
  let n1 = Rc::new(TkNotify::new());
  let n2 = Rc::new(TkNotify::new());
  let peer = TokioCt::spawn({
    let (n1, n2) = (Rc::clone(&n1), Rc::clone(&n2));
    async move {
      for _ in 0..iter {
        n1.notified().await;
        n2.notify_one();
      }
    }
  });
  for _ in 0..iter {
    n1.notify_one();
    n2.notified().await;
  }
  peer.await;
  iter
}

/// Guard enter-exit round trips on `hio_sync::Gate`.
#[cfg(feature = "bench-hiosync")]
async fn hio_gate_round(iter: u64) -> u64 {
  let gate = hio_sync::Gate::new();
  let mut acc = 0_u64;
  for i in 0..iter {
    let guard = gate.enter().expect("open gate");
    acc = acc.wrapping_add(i);
    drop(guard);
  }
  gate.close().await;
  black_box(acc);
  iter
}

/// Registers every synchronization scene on the matching adapter.
pub(crate) fn reg(reg: &mut Registry) {
  #[cfg(feature = "bench-hiosync")]
  {
    reg.set_meta(META_HIO_SYNC);
    reg.sync("sync/gate_round", Work::Op, vec![], || HioSyncCase {
      rt: HioCore::new(),
      body: hio_gate_round,
      _marker: PhantomData,
    });
    reg.sync("sync/mutex_lock", Work::Op, vec![], || HioSyncCase {
      rt: HioCore::new(),
      body: hio_mutex_round,
      _marker: PhantomData,
    });
    reg.sync("sync/rwlock_read", Work::Op, vec![], || HioSyncCase {
      rt: HioCore::new(),
      body: hio_rwlock_read_round,
      _marker: PhantomData,
    });
    reg.sync("sync/rwlock_write", Work::Op, vec![], || HioSyncCase {
      rt: HioCore::new(),
      body: hio_rwlock_write_round,
      _marker: PhantomData,
    });
    reg.sync("sync/sem_round", Work::Op, vec![], || HioSyncCase {
      rt: HioCore::new(),
      body: hio_sem_round,
      _marker: PhantomData,
    });
    reg.sync("sync/oneshot_rt", Work::Msg, vec![], || HioSyncCase {
      rt: HioCore::new(),
      body: hio_oneshot_round,
      _marker: PhantomData,
    });
    reg.sync(
      "sync/mpsc_pair",
      Work::Msg,
      vec![("bound", MPSC_BOUND as u64)],
      || HioSyncCase {
        rt: HioCore::new(),
        body: hio_mpsc_round,
        _marker: PhantomData,
      },
    );
    reg.sync("sync/notify_pingpong", Work::Msg, vec![], || HioSyncCase {
      rt: HioCore::new(),
      body: hio_notify_round,
      _marker: PhantomData,
    });
  }
  #[cfg(feature = "bench-tokio")]
  {
    reg.set_meta(META_TOKIO_CT);
    reg.sync("sync/mutex_lock", Work::Op, vec![], || TokioSyncCase {
      rt: TokioCt::real(),
      body: tk_mutex_round,
      _marker: PhantomData,
    });
    reg.sync("sync/rwlock_read", Work::Op, vec![], || TokioSyncCase {
      rt: TokioCt::real(),
      body: tk_rwlock_read_round,
      _marker: PhantomData,
    });
    reg.sync("sync/rwlock_write", Work::Op, vec![], || TokioSyncCase {
      rt: TokioCt::real(),
      body: tk_rwlock_write_round,
      _marker: PhantomData,
    });
    reg.sync("sync/sem_round", Work::Op, vec![], || TokioSyncCase {
      rt: TokioCt::real(),
      body: tk_sem_round,
      _marker: PhantomData,
    });
    reg.sync("sync/oneshot_rt", Work::Msg, vec![], || TokioSyncCase {
      rt: TokioCt::real(),
      body: tk_oneshot_round,
      _marker: PhantomData,
    });
    reg.sync(
      "sync/mpsc_pair",
      Work::Msg,
      vec![("bound", MPSC_BOUND as u64)],
      || TokioSyncCase {
        rt: TokioCt::real(),
        body: tk_mpsc_round,
        _marker: PhantomData,
      },
    );
    reg.sync("sync/notify_pingpong", Work::Msg, vec![], || {
      TokioSyncCase {
        rt: TokioCt::real(),
        body: tk_notify_round,
        _marker: PhantomData,
      }
    });
  }
  reg.set_meta(RowMeta::default());
}
