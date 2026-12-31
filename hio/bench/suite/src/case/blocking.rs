//! Blocking work offload: `hio_exec::spawn_blocking` against
//! `tokio::task::spawn_blocking`.
//!
//! A single round trip measures the queue, worker wake, closure execute and
//! result hand-back of one job. The batch scene submits 64 jobs before awaiting
//! them, so it measures the worker pool width and the completion fan-in rather
//! than the round-trip latency of one job.
//!
//! Both rows keep their runtime's default blocking pool width: `hio` caps at
//! [`hio_exec::DEFAULT_MAX_THREAD`] workers while `tokio` starts at 512, so the
//! batch row includes that product difference instead of hiding it behind a
//! synthetic pool size.

use std::{future::Future, hint::black_box, marker::PhantomData};

use tokio::task::spawn_blocking;

use crate::{
  ProfileMeta, Registry, RowMeta,
  base::{Drive, SyncCase, Work},
  lib_meta::{META_TOKIO_CT, hio_blocking_meta},
  rt::{hio_rt::HioRt, tokio_rt::TokioCt},
};

/// Jobs submitted before the batch awaits any of them.
const BATCH: u64 = 64;

/// Case wrapper pairing the real hio runtime with one blocking scene body.
struct HioBlockCase<B> {
  /// Runtime whose blocking pool and wake path the body exercises.
  rt: HioRt,
  /// Scene body parameterised only by its iteration count.
  body: fn(u64) -> B,
  /// Ties the generic output to the body pointer.
  _marker: PhantomData<B>,
}

impl<B: Future<Output = u64> + 'static> SyncCase for HioBlockCase<B> {
  const NAME: &'static str = "hio";

  fn run(&mut self, iter: u64) -> u64 {
    self.rt.drive((self.body)(iter))
  }

  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }
}

/// Case wrapper pairing the tokio current-thread runtime with one scene body.
struct TokioBlockCase<B> {
  /// Runtime whose blocking pool and wake path the body exercises.
  rt: TokioCt,
  /// Scene body parameterised only by its iteration count.
  body: fn(u64) -> B,
  /// Ties the generic output to the body pointer.
  _marker: PhantomData<B>,
}

impl<B: Future<Output = u64> + 'static> SyncCase for TokioBlockCase<B> {
  const NAME: &'static str = "tokio";

  fn run(&mut self, iter: u64) -> u64 {
    self.rt.drive((self.body)(iter))
  }
}

/// One `hio_exec::spawn_blocking` job per round trip.
async fn hio_block_round(iter: u64) -> u64 {
  for i in 0..iter {
    let val = hio_exec::spawn_blocking(move || i)
      .await
      .expect("hio blocking job");
    black_box(val);
  }
  iter
}

/// One `tokio::task::spawn_blocking` job per round trip.
async fn tk_block_round(iter: u64) -> u64 {
  for i in 0..iter {
    let val = spawn_blocking(move || i).await.expect("tokio blocking job");
    black_box(val);
  }
  iter
}

/// Submits one batch of hio blocking jobs before awaiting the batch.
async fn hio_block_batch(iter: u64) -> u64 {
  for _ in 0..iter {
    let handle_li: Vec<_> = (0..BATCH)
      .map(|i| hio_exec::spawn_blocking(move || i))
      .collect();
    for handle in handle_li {
      black_box(handle.await.expect("hio blocking batch"));
    }
  }
  // One probe of this scene runs a whole batch, so the reported work is the
  // job count and the tail probe normalises back to one job.
  iter * BATCH
}

/// Submits one batch of tokio blocking jobs before awaiting the batch.
async fn tk_block_batch(iter: u64) -> u64 {
  for _ in 0..iter {
    let handle_li: Vec<_> = (0..BATCH).map(|i| spawn_blocking(move || i)).collect();
    for handle in handle_li {
      black_box(handle.await.expect("tokio blocking batch"));
    }
  }
  iter * BATCH
}

/// Registers the blocking offload scenes.
pub(crate) fn reg(reg: &mut Registry) {
  reg.set_meta(hio_blocking_meta());
  reg.sync("spawn/blocking_round", Work::Op, Vec::new(), || {
    HioBlockCase {
      rt: HioRt::new(),
      body: hio_block_round,
      _marker: PhantomData,
    }
  });
  reg.sync(
    "spawn/blocking_batch64",
    Work::Op,
    vec![("batch", BATCH)],
    || HioBlockCase {
      rt: HioRt::new(),
      body: hio_block_batch,
      _marker: PhantomData,
    },
  );
  reg.set_meta(META_TOKIO_CT);
  reg.sync("spawn/blocking_round", Work::Op, Vec::new(), || {
    TokioBlockCase {
      rt: TokioCt::real(),
      body: tk_block_round,
      _marker: PhantomData,
    }
  });
  reg.sync(
    "spawn/blocking_batch64",
    Work::Op,
    vec![("batch", BATCH)],
    || TokioBlockCase {
      rt: TokioCt::real(),
      body: tk_block_batch,
      _marker: PhantomData,
    },
  );
  reg.set_meta(RowMeta::default());
}
