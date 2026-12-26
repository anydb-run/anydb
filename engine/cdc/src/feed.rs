//! Ordered CDC feed trait and bounded background poller with exponential idle backoff.

use core::{future::Future, time::Duration};
use std::rc::Rc;

use anydb_spi_kv::CdcSource;
use anydb_spi_type::KeyspaceCodec;
use hio::{Either, JoinHandle, select, spawn_local, time::sleep, yield_now};
use hio_chan::{MAsyncRx, mpmc};
use hio_sync::{AbortSource, Notify};

use crate::{CdcChangeBatch, CdcPipeline, Error, PipelineCfg, Result};

/// Depth of the poller-to-consumer ready ring.
const CDC_READY_CAP: usize = 4;
const IDLE_BACKOFF_MIN_US: u64 = 250;
const IDLE_BACKOFF_MAX_US: u64 = 32_000;
const IDLE_YIELD_POLLS: u32 = 8;

/// One result produced by the background poller.
type CdcReady = Result<CdcChangeBatch>;

/// Static contract of one ordered CDC feed.
///
/// The trait returns a concrete future instead of a boxed one, so a feed body
/// stays monomorphised and the consumer loop never sees a `dyn` dispatch.
pub trait CdcFeedSpi {
  /// Waits for the next ordered batch, or yields `None` when a feed body has
  /// no pending batch.
  fn next(&mut self) -> impl Future<Output = Result<Option<CdcChangeBatch>>>;

  /// Cancels the feed and releases its background resources.
  fn abort(&mut self);
}

/// Persistent ordered CDC feed consumed by an engine front end.
pub struct RuntimeCdcFeed<S: CdcFeedSpi = BackgroundCdcFeed> {
  inner: S,
}

impl<S: CdcFeedSpi> RuntimeCdcFeed<S> {
  /// Wraps one already built feed body.
  #[must_use]
  pub const fn new(inner: S) -> Self {
    Self { inner }
  }

  /// Waits for the next ordered batch.
  ///
  /// # Errors
  ///
  /// Forwards the pipeline abort, ordering or spill-buffer failure.
  pub async fn next(&mut self) -> Result<Option<CdcChangeBatch>> {
    self.inner.next().await
  }

  /// Cancels the feed and stops its background poller.
  pub fn abort(&mut self) {
    self.inner.abort();
  }
}

/// Background CDC poller and its ready-result ring over any [`CdcSource`].
pub struct BackgroundCdcFeed {
  /// Cancellation source raced by the background poll loop.
  abort: Rc<AbortSource>,
  /// Ready batches and terminal failures produced by the poller.
  rx: MAsyncRx<mpmc::Ring<CdcReady>>,
  /// One-shot readiness signal fired after every ready-ring send.
  wake: Rc<Notify>,
  /// Wakes an idle-backed-off poller immediately when `next()` is invoked.
  poll_req: Rc<Notify>,
  /// Local task owning the pipeline, aborted on shutdown and drop.
  task: Option<JoinHandle<()>>,
}

impl BackgroundCdcFeed {
  /// Spawns a background poller from one [`CdcSource`] and keyspace codec.
  #[must_use]
  pub fn from_source<S: CdcSource + 'static>(
    source: S,
    keyspace: KeyspaceCodec,
    cfg: PipelineCfg,
  ) -> Self {
    Self::from_pipeline(CdcPipeline::new(source, keyspace, cfg))
  }

  /// Wraps one already built pipeline behind the background poller.
  #[must_use]
  pub fn from_pipeline<S: CdcSource + 'static>(pipeline: CdcPipeline<S>) -> Self {
    spawn_feed(pipeline, Rc::new(Notify::new()), false)
  }

  /// Wraps one pipeline that only wakes its caller for row-bearing batches.
  #[must_use]
  pub fn from_pipeline_ready_only<S: CdcSource + 'static>(
    pipeline: CdcPipeline<S>,
    wake: Rc<Notify>,
  ) -> Self {
    spawn_feed(pipeline, wake, true)
  }

  /// The readiness signal fired after every ready-ring send.
  #[must_use]
  pub fn ready_wake(&self) -> Rc<Notify> {
    Rc::clone(&self.wake)
  }
}

impl Drop for BackgroundCdcFeed {
  fn drop(&mut self) {
    self.abort.abort();
    if let Some(task) = self.task.take() {
      task.abort();
    }
  }
}

impl CdcFeedSpi for BackgroundCdcFeed {
  async fn next(&mut self) -> Result<Option<CdcChangeBatch>> {
    if self.abort.is_aborted() {
      return Err(Error::Aborted);
    }
    self.poll_req.notify_one();
    match select(self.rx.recv(), self.abort.aborted()).await {
      Either::Left(Ok(Ok(batch))) => Ok(Some(batch)),
      Either::Left(Ok(Err(err))) => Err(err),
      Either::Left(Err(_)) | Either::Right(()) => Err(Error::Aborted),
    }
  }

  fn abort(&mut self) {
    self.abort.abort();
    if let Some(task) = self.task.take() {
      task.abort();
    }
  }
}

/// Spawns the persistent poller of one ordered CDC feed.
fn spawn_feed<S: CdcSource + 'static>(
  pipeline: CdcPipeline<S>,
  wake: Rc<Notify>,
  ready_only: bool,
) -> BackgroundCdcFeed {
  let abort = Rc::new(AbortSource::new());
  let token = abort.token();
  let (tx, rx) = mpmc::bounded_async(CDC_READY_CAP);
  let task_wake = Rc::clone(&wake);
  let poll_req = Rc::new(Notify::new());
  let task_poll_req = Rc::clone(&poll_req);
  let task = spawn_local(async move {
    let mut pipeline = pipeline;
    let mut empty_streak = 0_u32;
    let mut backoff_us = IDLE_BACKOFF_MIN_US;
    loop {
      let result = match select(pipeline.poll(), token.aborted()).await {
        Either::Left(result) => result,
        Either::Right(()) => {
          pipeline.abort();
          break;
        }
      };
      // Catalog feeds drop idle empty frames and back off exponentially up to
      // 32ms so quiet cores do not spin on timers while still waking on `next()`.
      if ready_only && matches!(&result, Ok(batch) if batch.is_empty()) {
        empty_streak = empty_streak.saturating_add(1);
        let paused = if empty_streak < IDLE_YIELD_POLLS {
          match select(
            yield_now(),
            select(task_poll_req.notified(), token.aborted()),
          )
          .await
          {
            Either::Left(()) => Either::Left(()),
            Either::Right(Either::Left(())) => {
              empty_streak = 0;
              backoff_us = IDLE_BACKOFF_MIN_US;
              Either::Left(())
            }
            Either::Right(Either::Right(())) => Either::Right(()),
          }
        } else {
          let delay = Duration::from_micros(backoff_us);
          backoff_us = backoff_us.saturating_mul(2).min(IDLE_BACKOFF_MAX_US);
          match select(
            sleep(delay),
            select(task_poll_req.notified(), token.aborted()),
          )
          .await
          {
            Either::Left(()) => Either::Left(()),
            Either::Right(Either::Left(())) => {
              empty_streak = 0;
              backoff_us = IDLE_BACKOFF_MIN_US;
              Either::Left(())
            }
            Either::Right(Either::Right(())) => Either::Right(()),
          }
        };
        match paused {
          Either::Left(()) => continue,
          Either::Right(()) => {
            pipeline.abort();
            break;
          }
        }
      }
      empty_streak = 0;
      backoff_us = IDLE_BACKOFF_MIN_US;
      let terminal = result.is_err();
      match select(tx.send(result), token.aborted()).await {
        Either::Left(Ok(())) => task_wake.notify_one(),
        Either::Left(Err(_)) | Either::Right(()) => {
          pipeline.abort();
          break;
        }
      }
      if terminal {
        pipeline.abort();
        break;
      }
    }
  });
  BackgroundCdcFeed {
    abort,
    rx,
    wake,
    poll_req,
    task: Some(task),
  }
}
