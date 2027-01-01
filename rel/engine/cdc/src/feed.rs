//! Ordered CDC feed trait and bounded background poller with exponential idle backoff.

use core::future::Future;
use std::rc::Rc;

use anydb_base::hio_ctrl::{BackoffState, ExpBackoff};
use anydb_spi_kv::CdcSource;
use anydb_spi_type::KeyspaceCodec;
use hio_chan::{MAsyncRx, mpmc};
use hio_exec::{Either, JoinHandle, select, sleep, spawn_local, yield_now};
use hio_sync::{AbortSource, AbortToken, Notify};

use crate::{CdcChangeBatch, CdcPipeline, Error, PipelineCfg, Result};

/// Depth of the poller-to-consumer ready ring.
const CDC_READY_CAP: usize = 4;
/// Smallest idle backoff ceiling, in microseconds.
const IDLE_BACKOFF_MIN_US: u64 = 50_000;
/// Largest idle backoff ceiling, in microseconds.
const IDLE_BACKOFF_MAX_US: u64 = 1_500_000;
/// Idle polls that yield instead of sleeping before the backoff takes over.
const IDLE_YIELD_POLLS: u32 = 1;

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

#[derive(Clone, Copy, PartialEq, Eq)]
enum PollMode {
  Buffered,
  ReadyOnly,
  OnDemand,
}

/// Background CDC poller and its ready-result ring over any [`CdcSource`].
pub struct BackgroundCdcFeed {
  /// Cancellation source raced by the background poll loop.
  abort: Rc<AbortSource>,
  /// Ready batches and terminal failures produced by the poller.
  rx: MAsyncRx<mpmc::Ring<CdcReady>>,
  /// One-shot readiness signal fired after every ready-ring send.
  wake: Rc<Notify>,
  /// Wakes a demand-mode poller parked between requests.
  poll_req: Rc<Notify>,
  mode: PollMode,
  /// An on-demand request survives cancellation of the receiving future.
  in_flight: bool,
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
    spawn_feed(pipeline, Rc::new(Notify::new()), PollMode::Buffered)
  }

  /// Polls only on request, including the first poll and the one after a data batch.
  /// A cancelled receive leaves one outstanding request. Its rows must still be
  /// delivered, but an empty response triggers exactly one fresh poll.
  #[must_use]
  pub fn on_demand<S: CdcSource + 'static>(pipeline: CdcPipeline<S>) -> Self {
    spawn_feed(pipeline, Rc::new(Notify::new()), PollMode::OnDemand)
  }

  /// Wraps one pipeline that only wakes its caller for row-bearing batches.
  #[must_use]
  pub fn from_pipeline_ready_only<S: CdcSource + 'static>(
    pipeline: CdcPipeline<S>,
    wake: Rc<Notify>,
  ) -> Self {
    spawn_feed(pipeline, wake, PollMode::ReadyOnly)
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
    loop {
      let resumed = self.in_flight;
      if !resumed {
        self.in_flight = self.mode == PollMode::OnDemand;
        self.poll_req.notify_one();
      }
      let result = select(self.rx.recv(), self.abort.aborted()).await;
      self.in_flight = false;
      match result {
        Either::Left(Ok(Ok(batch))) if resumed && batch.is_empty() => continue,
        Either::Left(Ok(Ok(batch))) => return Ok(Some(batch)),
        Either::Left(Ok(Err(err))) => return Err(err),
        Either::Left(Err(_)) | Either::Right(()) => return Err(Error::Aborted),
      }
    }
  }

  fn abort(&mut self) {
    self.abort.abort();
    if let Some(task) = self.task.take() {
      task.abort();
    }
  }
}

/// Waits one idle `ReadyOnly` pause between empty polls.
///
/// The first `IDLE_YIELD_POLLS` idle polls yield so a freshly drained feed still
/// catches a burst immediately; later polls sleep for an equal-jittered
/// exponential delay. Only cancellation ends the pause early: a consumer that
/// keeps calling `next()` must not shortcut the sleep, otherwise an advancing
/// watermark turns the idle poller back into a spin loop that floods every
/// storage shard.
///
/// Returns `false` once the poller was cancelled.
async fn idle_wait(streak: u32, backoff: &mut BackoffState, token: &AbortToken) -> bool {
  let paused = if streak < IDLE_YIELD_POLLS {
    select(yield_now(), token.aborted()).await
  } else {
    select(sleep(backoff.next_equal_jitter()), token.aborted()).await
  };
  matches!(paused, Either::Left(()))
}

/// Spawns the persistent poller of one ordered CDC feed.
fn spawn_feed<S: CdcSource + 'static>(
  pipeline: CdcPipeline<S>,
  wake: Rc<Notify>,
  mode: PollMode,
) -> BackgroundCdcFeed {
  let abort = Rc::new(AbortSource::new());
  let token = abort.token();
  let (tx, rx) = mpmc::bounded_async(CDC_READY_CAP);
  let task_wake = Rc::clone(&wake);
  let poll_req = Rc::new(Notify::new());
  let task_poll_req = Rc::clone(&poll_req);
  let task = spawn_local(async move {
    let mut pipeline = pipeline;
    let mut last_sent_ts = pipeline.resolved_ts();
    let mut empty_streak = 0_u32;
    let mut backoff = ExpBackoff::new(IDLE_BACKOFF_MIN_US, IDLE_BACKOFF_MAX_US, 63).state();
    let mut wait_poll_req = mode == PollMode::OnDemand;
    loop {
      if wait_poll_req
        && matches!(
          select(task_poll_req.notified(), token.aborted()).await,
          Either::Right(())
        )
      {
        pipeline.abort();
        break;
      }
      let result = match select(pipeline.poll(), token.aborted()).await {
        Either::Left(result) => result,
        Either::Right(()) => {
          pipeline.abort();
          break;
        }
      };
      if let Ok(batch) = &result {
        let is_empty = batch.is_empty();
        let advanced = batch.resolved_ts > last_sent_ts;
        // Only a row-bearing batch is real work. An empty frame may advance the
        // watermark, but it never clears the idle backoff.
        if is_empty {
          if mode == PollMode::ReadyOnly {
            empty_streak = empty_streak.saturating_add(1);
          }
        } else {
          empty_streak = 0;
          backoff.reset();
        }
        // Catalog feeds drop idle empty frames that carry no rows and do not
        // advance `resolved_ts`, keeping the consumer asleep.
        if mode == PollMode::ReadyOnly && is_empty && !advanced {
          if !idle_wait(empty_streak, &mut backoff, &token).await {
            pipeline.abort();
            break;
          }
          continue;
        }
        if advanced {
          last_sent_ts = batch.resolved_ts;
        }
        wait_poll_req = match mode {
          PollMode::OnDemand => true,
          PollMode::Buffered => is_empty,
          PollMode::ReadyOnly => false,
        };
      }
      let terminal = result.is_err();
      let idle = matches!(&result, Ok(batch) if mode == PollMode::ReadyOnly && batch.is_empty());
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
      // A delivered empty frame leaves the poller idle: back off before the
      // next poll instead of spinning on advancing watermarks.
      if idle && !idle_wait(empty_streak, &mut backoff, &token).await {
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
    mode,
    in_flight: false,
    task: Some(task),
  }
}
