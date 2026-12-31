//! Catalog feed readiness wakeup contract.

use core::{cell::Cell, error, future::pending, time::Duration};
use std::rc::Rc;

use anydb_base::{Tso, tso_to_hlc};
use anydb_cdc::{CdcPipeline, PipelineCfg};
use anydb_runtime::runtime::{BackgroundCdcFeed, CdcFeedSpi};
use anydb_spi_kv::{CdcCursor, CdcPage, CdcSource, KvResult};
use anydb_spi_type::{DeadlineMs, EngineId, KeyspaceCodec, KeyspaceId};
use hio::Runtime;
use hio_exec::{sleep, timeout};
use hio_sync::Notify;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Feed source that produces one empty batch only after its gate is released.
#[derive(Clone)]
struct GateSource {
  gate: Rc<Notify>,
  released: Cell<bool>,
}

impl CdcSource for GateSource {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    if !self.released.replace(true) {
      self.gate.notified().await;
    }
    Ok(CdcPage {
      event_li: Vec::new(),
      next_cursor: after,
      has_more: false,
    })
  }
}

/// Feed source that returns one idle batch and then parks forever.
#[derive(Clone)]
struct IdleSource {
  first: Cell<bool>,
  polls: Rc<Cell<usize>>,
}

impl CdcSource for IdleSource {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.polls.set(self.polls.get().saturating_add(1));
    if self.first.replace(true) {
      pending().await
    } else {
      Ok(CdcPage {
        event_li: Vec::new(),
        next_cursor: after,
        has_more: false,
      })
    }
  }
}

#[test]
fn ready_wake_fires_after_a_batch_reaches_the_ring() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let cfg = PipelineCfg::new(EngineId::PG, Tso::new(1));
    let gate = Rc::new(Notify::new());
    let pipeline = CdcPipeline::new(
      GateSource {
        gate: Rc::clone(&gate),
        released: Cell::new(false),
      },
      keyspace,
      cfg,
    );
    let mut feed = BackgroundCdcFeed::from_pipeline(pipeline);
    let wake = feed.ready_wake();
    let Err(_) = timeout(Duration::from_millis(20), wake.notified()).await else {
      return Err("an idle poller must not signal readiness".into());
    };
    gate.notify_one();
    timeout(Duration::from_secs(1), wake.notified())
      .await
      .map_err(|_| "the poller must signal readiness after queueing a batch")?;
    match feed.next().await {
      Ok(Some(batch)) => assert!(batch.is_empty()),
      Ok(None) => return Err("the queued batch was dropped".into()),
      Err(err) => return Err(format!("expected a queued batch, got {err}").into()),
    }
    Ok(())
  }))
}

#[test]
fn catalog_feed_drops_idle_empty_batches() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let cfg = PipelineCfg::new(EngineId::PG, Tso::new(1));
    let polls = Rc::new(Cell::new(0));
    let pipeline = CdcPipeline::new(
      IdleSource {
        first: Cell::new(false),
        polls: Rc::clone(&polls),
      },
      keyspace,
      cfg,
    );
    let wake = Rc::new(Notify::new());
    let mut feed = BackgroundCdcFeed::from_pipeline_ready_only(pipeline, Rc::clone(&wake));
    let wake_timed_out = timeout(Duration::from_millis(40), wake.notified())
      .await
      .is_err();
    let next_timed_out = timeout(Duration::from_millis(40), feed.next())
      .await
      .is_err();
    assert_eq!(
      (wake_timed_out, next_timed_out),
      (true, true),
      "an idle poll must neither wake nor reach the catalog core"
    );
    assert!(
      polls.get() >= 1,
      "idle poller must have polled at least once"
    );
    feed.abort();
    Ok(())
  }))
}

/// Feed source that advances `next_cursor` once with no visible rows.
#[derive(Clone)]
struct AdvancingEmptySource {
  advanced: Cell<bool>,
}

impl CdcSource for AdvancingEmptySource {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    let mut next_cursor = after;
    if !self.advanced.replace(true) {
      next_cursor.commit_ts = tso_to_hlc(Tso::new(50));
    }
    Ok(CdcPage {
      event_li: Vec::new(),
      next_cursor,
      has_more: false,
    })
  }
}

/// Feed source that counts `poll_cdc` invocations while returning empty pages.
#[derive(Clone)]
struct CountingEmptySource {
  polls: Rc<Cell<usize>>,
}

impl CdcSource for CountingEmptySource {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.polls.set(self.polls.get().saturating_add(1));
    Ok(CdcPage {
      event_li: Vec::new(),
      next_cursor: after,
      has_more: false,
    })
  }
}

#[test]
fn ready_only_delivers_empty_frame_when_resolved_ts_advances() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let cfg = PipelineCfg::new(EngineId::PG, Tso::new(1));
    let pipeline = CdcPipeline::new(
      AdvancingEmptySource {
        advanced: Cell::new(false),
      },
      keyspace,
      cfg,
    );
    let wake = Rc::new(Notify::new());
    let mut feed = BackgroundCdcFeed::from_pipeline_ready_only(pipeline, Rc::clone(&wake));
    timeout(Duration::from_secs(1), wake.notified())
      .await
      .map_err(|_| "an empty frame that advances resolved_ts must wake the catalog core")?;
    match feed.next().await {
      Ok(Some(batch)) => {
        assert!(batch.is_empty());
        assert_eq!(batch.resolved_ts, Tso::new(50));
        Ok(())
      }
      Ok(None) => Err("the advancing empty batch was dropped".into()),
      Err(err) => Err(format!("expected advancing empty batch, got {err}").into()),
    }
  }))
}

#[test]
fn demand_feed_waits_for_poll_req_instead_of_prefilling_empty_ring() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let cfg = PipelineCfg::new(EngineId::PG, Tso::new(1));
    let polls = Rc::new(Cell::new(0));
    let pipeline = CdcPipeline::new(
      CountingEmptySource {
        polls: Rc::clone(&polls),
      },
      keyspace,
      cfg,
    );
    let mut feed = BackgroundCdcFeed::from_pipeline(pipeline);
    sleep(Duration::from_millis(20)).await;
    assert_eq!(
      polls.get(),
      1,
      "demand feed must park after the initial empty batch instead of spinning to fill the ring"
    );
    match feed.next().await {
      Ok(Some(batch)) => assert!(batch.is_empty()),
      Ok(None) => return Err("initial empty batch was dropped".into()),
      Err(err) => return Err(format!("expected initial empty batch, got {err}").into()),
    }
    sleep(Duration::from_millis(20)).await;
    assert_eq!(
      polls.get(),
      2,
      "calling next() must trigger one demand poll without pre-filling stale empty frames"
    );
    feed.abort();
    Ok(())
  }))
}

/// Observation window of the idle backoff accounting test.
const IDLE_WINDOW: Duration = Duration::from_millis(120);
/// Polls an idle catalog feed may spend inside [`IDLE_WINDOW`].
///
/// The first two idle polls only yield, and every later one sleeps for a
/// jittered exponential delay starting at 2ms and doubling up to the 500ms
/// ceiling, so only a handful of polls fit into the window. A poller that
/// clears its backoff on an advancing empty frame exceeds this bound at once.
const IDLE_POLL_BOUND: usize = 32;

/// Feed source that advances `commit_ts` on every poll but never returns rows.
#[derive(Clone)]
struct AlwaysAdvancingEmptySource {
  ts: Rc<Cell<u64>>,
  polls: Rc<Cell<usize>>,
}

impl CdcSource for AlwaysAdvancingEmptySource {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.polls.set(self.polls.get().saturating_add(1));
    let ts = self.ts.get().saturating_add(1);
    self.ts.set(ts);
    let mut next_cursor = after;
    next_cursor.commit_ts = tso_to_hlc(Tso::new(ts));
    Ok(CdcPage {
      event_li: Vec::new(),
      next_cursor,
      has_more: false,
    })
  }
}

#[test]
fn ready_only_backs_off_after_delivering_advancing_empty_frames() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let cfg = PipelineCfg::new(EngineId::PG, Tso::new(1));
    let polls = Rc::new(Cell::new(0_usize));
    let pipeline = CdcPipeline::new(
      AlwaysAdvancingEmptySource {
        ts: Rc::new(Cell::new(10)),
        polls: Rc::clone(&polls),
      },
      keyspace,
      cfg,
    );
    let wake = Rc::new(Notify::new());
    let mut feed = BackgroundCdcFeed::from_pipeline_ready_only(pipeline, Rc::clone(&wake));
    // Drain every delivered frame the way the catalog core does, so the poller
    // never blocks in its ready-ring send and any spin shows up as polls.
    let delivered = Rc::new(Cell::new(0_usize));
    let consumer = {
      let delivered = Rc::clone(&delivered);
      // Re-borrow the feed so the consumer future can be timed out and dropped.
      let feed = &mut feed;
      async move {
        loop {
          match feed.next().await {
            Ok(Some(_batch)) => delivered.set(delivered.get().saturating_add(1)),
            Ok(None) | Err(_) => break,
          }
        }
      }
    };
    let _ = timeout(IDLE_WINDOW, consumer).await;
    assert!(
      delivered.get() >= 1,
      "an empty frame that advances resolved_ts must still reach the consumer"
    );
    assert!(
      polls.get() <= IDLE_POLL_BOUND,
      "idle poller spun {} times inside one observation window",
      polls.get()
    );
    feed.abort();
    Ok(())
  }))
}
