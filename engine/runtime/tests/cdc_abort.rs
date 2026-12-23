//! Backpressure and cancellation of the background CDC poller.

use core::{cell::Cell, error, time::Duration};

use anydb_base::Tso;
use anydb_cdc::{CdcPipeline, Error as CdcError, PipelineCfg};
use anydb_runtime::runtime::{BackgroundCdcFeed, CdcFeedSpi};
use anydb_spi_kv::{CdcCursor, CdcPage, CdcSource, KvErr, KvResult};
use anydb_spi_type::{DeadlineMs, EngineId, KeyspaceCodec, KeyspaceId};
use hio::Runtime;
use hio_exec::{sleep, timeout};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Feed source that answers every poll immediately with an empty batch.
///
/// The background poller keeps producing ready batches until the four-slot ring
/// is full and it parks inside the send.
#[derive(Clone)]
struct EndlessSource;

impl CdcSource for EndlessSource {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    Ok(CdcPage {
      event_li: Vec::new(),
      next_cursor: after,
      has_more: false,
    })
  }
}

/// Feed source that yields one empty batch and then a terminal failure.
#[derive(Clone)]
struct FailAfterFirstSource {
  poll_cnt: Cell<usize>,
}

impl CdcSource for FailAfterFirstSource {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    _limit: usize,
    _deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    if self.poll_cnt.get() == 0 {
      self.poll_cnt.set(1);
      return Ok(CdcPage {
        event_li: Vec::new(),
        next_cursor: after,
        has_more: false,
      });
    }
    Err(KvErr::Internal(Box::from(
      "injected terminal source failure",
    )))
  }
}

#[test]
fn abort_releases_a_poller_blocked_on_a_full_ready_ring() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let cfg = PipelineCfg::new(EngineId::PG, Tso::new(1));
    let pipeline = CdcPipeline::new(EndlessSource, keyspace, cfg);
    // Keep the pipeline's own abort token to prove the background poller is
    // released, not merely that the feed's caller-visible latch flipped.
    let pipe_token = pipeline.abort_token();
    let mut feed = BackgroundCdcFeed::from_pipeline(pipeline);
    // Let the poller fill the four-slot ring and block in its send.
    sleep(Duration::from_millis(20)).await;
    assert!(
      !pipe_token.is_aborted(),
      "the poller must park in the ready-ring send while the ring is full"
    );
    feed.abort();
    assert!(
      timeout(Duration::from_secs(1), pipe_token.aborted())
        .await
        .is_ok(),
      "a poller blocked in send ignored the abort"
    );
    match feed.next().await {
      Err(CdcError::Aborted) => Ok(()),
      Ok(other) => Err(format!("expected an abort, got {other:?}").into()),
      Err(other) => Err(format!("expected an abort, got {other:?}").into()),
    }
  }))
}

#[test]
fn terminal_failure_is_reported_after_draining_queued_batches() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let cfg = PipelineCfg::new(EngineId::PG, Tso::new(1));
    let pipeline = CdcPipeline::new(
      FailAfterFirstSource {
        poll_cnt: Cell::new(0),
      },
      keyspace,
      cfg,
    );
    let mut feed = BackgroundCdcFeed::from_pipeline(pipeline);
    // The batch produced before the failure is delivered first.
    match feed.next().await {
      Ok(Some(batch)) => assert!(batch.is_empty()),
      Ok(None) => return Err("the queued batch was dropped".into()),
      Err(err) => return Err(format!("expected a queued batch, got {err}").into()),
    }
    // The real terminal error must surface instead of being masked by a latched
    // `Aborted` flag.
    match feed.next().await {
      Err(CdcError::Kv(KvErr::Internal(message))) => {
        assert_eq!(&*message, "injected terminal source failure");
        Ok(())
      }
      Ok(other) => Err(format!("expected a terminal error, got {other:?}").into()),
      Err(other) => Err(format!("expected the terminal error, got {other:?}").into()),
    }
  }))
}
