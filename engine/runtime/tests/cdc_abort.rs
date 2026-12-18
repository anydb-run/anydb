//! Backpressure and cancellation of the background CDC poller.

use core::{cell::Cell, error, time::Duration};

use anydb_base::{EngineKind, KeyspaceId, Tso};
use anydb_cdc::{CdcPipeline, Error as CdcError, PipelineCfg};
use anydb_kv::{CdcPollReq, CdcPollResp, CdcSource, KeyspaceCodec, KvError, KvResult};
use anydb_runtime::runtime::{CdcFeedSpi, GrpcFeed};
use hio::{
  Runtime,
  time::{sleep, timeout},
};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Feed source that answers every poll immediately with an empty batch.
///
/// The background poller therefore keeps producing ready batches until the
/// four-slot ring is full and it parks inside the send.
#[derive(Clone)]
struct EndlessSource;

impl CdcSource for EndlessSource {
  async fn poll_commit(&self, _req: CdcPollReq) -> KvResult<CdcPollResp> {
    Ok(CdcPollResp::default())
  }

  async fn read_at(&self, _key: Vec<u8>, _ts: u64) -> KvResult<Option<Vec<u8>>> {
    Ok(None)
  }
}

/// Feed source that yields one empty batch and then a terminal failure.
#[derive(Clone)]
struct FailAfterFirstSource {
  poll_cnt: Cell<usize>,
}

impl CdcSource for FailAfterFirstSource {
  async fn poll_commit(&self, _req: CdcPollReq) -> KvResult<CdcPollResp> {
    if self.poll_cnt.get() == 0 {
      self.poll_cnt.set(1);
      return Ok(CdcPollResp::default());
    }
    Err(KvError::Cdc("injected terminal source failure"))
  }

  async fn read_at(&self, _key: Vec<u8>, _ts: u64) -> KvResult<Option<Vec<u8>>> {
    Ok(None)
  }
}

#[test]
fn abort_releases_a_poller_blocked_on_a_full_ready_ring() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let cfg = PipelineCfg::new(EngineKind::Pg, Tso::new(1));
    let pipeline = CdcPipeline::new(EndlessSource, keyspace, cfg);
    // Keep the pipeline's own abort token to prove the background poller is
    // released, not merely that the feed's caller-visible latch flipped.
    let pipe_token = pipeline.abort_token();
    let mut feed = GrpcFeed::from_pipeline(pipeline);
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
    let cfg = PipelineCfg::new(EngineKind::Pg, Tso::new(1));
    let pipeline = CdcPipeline::new(
      FailAfterFirstSource {
        poll_cnt: Cell::new(0),
      },
      keyspace,
      cfg,
    );
    let mut feed = GrpcFeed::from_pipeline(pipeline);
    // The batch produced before the failure is delivered first.
    match feed.next().await {
      Ok(Some(batch)) => assert!(batch.is_empty()),
      Ok(None) => return Err("the queued batch was dropped".into()),
      Err(err) => return Err(format!("expected a queued batch, got {err}").into()),
    }
    // The real terminal error must surface instead of being masked by a latched
    // `Aborted` flag.
    match feed.next().await {
      Err(CdcError::Kv(KvError::Cdc(message))) => {
        assert_eq!(message, "injected terminal source failure");
        Ok(())
      }
      Ok(other) => Err(format!("expected a terminal error, got {other:?}").into()),
      Err(other) => Err(format!("expected the terminal error, got {other:?}").into()),
    }
  }))
}
