//! Catalog feed readiness wakeup contract.

use core::{cell::Cell, error, future::pending, time::Duration};
use std::rc::Rc;

use anydb_base::{EngineKind, KeyspaceId, Tso};
use anydb_cdc::{CdcPipeline, PipelineCfg};
use anydb_kv::{CdcPollReq, CdcPollResp, CdcSource, KeyspaceCodec, KvResult};
use anydb_runtime::runtime::{CdcFeedSpi, GrpcFeed};
use hio::{Runtime, sync::Notify, time::timeout};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Feed source that produces one empty batch only after its gate is released.
#[derive(Clone)]
struct GateSource {
  gate: Rc<Notify>,
  released: Cell<bool>,
}

impl CdcSource for GateSource {
  async fn poll_commit(&self, _req: CdcPollReq) -> KvResult<CdcPollResp> {
    if !self.released.replace(true) {
      self.gate.notified().await;
    }
    Ok(CdcPollResp::default())
  }

  async fn read_at(&self, _key: Vec<u8>, _ts: u64) -> KvResult<Option<Vec<u8>>> {
    Ok(None)
  }
}

/// Feed source that returns one idle batch and then parks forever.
#[derive(Clone)]
struct IdleSource {
  first: Cell<bool>,
}

impl CdcSource for IdleSource {
  async fn poll_commit(&self, _req: CdcPollReq) -> KvResult<CdcPollResp> {
    if self.first.replace(true) {
      pending().await
    } else {
      Ok(CdcPollResp::default())
    }
  }

  async fn read_at(&self, _key: Vec<u8>, _ts: u64) -> KvResult<Option<Vec<u8>>> {
    Ok(None)
  }
}

#[test]
fn ready_wake_fires_after_a_batch_reaches_the_ring() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
    let cfg = PipelineCfg::new(EngineKind::Pg, Tso::new(1));
    let gate = Rc::new(Notify::new());
    let pipeline = CdcPipeline::new(
      GateSource {
        gate: Rc::clone(&gate),
        released: Cell::new(false),
      },
      keyspace,
      cfg,
    );
    let mut feed = GrpcFeed::from_pipeline(pipeline);
    let wake = feed.ready_wake();
    assert!(
      timeout(Duration::from_millis(20), wake.notified())
        .await
        .is_err(),
      "an idle poller must not signal readiness"
    );
    gate.notify_one();
    assert!(
      timeout(Duration::from_secs(1), wake.notified())
        .await
        .is_ok(),
      "the poller must signal readiness after queueing a batch"
    );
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
    let cfg = PipelineCfg::new(EngineKind::Pg, Tso::new(1));
    let pipeline = CdcPipeline::new(
      IdleSource {
        first: Cell::new(false),
      },
      keyspace,
      cfg,
    );
    let wake = Rc::new(Notify::new());
    let mut feed = GrpcFeed::from_pipeline_ready_only(pipeline, Rc::clone(&wake));
    assert!(
      timeout(Duration::from_millis(40), wake.notified())
        .await
        .is_err(),
      "an idle poll must not wake the catalog core"
    );
    assert!(
      timeout(Duration::from_millis(40), feed.next())
        .await
        .is_err(),
      "an idle poll must not reach the catalog core"
    );
    Ok(())
  }))
}
