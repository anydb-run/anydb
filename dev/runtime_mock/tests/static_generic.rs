//! Static keyspace, cluster and CDC feed assembly over the simulator.

use std::error;

use anydb_base::Tso;
use anydb_cdc::PipelineCfg;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_runtime::{
  AnyDbConfig, BackgroundCdcFeed, CdcFeedSpi, CdcOpen, CoreClusterRuntime, CoreKeyspaceSet,
};
use anydb_runtime_mock::{MockCdcFeed, mock_cluster_runtime, mock_keyspace_set};
use anydb_spi_type::{EngineId, KeyspaceLayout, KeyspaceSlot};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Asserts two types match at compile time.
fn assert_feed<S: CdcFeedSpi>() {}

#[test]
fn mock_backend_binds_static_cluster_types() {
  assert_feed::<MockCdcFeed>();
  assert_feed::<BackgroundCdcFeed>();
  let _: Option<CoreKeyspaceSet<ScopedMemKvStore>> = None;
  let _: Option<CoreClusterRuntime<ScopedMemKvStore, MockCdcFeed>> = None;
  let _: Option<CoreClusterRuntime<ScopedMemKvStore, BackgroundCdcFeed>> = None;
}

#[test]
fn mock_keyspace_set_resolves_enabled_slots() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let set = mock_keyspace_set(&cfg, &[EngineId::PG], &cluster)?;
    assert!(set.engine(EngineId::PG).is_some());
    assert!(set.engine(EngineId::VALKEY).is_none());

    let missing_cfg = AnyDbConfig {
      auto_create_keyspace: false,
      ..AnyDbConfig::default()
    };
    let empty_cluster = MockKvCluster::new();
    assert!(mock_keyspace_set(&missing_cfg, &[EngineId::PG], &empty_cluster).is_err());
    Ok(())
  })
}

#[test]
fn mock_cdc_feed_opens_and_aborts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let layout = KeyspaceLayout::default();
    let store = cluster.scoped_slot(&layout, KeyspaceSlot::Sys)?;
    let codec = store.codec().clone();
    let mut feed = MockCdcFeed::open(
      &store,
      &codec,
      PipelineCfg::for_slot(KeyspaceSlot::Sys, Tso::new(1)),
    )?;
    assert!(feed.next().await.is_ok());
    feed.abort();
    assert!(feed.next().await.is_err());
    drop(feed);
    Ok(())
  })
}

#[test]
fn mock_runtime_opens_sys_feed() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let runtime = mock_cluster_runtime(&cfg, &[EngineId::PG])?;
    assert!(runtime.engine_enabled(EngineId::PG));
    let mut feed = runtime.open_sys_meta_cdc(Tso::new(1))?;
    assert!(feed.next().await.is_ok());
    feed.abort();
    assert!(feed.next().await.is_err());
    Ok(())
  })
}
