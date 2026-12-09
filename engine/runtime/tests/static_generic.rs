//! Static keyspace, cluster and CDC feed assembly over an injected simulator.

use std::error;

use anydb_base::{EngineKind, KeyspaceLayout, KeyspaceSlot, Tso};
use anydb_cdc::{CdcChangeBatch, PipelineCfg};
use anydb_kv::{
  KeyspaceCodec, KvClient, MockCluster, MockTiKvClient, PdClient, TiKvClient, TikvCluster,
};
use anydb_runtime::{
  CdcFactory, CdcFeedSpi, ClusterRuntimeOf, CoreClusterRuntime, CoreKeyspaceSet, KeyspaceSetOf,
  RuntimeCdcFeed,
  runtime::{FeedKind, GrpcFeed},
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Minimal feed body that records cancellation.
struct ProbeFeed {
  aborted: bool,
}

impl CdcFeedSpi for ProbeFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    if self.aborted {
      return Err(anydb_cdc::Error::Aborted);
    }
    Ok(None)
  }

  fn abort(&mut self) {
    self.aborted = true;
  }
}

/// Builds one probe feed regardless of the keyspace view.
fn probe_cdc_factory(
  _backend: &MockTiKvClient,
  _keyspace: &KeyspaceCodec,
  _cfg: PipelineCfg,
) -> anydb_runtime::Result<RuntimeCdcFeed<ProbeFeed>> {
  Ok(RuntimeCdcFeed::new(ProbeFeed { aborted: false }))
}

/// Statically asserts that both arguments denote the same type.
fn same_type<T>(_left: Option<T>, _right: Option<T>) {}

#[test]
fn injected_keyspace_and_cluster_keep_static_backend() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let layout = KeyspaceLayout::new("anydb")?;
    let set = CoreKeyspaceSet::<MockTiKvClient>::from_view_li(
      layout,
      [(KeyspaceSlot::Sys, codec.clone(), client)],
    )?;
    assert_eq!(set.keyspace_id(KeyspaceSlot::Sys), Some(codec.id()));
    let runtime =
      CoreClusterRuntime::<MockTiKvClient, MockCluster>::from_part(1, set, cluster.clone())?;
    assert!(!runtime.engine_enabled(EngineKind::Pg));
    assert_eq!(
      runtime.keyspace().sys().server_holds_lock(b"missing", 7),
      Some(false)
    );
    Ok(())
  })
}

#[test]
fn runtime_cdc_feed_forwards_cancellation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut feed = RuntimeCdcFeed::new(ProbeFeed { aborted: false });
    assert!(feed.next().await?.is_none());
    feed.abort();
    assert!(feed.next().await.is_err());
    Ok(())
  })
}

#[test]
fn injected_cdc_factory_opens_sys_and_key_range_feed() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.add_keyspace("anydb_pg");
    let sys_codec = cluster.codec("anydb")?;
    let pg_codec = cluster.codec("anydb_pg")?;
    let layout = KeyspaceLayout::new("anydb")?;
    let set = CoreKeyspaceSet::<MockTiKvClient>::from_view_li(
      layout,
      [
        (
          KeyspaceSlot::Sys,
          sys_codec.clone(),
          MockTiKvClient::new(cluster.clone(), sys_codec),
        ),
        (
          KeyspaceSlot::Engine(EngineKind::Pg),
          pg_codec.clone(),
          MockTiKvClient::new(cluster.clone(), pg_codec),
        ),
      ],
    )?;
    let factory: CdcFactory<MockTiKvClient, ProbeFeed> = probe_cdc_factory;
    let runtime =
      CoreClusterRuntime::<MockTiKvClient, MockCluster, ProbeFeed>::from_part(1, set, cluster)?
        .with_cdc_factory(factory);
    let mut sys_feed = runtime.open_sys_meta_cdc(Tso::new(1))?;
    assert!(sys_feed.next().await?.is_none());
    sys_feed.abort();
    assert!(sys_feed.next().await.is_err());
    let mut range_feed =
      runtime.open_key_range_cdc(EngineKind::Pg, Tso::new(1), b"a".to_vec(), b"z".to_vec())?;
    assert!(range_feed.next().await?.is_none());
    range_feed.abort();
    assert!(range_feed.next().await.is_err());
    Ok(())
  })
}

#[test]
fn cluster_backend_alias_resolves_associated_types() {
  same_type::<ClusterRuntimeOf<TikvCluster, GrpcFeed>>(
    None,
    None::<CoreClusterRuntime<TiKvClient, PdClient, GrpcFeed>>,
  );
  same_type::<KeyspaceSetOf<TikvCluster>>(None, None::<CoreKeyspaceSet<TiKvClient>>);
}

#[test]
fn mock_cdc_feed_aborts_and_drops_cleanly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut feed: RuntimeCdcFeed<FeedKind> = RuntimeCdcFeed::from_mock(
      cluster,
      codec,
      PipelineCfg::for_slot(KeyspaceSlot::Sys, Tso::new(1)),
    );
    assert!(feed.next().await.is_ok());
    feed.abort();
    assert!(feed.next().await.is_err());
    drop(feed);
    Ok(())
  })
}
