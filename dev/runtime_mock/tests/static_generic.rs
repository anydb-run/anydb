//! Static keyspace, cluster and CDC feed assembly over the simulator.

use std::error;

use anydb_base::{EngineKind, Tso};
use anydb_cdc::PipelineCfg;
use anydb_kv::{ClusterBackend, PdClient, TiKvClient, TikvCluster};
use anydb_kv_mock::{MockCluster, MockClusterBackend, MockTiKvClient};
use anydb_runtime::{
  AnyDbConfig, ClusterRuntimeOf, CoreClusterRuntime, CoreKeyspaceSet, KeyspaceSetOf,
  runtime::GrpcFeed,
};
use anydb_runtime_mock::{
  MockCdcFeed, mock_cdc_factory, mock_cluster_runtime, mock_keyspace_set,
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Asserts two types are the same at compile time.
fn same_type<T>(_left: Option<T>, _right: Option<T>) {}

#[test]
fn mock_backend_binds_static_cluster_types() {
  same_type::<<MockClusterBackend as ClusterBackend>::Kv>(
    None,
    None::<MockTiKvClient>,
  );
  same_type::<<MockClusterBackend as ClusterBackend>::Keyspace>(
    None,
    None::<MockCluster>,
  );
  same_type::<<MockClusterBackend as ClusterBackend>::Gc>(None, None::<MockCluster>);
  same_type::<<MockClusterBackend as ClusterBackend>::Cdc>(None, None::<MockCluster>);
  same_type::<ClusterRuntimeOf<MockClusterBackend, MockCdcFeed>>(
    None,
    None::<CoreClusterRuntime<MockTiKvClient, MockCluster, MockCdcFeed>>,
  );
  same_type::<KeyspaceSetOf<MockClusterBackend>>(
    None,
    None::<CoreKeyspaceSet<MockTiKvClient>>,
  );
}

#[test]
fn production_alias_resolves_associated_types() {
  same_type::<ClusterRuntimeOf<TikvCluster, GrpcFeed>>(
    None,
    None::<CoreClusterRuntime<TiKvClient, PdClient, GrpcFeed>>,
  );
  same_type::<KeyspaceSetOf<TikvCluster>>(None, None::<CoreKeyspaceSet<TiKvClient>>);
}

#[test]
fn mock_keyspace_set_resolves_enabled_slots() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockCluster::new();
    let set = mock_keyspace_set(&cfg, &[EngineKind::Pg], &cluster).await?;
    assert!(set.engine(EngineKind::Pg).is_some());
    assert!(set.engine(EngineKind::Valkey).is_none());
    Ok(())
  })
}

#[test]
fn mock_cdc_factory_opens_and_aborts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.add_keyspace("anydb_pg");
    let codec = cluster.codec("anydb_pg")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let mut feed = mock_cdc_factory(
      &client,
      &codec,
      PipelineCfg::for_slot(anydb_base::KeyspaceSlot::Sys, Tso::new(1)),
    )?;
    assert!(feed.next().await?.is_none());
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
    let runtime = mock_cluster_runtime(&cfg, &[EngineKind::Pg]).await?;
    assert!(runtime.engine_enabled(EngineKind::Pg));
    let mut feed = runtime.open_sys_meta_cdc(Tso::new(1))?;
    assert!(feed.next().await?.is_none());
    feed.abort();
    assert!(feed.next().await.is_err());
    Ok(())
  })
}

#[test]
fn feed_type_is_static_for_the_factory() {
  let factory: anydb_runtime::CdcFactory<MockTiKvClient, MockCdcFeed> = mock_cdc_factory;
  let _ = factory;
  let _: Option<RuntimeCdcFeed<MockCdcFeed>> = None;
}

#[test]
fn runtime_result_is_the_public_error_alias() {
  fn assert_result<T>(_value: RuntimeResult<T>) {}
  assert_result::<()>(Ok(()));
}
