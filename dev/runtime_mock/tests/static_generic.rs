//! Static keyspace, cluster and CDC feed assembly over the simulator.

use std::error;

use anydb_base::Tso;
use anydb_cdc::{Error as CdcErr, PipelineCfg};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_runtime::{AnyDbConfig, CdcOpen, Error as RuntimeErr, runtime::pid_node_field};
use anydb_runtime_mock::{MockCdcFeed, mock_cluster_runtime, mock_keyspace_set};
use anydb_spi_kv::KvErr;
use anydb_spi_type::{EngineId, KeyspaceLayout, KeyspaceSlot};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn mock_keyspace_set_resolves_enabled_slots() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let set = mock_keyspace_set(&cfg, &[EngineId::PG], &cluster)?;
    let Some(pg_store) = set.engine(EngineId::PG) else {
      panic!("enabled PG keyspace must resolve");
    };
    assert_eq!(pg_store.codec().name(), "anydb_pg");
    assert_eq!(
      set.enabled_engine_li().collect::<Vec<_>>(),
      vec![EngineId::PG]
    );
    assert_eq!(set.engine(EngineId::VALKEY).map(|s| s.codec().id()), None);

    let missing_cfg = AnyDbConfig {
      auto_create_keyspace: false,
      ..AnyDbConfig::default()
    };
    let empty_cluster = MockKvCluster::new();
    assert!(matches!(
      mock_keyspace_set(&missing_cfg, &[EngineId::PG], &empty_cluster),
      Err(RuntimeErr::Kv(err)) if matches!(*err, KvErr::Internal(_))
    ));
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
    let Some(batch) = feed.next().await? else {
      panic!("initial poll on live mock feed must yield a batch");
    };
    assert_eq!(batch.slot, KeyspaceSlot::Sys);
    assert!(batch.change_li.is_empty());

    feed.abort();
    assert!(matches!(feed.next().await, Err(CdcErr::Aborted)));
    drop(feed);
    Ok(())
  })
}

#[test]
fn mock_runtime_opens_sys_feed_and_validates_node_id() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let runtime_a = mock_cluster_runtime(&cfg, &[EngineId::PG])?;
    let runtime_b = mock_cluster_runtime(&cfg, &[EngineId::PG])?;
    assert_ne!(runtime_a.node_id(), 0);
    assert_ne!(pid_node_field(runtime_a.node_id()), 0);
    assert_ne!(runtime_a.node_id(), runtime_b.node_id());
    assert!(runtime_a.engine_enabled(EngineId::PG));

    let explicit_cfg = AnyDbConfig {
      node_id: Some(7),
      ..AnyDbConfig::default()
    };
    let explicit_rt = mock_cluster_runtime(&explicit_cfg, &[EngineId::PG])?;
    assert_eq!(explicit_rt.node_id(), 7);

    let bad_zero = AnyDbConfig {
      node_id: Some(0),
      ..AnyDbConfig::default()
    };
    assert!(matches!(
      mock_cluster_runtime(&bad_zero, &[EngineId::PG]),
      Err(RuntimeErr::Config(_))
    ));

    let mut feed = runtime_a.open_sys_meta_cdc(Tso::new(1))?;
    let Some(batch) = feed.next().await? else {
      panic!("sys meta feed poll must yield a batch");
    };
    assert_eq!(batch.slot, KeyspaceSlot::Sys);
    assert!(batch.change_li.is_empty());

    feed.abort();
    assert!(matches!(feed.next().await, Err(CdcErr::Aborted)));
    Ok(())
  })
}
