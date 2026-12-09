//! Protocol-neutral cluster runtime across the mock keyspace matrix.
//!
//! The suite is gated only on `mock`, so the same assertions run under
//! `mariadb`, `oracle`, `valkey` and `pg`: the runtime must never depend on a
//! wire protocol to resolve keyspaces, tenants, usage, CDC or GC.

use std::{error, time::Instant};

use anydb::{
  config::AnyDbConfig,
  runtime::{CoreClusterRuntime, SafePointRegistration},
};
use anydb_base::{
  DatabaseId, EngineKind, KeyspaceSlot, RoleId, TenantId, TimeoutBudget, Tso, UsageSlice,
};
use anydb_catalog::{SYS_AUTOID, SYS_META_DB, table_boundary, table_id_of};
use anydb_ddl::GcAdvance;
use anydb_engine_spi::UsageSinkSpi;
use anydb_kv::{
  GetReq, KeyspaceCodec, KvBackend, KvClient, MockCluster, ReadMode, TiKvTxn, TxnCfg,
};
use hio::{MockRuntime, sync::AbortSource};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Deterministic runtime over the mock cluster with every engine enabled.
fn runtime() -> Result<CoreClusterRuntime, Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  Ok(CoreClusterRuntime::new_mock(&cfg, &EngineKind::ALL)?)
}

/// TiKV-comparable signed integer used by the tuple key layout.
fn encode_i64(value: i64) -> [u8; 8] {
  ((value as u64) ^ (1_u64 << 63)).to_be_bytes()
}

/// Builds one reserved-table row key inside the control-plane metadata range.
fn row_key(table: i64, handle: &[u8]) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&encode_i64(table));
  key.extend_from_slice(b"_r");
  key.extend_from_slice(handle);
  key
}

/// Commits one logical key inside an explicit keyspace.
async fn put(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  key: &[u8],
  value: &[u8],
) -> Result<(), Box<dyn error::Error>> {
  let mut txn = TiKvTxn::begin_mock(
    cluster.clone(),
    codec.clone(),
    TxnCfg::new(),
    TimeoutBudget::empty(),
  )
  .await?;
  txn.put(key, value)?;
  txn.commit().await?;
  Ok(())
}

/// Reads one logical key at a fresh timestamp.
async fn get(
  backend: &KvBackend,
  cluster: &MockCluster,
  key: &[u8],
) -> Result<Option<Vec<u8>>, Box<dyn error::Error>> {
  let req = GetReq {
    key_li: vec![key.to_vec()],
    ts: cluster.tso_one(),
    mode: ReadMode::Leader,
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
    request_source: None,
  };
  Ok(backend.get(req).await?.into_iter().next().flatten())
}

#[test]
fn five_keyspace_views_stay_isolated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let runtime = runtime()?;
    let set = runtime.keyspaces();
    assert_eq!(set.sys_codec().name(), "anydb_sys");
    let cluster = set.mock_cluster().ok_or("mock cluster is missing")?.clone();
    let mut id_li = vec![
      set
        .keyspace_id(KeyspaceSlot::Sys)
        .ok_or("control keyspace is missing")?,
    ];
    for engine in EngineKind::ALL {
      let id = set
        .keyspace_id(KeyspaceSlot::Engine(engine))
        .ok_or("engine keyspace is missing")?;
      assert!(!id_li.contains(&id), "engine {engine} reused a keyspace id");
      id_li.push(id);
    }
    let key = row_key(SYS_META_DB, b"shared");
    let mut slot_li = vec![(
      KeyspaceSlot::Sys,
      set.sys().clone(),
      set.sys_codec().name().to_owned(),
    )];
    for engine in EngineKind::ALL {
      slot_li.push((
        KeyspaceSlot::Engine(engine),
        set
          .engine(engine)
          .ok_or("engine backend is missing")?
          .clone(),
        set
          .engine_codec(engine)
          .ok_or("engine codec is missing")?
          .name()
          .to_owned(),
      ));
    }
    // The same logical key written through each view must stay private to it.
    for (idx, (slot, ..)) in slot_li.iter().enumerate() {
      let value = format!("value-{idx}").into_bytes();
      let codec = set.codec(*slot).ok_or("slot codec is missing")?;
      put(&cluster, codec, &key, &value).await?;
    }
    for (idx, (slot, backend, _)) in slot_li.iter().enumerate() {
      let expected = format!("value-{idx}").into_bytes();
      assert_eq!(
        get(backend, &cluster, &key).await?,
        Some(expected),
        "slot {slot:?} observed another keyspace"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn sys_keyspace_serves_the_tenant_plane() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let runtime = runtime()?;
    let plane = runtime.open_tenant_plane(64, 1)?;
    assert_eq!(plane.cached_tenant_cnt(), 0);
    let store = runtime.sys_tenant_store()?;
    assert!(
      store
        .get_tenant(TenantId::new(42), TimeoutBudget::empty())
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn usage_channel_feeds_the_shared_rollup() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let runtime = runtime()?;
    let (sender, receiver) = runtime.open_usage_channel(64);
    let sink = sender.sink();
    let mut slice = UsageSlice::new(
      EngineKind::MariaDb,
      u64::from(runtime.node_id()),
      TenantId::new(1),
      DatabaseId::new(2),
      RoleId::new(3),
    );
    slice.sql_cpu_us = 10;
    slice.write_op_cnt = 1;
    assert!(sink.record_slice(slice));
    let mut collector = receiver.into_collector(u64::from(runtime.node_id()), 1);
    let rollup = runtime.usage_rollup();
    let cnt = collector.drain_limit_with(usize::MAX, |slice| {
      rollup.borrow_mut().ingest(slice);
    });
    assert_eq!(cnt, 1);
    assert!(rollup.borrow().hourly_cnt() > 0);
    let _store = runtime.usage_store()?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn control_plane_cdc_delivers_the_committed_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let runtime = runtime()?;
    let mut feed = runtime.open_sys_meta_cdc(Tso::ZERO)?;
    let set = runtime.keyspaces();
    let cluster = set.mock_cluster().ok_or("mock cluster is missing")?.clone();
    let codec = set.sys_codec().clone();
    let key = row_key(SYS_META_DB, b"cdc");
    put(&cluster, &codec, &key, b"row").await?;
    let batch = feed.next().await?.ok_or("CDC feed returned no batch")?;
    assert!(
      batch
        .change_li
        .iter()
        .any(|change| change.key == key && change.value.as_deref() == Some(&b"row"[..]))
    );
    assert_eq!(table_id_of(&key), Some(SYS_META_DB));
    feed.abort();
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn key_range_cdc_stays_inside_the_requested_window() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let runtime = runtime()?;
    let start = table_boundary(SYS_META_DB);
    let end = table_boundary(SYS_AUTOID.saturating_add(1));
    let mut feed = runtime.open_key_range_cdc(EngineKind::Valkey, Tso::ZERO, start, end)?;
    let set = runtime.keyspaces();
    let cluster = set.mock_cluster().ok_or("mock cluster is missing")?.clone();
    let codec = set
      .engine_codec(EngineKind::Valkey)
      .ok_or("valkey keyspace is missing")?
      .clone();
    let key = row_key(SYS_META_DB, b"range");
    put(&cluster, &codec, &key, b"row").await?;
    let batch = feed.next().await?.ok_or("CDC feed returned no batch")?;
    assert!(batch.change_li.iter().any(|change| change.key == key));
    feed.abort();
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn safe_point_register_update_and_unregister() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let runtime = runtime()?;
    let keyspace_id = runtime.keyspaces().sys_codec().id().get();
    let service_id = format!("anydb_ks{keyspace_id}_sys_node_1_slot_1");
    let registration: SafePointRegistration = runtime
      .register_safe_point(service_id.as_str(), Tso::new(100), 60)
      .await?;
    assert_eq!(registration.service_id(), service_id);
    assert_eq!(registration.keyspace_id(), keyspace_id);
    assert_eq!(registration.update(Tso::new(200), 60).await?, Tso::new(200));
    assert_eq!(registration.unregister().await?, Tso::ZERO);
    assert!(
      runtime
        .register_safe_point("foreign_service", Tso::new(100), 60)
        .await
        .is_err()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cancel_hub_and_gc_tick_are_protocol_neutral() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let runtime = runtime()?;
    let (hub, port_li) = runtime.cancel_hub(2);
    assert_eq!(hub.core_cnt(), 2);
    assert_eq!(port_li.len(), 2);
    let registry = runtime.cancel_registry()?;
    let token = registry.register(7, b"secret");
    assert!(!token.is_aborted());
    let abort = AbortSource::new();
    let policy = GcAdvance {
      lease_held: true,
      candidate: Tso::new(1).get(),
      ttl: 60_000,
    };
    assert_eq!(runtime.advance_gc(policy, &abort.token()).await?, 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
