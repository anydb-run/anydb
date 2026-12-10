//! Protocol-neutral cluster runtime across the simulator keyspace matrix.
//!
//! The same assertions run under `mariadb`, `oracle`, `valkey` and `pg`: the
//! runtime must never depend on a wire protocol to resolve keyspaces, tenants,
//! usage, CDC or GC.

use std::{error, time::Instant};

use anydb::{
  config::AnyDbConfig,
  runtime::{CoreClusterRuntime, GrpcFeed, SafePointRegistration},
};
use anydb_base::{
  DatabaseId, EngineKind, KeyspaceId, KeyspaceSlot, RoleId, TenantId, TimeoutBudget, Tso,
  UsageSlice,
};
use anydb_catalog::{SYS_ADVISORY_LOCK, SYS_AUTOID, SYS_META_DB, table_boundary, table_id_of};
use anydb_cdc::{CdcChange, InvalidationKey};
use anydb_ddl::GcAdvance;
use anydb_engine_spi::{CdcOrigin, ChangeOp, UsageSinkSpi};
use anydb_kv::{GetReq, KeyspaceCodec, KvClient, ReadMode, TxnCfg};
use anydb_kv_mock::{MockCluster, MockTiKvClient, begin_mock};
use anydb_runtime_mock::{
  MockCdcFeed, mock_cluster_runtime, mock_cluster_runtime_with, mock_keyspace_set,
};
use hio::{MockRuntime, sync::AbortSource};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Deterministic runtime type of the simulator assembly.
type SimRuntime = CoreClusterRuntime<MockTiKvClient, MockCluster, MockCdcFeed>;

/// Deterministic runtime over a fresh mock cluster with every engine enabled.
async fn runtime() -> Result<SimRuntime, Box<dyn error::Error>> {
  Ok(mock_cluster_runtime(&AnyDbConfig::default(), &EngineKind::ALL).await?)
}

/// Deterministic runtime over an existing mock cluster.
async fn runtime_with(cluster: &MockCluster) -> Result<SimRuntime, Box<dyn error::Error>> {
  Ok(mock_cluster_runtime_with(&AnyDbConfig::default(), &EngineKind::ALL, cluster.clone()).await?)
}

/// Runtime whose feed body keeps the production default, so the safe-point and
/// GC entry points defined for `CoreClusterRuntime<B, G>` apply.
type GrpcRuntime = CoreClusterRuntime<MockTiKvClient, MockCluster, GrpcFeed>;

/// Builds one safe-point-capable runtime over `cluster`.
async fn grpc_runtime(
  cluster: &MockCluster,
  enabled_li: &[EngineKind],
) -> Result<GrpcRuntime, Box<dyn error::Error>> {
  let keyspace = mock_keyspace_set(&AnyDbConfig::default(), enabled_li, cluster).await?;
  Ok(CoreClusterRuntime::from_part(1, keyspace, cluster.clone())?)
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

/// Builds one committed CDC change of the control plane.
fn change(key: Vec<u8>, value: Option<Vec<u8>>, commit_ts: u64, start_ts: u64) -> CdcChange {
  CdcChange {
    op: if value.is_some() {
      ChangeOp::Put
    } else {
      ChangeOp::Delete
    },
    key,
    value,
    old_value: None,
    start_ts: Tso::new(start_ts),
    commit_ts: Tso::new(commit_ts),
    origin: CdcOrigin::from_txn_source(0),
  }
}

/// Commits one logical key inside an explicit keyspace.
async fn put(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  key: &[u8],
  value: &[u8],
) -> Result<(), Box<dyn error::Error>> {
  let mut txn = begin_mock(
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
  backend: &MockTiKvClient,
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
    let cluster = MockCluster::new();
    let runtime = runtime_with(&cluster).await?;
    let set = runtime.keyspace();
    assert_eq!(set.sys_codec().name(), "anydb_sys");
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
fn explicit_keyspace_id_resolves_one_shared_view() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let id = KeyspaceId::new(7)?;
    let cfg = AnyDbConfig {
      keyspace_id: Some(id),
      ..AnyDbConfig::default()
    };
    let runtime = mock_cluster_runtime(&cfg, &EngineKind::ALL).await?;
    let set = runtime.keyspace();
    // A single-keyspace deployment shares one codec across the control plane
    // and every engine plane, and the reported name must match that codec.
    assert_eq!(runtime.sys_keyspace_name(), set.sys_codec().name());
    assert_eq!(set.sys_codec().name(), "ks_7");
    for engine in EngineKind::ALL {
      assert_eq!(
        set.keyspace_id(KeyspaceSlot::Engine(engine)),
        Some(id),
        "engine {engine} did not share the explicit keyspace"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn disabled_keyspace_is_rejected_not_recreated() -> TestResult {
  use anydb_kv_proto::keyspacepb::KeyspaceState;

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.add_keyspace("anydb_sys");
    cluster.set_keyspace_state("anydb_sys", KeyspaceState::Disabled);
    let cfg = AnyDbConfig {
      auto_create_keyspace: false,
      ..AnyDbConfig::default()
    };
    // A disabled keyspace must surface as an error instead of being silently
    // re-created under a fresh identifier.
    assert!(
      mock_cluster_runtime_with(&cfg, &EngineKind::ALL, cluster)
        .await
        .is_err()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn sys_keyspace_serves_the_tenant_plane() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let runtime = runtime().await?;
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
    let runtime = runtime().await?;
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
    let cluster = MockCluster::new();
    let runtime = runtime_with(&cluster).await?;
    let mut feed = runtime.open_sys_meta_cdc(Tso::ZERO)?;
    let set = runtime.keyspace();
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
    let cluster = MockCluster::new();
    let runtime = runtime_with(&cluster).await?;
    let start = table_boundary(SYS_META_DB);
    let end = table_boundary(SYS_AUTOID.saturating_add(1));
    let mut feed = runtime.open_key_range_cdc(EngineKind::Valkey, Tso::ZERO, start, end)?;
    let set = runtime.keyspace();
    let codec = set
      .engine_codec(EngineKind::Valkey)
      .ok_or("valkey keyspace is missing")?
      .clone();
    let key = row_key(SYS_META_DB, b"range");
    put(&cluster, &codec, &key, b"row").await?;
    let batch = feed.next().await?.ok_or("CDC feed returned no batch")?;
    assert!(batch.change_li.iter().any(|change| change.key == key));
    // A key outside `[start, end)` must never reach the range feed.
    let outside = row_key(SYS_AUTOID.saturating_add(2), b"outside");
    put(&cluster, &codec, &outside, b"row").await?;
    let next = feed.next().await?;
    assert!(
      next.is_none_or(|batch| batch.change_li.iter().all(|change| change.key != outside)),
      "a key outside the subscribed window reached the feed"
    );
    feed.abort();
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn project_invalidation_li_routes_metadata_and_drops_user_rows() {
  let advisory_key = row_key(SYS_ADVISORY_LOCK, b"lease");
  let mut autoid_handle = Vec::new();
  autoid_handle.extend_from_slice(&7_u64.to_be_bytes());
  autoid_handle.extend_from_slice(&8_u64.to_be_bytes());
  autoid_handle.extend_from_slice(&9_u64.to_be_bytes());
  let autoid_key = row_key(SYS_AUTOID, &autoid_handle);
  let user_key = row_key(2048, b"row");
  let change_li = vec![
    change(advisory_key.clone(), None, 10, 9),
    change(advisory_key, Some(vec![1]), 11, 10),
    change(autoid_key, Some(123_i64.to_be_bytes().to_vec()), 12, 11),
    change(user_key, Some(vec![2]), 13, 12),
  ];
  let out_li =
    CoreClusterRuntime::<MockTiKvClient, MockCluster, MockCdcFeed>::project_invalidation_li(
      &change_li,
    );
  assert_eq!(
    out_li.len(),
    2,
    "only the advisory release and the autoid watermark project"
  );
  assert_eq!(out_li[0], (InvalidationKey::Advisory, Tso::new(10)));
  assert_eq!(
    out_li[1],
    (
      InvalidationKey::AutoId {
        tenant_id: TenantId::new(7),
        db_id: DatabaseId::new(8),
        seq_id: 9,
        watermark: Some(123),
      },
      Tso::new(12),
    )
  );
}

#[test]
fn safe_point_register_update_and_unregister() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let runtime = grpc_runtime(&cluster, &EngineKind::ALL).await?;
    let keyspace_id = runtime.keyspace().sys_codec().id().get();
    let registration: SafePointRegistration<MockCluster> = runtime
      .register_safe_point(KeyspaceSlot::Sys, 1, 1, Tso::new(100), 60)
      .await?;
    assert_eq!(
      registration.service_id(),
      format!("anydb_ks{keyspace_id}_sys_node_1_slot_1")
    );
    assert_eq!(registration.keyspace_id(), keyspace_id);
    assert_eq!(registration.update(Tso::new(200), 60).await?, Tso::new(200));
    assert_eq!(registration.unregister().await?, Tso::ZERO);
    // The same runtime also protects an engine plane under its own keyspace.
    let engine_registration = runtime
      .register_safe_point(
        KeyspaceSlot::Engine(EngineKind::Pg),
        5,
        2,
        Tso::new(100),
        60,
      )
      .await?;
    let engine_keyspace_id = runtime
      .keyspace()
      .engine_codec(EngineKind::Pg)
      .ok_or("pg codec is missing")?
      .id()
      .get();
    assert!(engine_registration.service_id().contains("_pg_"));
    assert_eq!(engine_registration.keyspace_id(), engine_keyspace_id);
    assert_ne!(engine_keyspace_id, keyspace_id);
    assert_eq!(
      engine_registration.unregister().await?,
      Tso::ZERO,
      "removing one barrier must leave no floor on an otherwise idle keyspace"
    );
    // A slot this runtime did not resolve owns no keyspace to protect.
    let restricted_cluster = MockCluster::new();
    let restricted = grpc_runtime(&restricted_cluster, &[EngineKind::Pg]).await?;
    assert!(
      restricted
        .register_safe_point(
          KeyspaceSlot::Engine(EngineKind::Valkey),
          1,
          1,
          Tso::new(100),
          60
        )
        .await
        .is_err()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[cfg(feature = "sql")]
#[test]
fn sql_runtime_env_owns_real_fts_and_partition_tools() {
  use anydb::SqlRuntimeEnv;
  use anydb_partition::{PartBound, PartValue, PartitionStrategy};
  use anydb_sql_dialect::PgDialect;

  let work_mem = 32 * 1024 * 1024;
  let env = SqlRuntimeEnv::<PgDialect>::new(work_mem);
  assert_eq!(env.exec.work_mem, work_mem);
  assert_eq!(env.dialect_name().as_str(), "pg");
  let stat = env.fts_stat("hello hello world");
  assert_eq!(stat.term_freq("hello"), 2);
  assert!(stat.doc_len >= 3);
  let key = [PartValue::Int(42)];
  let hashed =
    SqlRuntimeEnv::<PgDialect>::hash_partition(PartitionStrategy::Hash { modulus: 4 }, &key);
  assert!(hashed.is_some_and(|value| value < 4));
  assert_eq!(
    SqlRuntimeEnv::<PgDialect>::hash_partition(PartitionStrategy::Range, &key),
    None
  );
  assert_eq!(
    SqlRuntimeEnv::<PgDialect>::strategy_name(PartitionStrategy::List),
    "list"
  );
  assert!(SqlRuntimeEnv::<PgDialect>::bound_matches(
    &PartBound::Default,
    &key
  ));
}

#[test]
fn cancel_hub_and_gc_tick_are_protocol_neutral() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let runtime = grpc_runtime(&cluster, &EngineKind::ALL).await?;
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
