//! Protocol-neutral cluster runtime across the simulator keyspace matrix.
//!
//! The runtime must never depend on a wire protocol to resolve keyspaces,
//! orgs, usage, CDC or GC.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{
  DatabaseId, Error as BaseError, LeaseOwnerId, OrgId, TimeoutBudget, TimeoutKind, Tso, now_instant,
};
use anydb_catalog::{
  Catalog, GcLease, SYS_ADVISORY_LOCK, SYS_AUTOID, SYS_META_DB, gc_lease_key, table_boundary,
  table_id_of, table_prefix_with,
};
use anydb_cdc::{
  CdcChange, CdcChangeBatch, CdcOrigin, CdcPipeline, InvalidationKey, OwnedMutation, PipelineCfg,
};
use anydb_ddl::{Error as DdlError, GcAdvance, GcLeaseStamp, GcQueue, GcRun, SafePointSet};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_runtime::{
  AnyDbConfig, CdcFeedSpi, CdcOpen, CoreClusterRuntime, CoreKeyspaceSet, Error as RuntimeError,
  Result as RuntimeResult, RuntimeCdcFeed, SharedEngineCfg,
  runtime::{
    BackgroundCdcFeed, KvSafePointRegistration, advance_gc, pid_node_field, slot_li, unique_node_id,
  },
};
use anydb_spi_kv::{KvErr, KvStore, KvTxn};
use anydb_spi_type::{EngineId, EngineMask, KeyspaceCodec, KeyspaceLayout, KeyspaceSlot, TenantId};
use anydb_tenant::TenantPlane;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Mock CDC feed body polled synchronously for deterministic tests.
struct MockCdcFeed {
  pipeline: Box<CdcPipeline<ScopedMemKvStore>>,
}

impl MockCdcFeed {
  /// Subscribes one scoped in-memory store to a keyspace view.
  fn new(store: ScopedMemKvStore, keyspace: KeyspaceCodec, cfg: PipelineCfg) -> Self {
    Self {
      pipeline: Box::new(CdcPipeline::new(store, keyspace, cfg)),
    }
  }
}

impl CdcFeedSpi for MockCdcFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    self.pipeline.poll().await.map(Some)
  }

  fn abort(&mut self) {
    self.pipeline.abort();
  }
}

impl Drop for MockCdcFeed {
  fn drop(&mut self) {
    self.pipeline.abort();
  }
}

impl CdcOpen<ScopedMemKvStore> for MockCdcFeed {
  fn open(
    store: &ScopedMemKvStore,
    keyspace: &KeyspaceCodec,
    cfg: PipelineCfg,
  ) -> RuntimeResult<RuntimeCdcFeed<Self>> {
    // The in-memory pipeline has no construction failure.
    Ok(RuntimeCdcFeed::new(Self::new(
      store.clone(),
      keyspace.clone(),
      cfg,
    )))
  }
}

/// Resolves every enabled keyspace of `cfg` against one mock cluster.
fn mock_keyspace_set(
  cfg: &AnyDbConfig,
  enabled_li: &[EngineId],
  cluster: &MockKvCluster,
) -> RuntimeResult<CoreKeyspaceSet<ScopedMemKvStore>> {
  let layout = KeyspaceLayout::new(cfg.keyspace_prefix())
    .map_err(|err| RuntimeError::config(format!("invalid keyspace prefix: {err}")))?;
  let mut view_li = Vec::with_capacity(enabled_li.len().saturating_add(1));
  for slot in slot_li(enabled_li) {
    let name = layout.name_for(slot);
    let codec = cluster.register_keyspace(&name).map_err(map_kv_err)?;
    let store = cluster.scoped(codec.clone());
    view_li.push((slot, codec, store));
  }
  CoreKeyspaceSet::from_view_li(layout, view_li)
}

/// Builds a simulator runtime over an existing mock cluster.
fn mock_cluster_runtime_with(
  cfg: &AnyDbConfig,
  enabled_li: &[EngineId],
  cluster: MockKvCluster,
) -> RuntimeResult<CoreClusterRuntime<ScopedMemKvStore, MockCdcFeed>> {
  let node_id = resolve_node_id(cfg)?;
  let keyspace = mock_keyspace_set(cfg, enabled_li, &cluster)?;
  CoreClusterRuntime::from_part(node_id, keyspace, Rc::new(SafePointSet::new()))
}

/// Resolves the configured node identifier, or derives a unique one at boot.
fn resolve_node_id(cfg: &AnyDbConfig) -> RuntimeResult<u32> {
  match cfg.shared.node_id {
    Some(node_id) if node_id != 0 && pid_node_field(node_id) != 0 => Ok(node_id),
    Some(node_id) => Err(RuntimeError::config(format!(
      "invalid node_id {node_id}: must be non-zero with a non-zero pid projection"
    ))),
    None => unique_node_id(),
  }
}

/// Wraps one storage failure in the runtime error envelope.
fn map_kv_err(err: KvErr) -> RuntimeError {
  RuntimeError::Kv(Box::new(err))
}

/// Deterministic runtime type of the simulator assembly.
type SimRuntime = CoreClusterRuntime<ScopedMemKvStore, MockCdcFeed>;

/// Deterministic runtime over an existing mock cluster.
fn runtime_with(cluster: &MockKvCluster) -> Result<SimRuntime, Box<dyn error::Error>> {
  Ok(mock_cluster_runtime_with(
    &AnyDbConfig::default(),
    &EngineId::CORE,
    cluster.clone(),
  )?)
}

/// Runtime whose feed body keeps the background poller.
type PollerRuntime = CoreClusterRuntime<ScopedMemKvStore, BackgroundCdcFeed>;

/// Builds one background-polled runtime over `cluster`.
fn poller_runtime(
  cluster: &MockKvCluster,
  enabled_li: &[EngineId],
) -> Result<PollerRuntime, Box<dyn error::Error>> {
  let keyspace = mock_keyspace_set(&AnyDbConfig::default(), enabled_li, cluster)?;
  Ok(CoreClusterRuntime::from_part(
    1,
    keyspace,
    Rc::new(SafePointSet::new()),
  )?)
}

/// Builds one reserved-table row key inside the control-plane metadata range.
fn row_key(table: i64, handle: &[u8]) -> Vec<u8> {
  let mut key = table_prefix_with(table, handle.len());
  key.extend_from_slice(handle);
  key
}

/// Builds one committed CDC change of the control plane.
fn change(key: Vec<u8>, value: Option<Vec<u8>>, commit_ts: u64, start_ts: u64) -> CdcChange {
  CdcChange {
    change: match value {
      Some(bytes) => OwnedMutation::Put(bytes),
      None => OwnedMutation::Delete,
    },
    key,
    old_value: None,
    start_ts: Tso::new(start_ts),
    commit_ts: Tso::new(commit_ts),
    origin: CdcOrigin::from_txn_source(0),
  }
}

/// Commits one logical key inside a scoped store.
async fn put(
  store: &ScopedMemKvStore,
  key: &[u8],
  value: &[u8],
) -> Result<(), Box<dyn error::Error>> {
  let fence = store.shard_fence(key)?;
  let mut txn = store.begin(None).await?;
  txn.put(key.to_vec(), value.to_vec())?;
  txn.commit(&[fence], None).await?;
  Ok(())
}

/// Reads one logical key from a scoped store.
async fn get(
  store: &ScopedMemKvStore,
  key: &[u8],
) -> Result<Option<Vec<u8>>, Box<dyn error::Error>> {
  Ok(store.get(key, None, None).await?)
}

#[test]
fn five_keyspace_views_stay_isolated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let runtime = runtime_with(&cluster)?;
    let set = runtime.keyspace();
    assert_eq!(set.sys_codec().name(), "anydb_sys");
    let mut id_li = vec![
      set
        .keyspace_id(KeyspaceSlot::Sys)
        .ok_or("control keyspace is missing")?,
    ];
    for engine in EngineId::CORE {
      let id = set
        .keyspace_id(KeyspaceSlot::Engine(engine))
        .ok_or("engine keyspace is missing")?;
      assert!(!id_li.contains(&id), "engine {engine} reused a keyspace id");
      id_li.push(id);
    }
    let key = row_key(SYS_META_DB, b"shared");
    let mut slot_li = vec![(KeyspaceSlot::Sys, set.sys().clone())];
    for engine in EngineId::CORE {
      slot_li.push((
        KeyspaceSlot::Engine(engine),
        set
          .engine(engine)
          .ok_or("engine backend is missing")?
          .clone(),
      ));
    }
    // The same logical key written through each view must stay private to it.
    for (idx, (_, store)) in slot_li.iter().enumerate() {
      let value = format!("value-{idx}").into_bytes();
      put(store, &key, &value).await?;
    }
    for (idx, (slot, store)) in slot_li.iter().enumerate() {
      let expected = format!("value-{idx}").into_bytes();
      assert_eq!(
        get(store, &key).await?,
        Some(expected),
        "slot {slot:?} observed another keyspace"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn sys_keyspace_serves_the_tenant_plane() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let runtime = runtime_with(&cluster)?;
    let plane = runtime.tenant_plane()?;
    let _root = plane.bootstrap_root(EngineMask::ALL).await?;
    let created = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "acme", Some("acme"))
      .await?;
    let tid = TenantId::new(created.tenant_id).ok_or("valid tenant")?;
    let loaded = plane
      .load_tenant(tid)
      .await?
      .ok_or("created tenant is missing from the control keyspace")?;
    assert_eq!(loaded.tenant_id, tid.get());
    assert_eq!(loaded.name, "acme");
    assert_eq!(loaded.route_slug.as_deref(), Some("acme"));
    let missing = TenantId::new(9_999).ok_or("valid tenant")?;
    assert!(plane.load_tenant(missing).await?.is_none());
    // Engine keyspaces mirror no control-plane tenant row.
    for engine in EngineId::CORE {
      let store = runtime
        .keyspace()
        .engine(engine)
        .ok_or("engine keyspace is missing")?
        .clone();
      let engine_plane = TenantPlane::new(store)?;
      assert!(
        engine_plane.load_tenant(tid).await?.is_none(),
        "engine {engine} keyspace must not serve the control-plane tenant"
      );
      assert!(engine_plane.load_tenant(TenantId::ROOT).await?.is_none());
    }
    // A second runtime on another keyspace prefix reads an empty tenant plane.
    let other_cfg = AnyDbConfig {
      shared: SharedEngineCfg {
        keyspace: String::from("other"),
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    };
    let other_runtime = mock_cluster_runtime_with(&other_cfg, &EngineId::CORE, cluster.clone())?;
    let other_plane = other_runtime.tenant_plane()?;
    assert!(other_plane.load_tenant(tid).await?.is_none());
    assert!(other_plane.load_tenant(TenantId::ROOT).await?.is_none());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn control_plane_cdc_delivers_the_committed_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let runtime = runtime_with(&cluster)?;
    let mut feed = runtime.open_sys_meta_cdc(Tso::ZERO)?;
    let set = runtime.keyspace();
    let key = row_key(SYS_META_DB, b"cdc");
    put(set.sys(), &key, b"row").await?;
    let batch = feed.next().await?.ok_or("CDC feed returned no batch")?;
    assert!(
      batch
        .change_li
        .iter()
        .any(|change| change.key == key && change.value() == Some(&b"row"[..]))
    );
    assert_eq!(table_id_of(&key), Some(SYS_META_DB));
    feed.abort();
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn key_range_cdc_stays_inside_the_requested_window() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let runtime = runtime_with(&cluster)?;
    let start = table_boundary(SYS_META_DB);
    let end = table_boundary(SYS_AUTOID.saturating_add(1));
    let mut feed = runtime.open_key_range_cdc(EngineId::VALKEY, Tso::ZERO, start, end)?;
    let valkey = runtime
      .keyspace()
      .engine(EngineId::VALKEY)
      .ok_or("valkey keyspace is missing")?;
    let key = row_key(SYS_META_DB, b"range");
    put(valkey, &key, b"row").await?;
    let batch = feed.next().await?.ok_or("CDC feed returned no batch")?;
    assert!(batch.change_li.iter().any(|change| change.key == key));
    // A key outside `[start, end)` must never reach the range feed.
    let outside = row_key(SYS_AUTOID.saturating_add(2), b"outside");
    put(valkey, &outside, b"row").await?;
    let next = feed.next().await?;
    assert!(
      next.is_none_or(|batch| batch.change_li.iter().all(|change| change.key != outside)),
      "a key outside the subscribed window reached the feed"
    );
    feed.abort();
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn project_invalidation_li_routes_metadata_and_drops_user_rows() {
  let advisory_key = row_key(SYS_ADVISORY_LOCK, b"lease");
  let mut autoid_handle = Vec::new();
  autoid_handle.extend_from_slice(&7_u64.to_be_bytes());
  autoid_handle.extend_from_slice(&8_u64.to_be_bytes());
  autoid_handle.push(0_u8);
  autoid_handle.extend_from_slice(&((1_u64 << 32) + 9).to_be_bytes());
  autoid_handle.extend_from_slice(&u64::MAX.to_be_bytes());
  let autoid_key = row_key(SYS_AUTOID, &autoid_handle);
  let user_key = row_key(2048, b"row");
  let change_li = vec![
    change(advisory_key.clone(), None, 10, 9),
    change(advisory_key, Some(vec![1]), 11, 10),
    change(autoid_key, Some(123_i64.to_be_bytes().to_vec()), 12, 11),
    change(user_key, Some(vec![2]), 13, 12),
  ];
  let out_li =
    CoreClusterRuntime::<ScopedMemKvStore, MockCdcFeed>::project_invalidation_li(&change_li);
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
        org_id: OrgId::new(7),
        db_id: DatabaseId::new(8),
        kind: 0,
        object_id: (1_u64 << 32) + 9,
        sub_id: u64::MAX,
        watermark: Some(123),
      },
      Tso::new(12),
    )
  );
}

#[test]
fn safe_point_register_update_and_unregister() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let runtime = poller_runtime(&cluster, &EngineId::CORE)?;
    let budget = TimeoutBudget::empty();
    let keyspace_id = runtime.keyspace().sys_codec().id().get();
    let registration: KvSafePointRegistration<ScopedMemKvStore> = runtime
      .register_kv_barrier(KeyspaceSlot::Sys, (1, 1), Tso::new(100), 60, budget)
      .await?;
    assert_eq!(
      registration.service_id(),
      format!("anydb_ks{keyspace_id}_sys_node_1_slot_1")
    );
    assert_eq!(registration.keyspace_id(), keyspace_id);
    assert_eq!(
      registration.update(Tso::new(200), 60, budget).await?,
      Tso::new(200)
    );
    assert!(registration.unregister(budget).await?.is_none());
    // The same runtime also protects an engine plane under its own keyspace.
    let engine_registration = runtime
      .register_kv_barrier(
        KeyspaceSlot::Engine(EngineId::PG),
        (5, 2),
        Tso::new(100),
        60,
        budget,
      )
      .await?;
    let engine_keyspace_id = runtime
      .keyspace()
      .engine_codec(EngineId::PG)
      .ok_or("pg codec is missing")?
      .id()
      .get();
    assert!(engine_registration.service_id().contains("_pg_"));
    assert_eq!(engine_registration.keyspace_id(), engine_keyspace_id);
    assert_ne!(engine_keyspace_id, keyspace_id);
    assert!(
      engine_registration.unregister(budget).await?.is_none(),
      "removing one barrier must leave no floor on an otherwise idle keyspace"
    );
    // A slot this runtime did not resolve owns no keyspace to protect.
    let restricted_cluster = MockKvCluster::new();
    let restricted = poller_runtime(&restricted_cluster, &[EngineId::PG])?;
    match restricted
      .register_kv_barrier(
        KeyspaceSlot::Engine(EngineId::VALKEY),
        (1, 1),
        Tso::new(100),
        60,
        budget,
      )
      .await
    {
      Err(RuntimeError::Config(msg)) if msg.contains("slot names no resolved engine") => {}
      Err(other) => return Err(format!("unexpected runtime error: {other:?}").into()),
      Ok(_) => return Err("unowned safe-point slot must be rejected".into()),
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cancel_hub_and_gc_tick_are_protocol_neutral() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let runtime = poller_runtime(&cluster, &EngineId::CORE)?;
    let layout = KeyspaceLayout::default();
    let mut store_li = vec![(
      runtime.keyspace().sys_codec().id().get(),
      runtime.keyspace().sys().clone(),
    )];
    for engine in runtime.keyspace().enabled_engine_li() {
      if let Some(codec) = runtime.keyspace().engine_codec(engine) {
        let store = cluster.scoped_slot(&layout, KeyspaceSlot::Engine(engine))?;
        store_li.push((codec.id().get(), store));
      }
    }
    let lease = GcLease {
      owner_id: LeaseOwnerId::new([1_u8; 16]),
      lease_epoch: 1,
      expire_ts_ms: u64::MAX,
    }
    .encode();
    for (ks_id, store) in store_li {
      Catalog::new(store)?
        .put_raw(&gc_lease_key(ks_id), &lease, TimeoutBudget::empty())
        .await?;
    }
    let (hub, port_li) = runtime.cancel_hub(2)?;
    assert_eq!(hub.core_cnt(), 2);
    assert_eq!(port_li.len(), 2);
    let registry = runtime.cancel_registry()?;
    let token = registry.register(7, b"secret");
    assert!(!token.is_aborted());
    let abort = AbortSource::new();
    let stamp = GcLeaseStamp {
      keyspace_id: runtime.keyspace().sys_codec().id().get(),
      owner_id: [1_u8; 16],
      lease_epoch: 1,
    };
    let policy = GcAdvance {
      stamp,
      candidate: Tso::new(1).get(),
      ttl: 60_000,
    };
    // Both entry points must forward the caller's deadline to storage.
    let budget = TimeoutBudget::new(Some(now_instant()), None, None);
    let token = abort.token();
    let run = GcRun {
      policy,
      budget,
      abort: &token,
    };
    let kv_plane = runtime.kv_safe_point(KeyspaceSlot::Sys)?;
    let result = advance_gc(
      &RefCell::new(GcQueue::new()),
      runtime.keyspace().sys_codec(),
      &kv_plane,
      runtime.keyspace().sys(),
      run,
    )
    .await;
    let Err(RuntimeError::Ddl(err)) = result else {
      panic!("expected GC deadline failure, got {result:?}");
    };
    assert!(
      matches!(&*err, DdlError::Timeout(TimeoutKind::Statement))
        || matches!(
          &*err,
          DdlError::Base(base) if matches!(**base, BaseError::Timeout(TimeoutKind::Statement))
        ),
      "{err:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
