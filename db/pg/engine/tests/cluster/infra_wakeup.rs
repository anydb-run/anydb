//! Infra-core wakeup latency and clean shutdown of a closed invalidation source.

use core::future::pending;
use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, TimeoutBudget, Tso};
use anydb_catalog::{Catalog, CatalogInvalidation, MeshLockWake, node_lease_key, obj_key};
use anydb_cdc::{CdcChange, CdcChangeBatch, InvalidationKey, PipelineCfg};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_mock_tenant::MockTenantPlane;
#[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
use anydb_pg_engine::resolve_topology_plan;
use anydb_pg_engine::{
  AnyDbConfig, EngineCtx, Error as EngineError, Result as RuntimeResult, SharedEngineCfg,
  TopologyHooks, TopologyOpts, TopologyRuntime,
  cdc_feed::{CdcFeedSpi, CdcOpen, RuntimeCdcFeed},
  instance::InvalidationRx,
  run_topology,
};
use anydb_plugin_core::PluginSet;
use anydb_rel_sys::{TenantRow, TenantRowKey, UsageDeltaRow};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{
  DatabaseId as SpiDatabaseId, EngineId, KeyspaceCodec, KeyspaceSlot, SchemaId as SpiSchemaId,
  TenantId,
};
use anydb_usage::{
  SETTLE_GRACE_MS, SUBJECT_DB, TenantQuotaPolicy, UsageRow, UsageStore, UsageTarget,
  encode_usage_delta_row, settleable_hour_from_ms, usage_delta_key,
};
use hio::MockRuntime;
use hio_chan::mpmc;
use hio_exec::{Either, select, sleep, timeout};
use hio_sync::{AbortSource, AbortToken};

use crate::{shared_mock::SharedMockClient, support, topology as support_topology};

type TestResult = Result<(), Box<dyn error::Error>>;

fn sample_msg() -> CatalogInvalidation {
  CatalogInvalidation::Table {
    org_id: 3,
    db_id: 4,
    schema_id: 5,
    table_id: 6,
    new_epoch: 7,
  }
}

fn expected_key() -> InvalidationKey {
  InvalidationKey::Table {
    org_id: OrgId::new(3),
    db_id: DatabaseId::new(4),
    schema_id: SchemaId::new(5),
    table_id: TableId::new(6),
    new_epoch: 7,
  }
}

struct SharedCdcFeed;

impl CdcFeedSpi for SharedCdcFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    Ok(None)
  }

  fn abort(&mut self) {}
}

impl CdcOpen<SharedMockClient> for SharedCdcFeed {
  fn open(
    _client: &SharedMockClient,
    _keyspace: &KeyspaceCodec,
    _cfg: PipelineCfg,
  ) -> RuntimeResult<RuntimeCdcFeed<Self>> {
    Ok(RuntimeCdcFeed::new(Self))
  }
}

fn engine_err(msg: impl ToString) -> EngineError {
  EngineError::Config(Box::new(msg.to_string()))
}

#[test]
fn local_invalidation_wakes_the_infra_core_without_sleep_latency() -> TestResult {
  // A round trip through the old drain-then-sleep loop costs one full 10ms
  // timer; a select on the source wakes on the send itself.
  const ROUND_CNT: usize = 30;
  const MEDIAN_ROUND_BUDGET: Duration = Duration::from_millis(5);
  const TOTAL_BUDGET: Duration = Duration::from_millis(2_000);

  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_close, stop) = mpmc::null_async();
    let (src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(8);
    let (round_tx, round_rx) = mpmc::bounded_async::<Vec<Duration>>(1);
    let cfg = AnyDbConfig {
      shared: SharedEngineCfg {
        worker_core_cnt: 1,
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    };
    let worker = move |_worker: usize, engine: Rc<support::MockEngine>, mut inv: InvalidationRx| {
      let src_tx = src_tx.clone();
      let round_tx = round_tx.clone();
      async move {
        engine
          .ensure_org_dbs_loaded(OrgId::new(3), TimeoutBudget::empty())
          .await
          .map_err(|err| err.to_string())?;
        let mut round_dur_li = Vec::with_capacity(ROUND_CNT - 1);
        for round in 0..ROUND_CNT {
          let start = Instant::now();
          src_tx
            .send(sample_msg())
            .await
            .map_err(|_| String::from("source closed"))?;
          let (event, elapsed) = loop {
            let event = inv.recv().await.map_err(|err| err.to_string())?;
            let elapsed = start.elapsed();
            let key = event.invalidation().ok_or("invalidation payload")?;
            if key == InvalidationKey::NodeLease {
              continue;
            }
            break (key, elapsed);
          };
          if event != expected_key() {
            return Err(format!("unexpected key: {event:?}"));
          }
          // Exclude the cold first round that still publishes the node lease.
          if round > 0 {
            round_dur_li.push(elapsed);
          }
        }
        round_tx
          .send(round_dur_li)
          .await
          .map_err(|_| String::from("round channel closed"))?;
        Ok(())
      }
    };
    let boot_li = support_topology::run_mock_topology(cfg, &stop, &src_rx, worker)?;
    assert_eq!(boot_li.len(), 2);
    let mut round_dur_li = round_rx.try_recv()?;
    let total: Duration = round_dur_li.iter().copied().sum();
    round_dur_li.sort_unstable();
    let median = round_dur_li[round_dur_li.len() / 2];
    assert!(
      median < MEDIAN_ROUND_BUDGET && total < TOTAL_BUDGET,
      "infra wakeups lagged: median={median:?}, total={total:?} for {} rounds",
      round_dur_li.len()
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn dropped_source_shuts_the_infra_core_down_cleanly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_close, stop) = mpmc::null_async();
    let (src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(8);
    // The receiver sees a permanently closed source; the loop must park on the
    // periodic timer instead of spinning on the ready closed receiver.
    drop(src_tx);
    let cfg = AnyDbConfig {
shared: SharedEngineCfg {
        worker_core_cnt: 1,
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    };
    let worker =
      |_worker: usize, _engine: Rc<support::MockEngine>, _inv: InvalidationRx| async move {
        sleep(Duration::from_millis(30)).await;
        Ok::<(), String>(())
      };
    let boot_li = support_topology::run_mock_topology(cfg, &stop, &src_rx, worker)?;
    assert_eq!(boot_li.len(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn tenant_quota_policy_updates_the_infra_quota_gate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig {
shared: SharedEngineCfg {
        node_id: Some(71),
        worker_core_cnt: 1,
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    }
    .with_tenant_quota_li(vec![TenantQuotaPolicy {
      tenant_id: OrgId::new(10),
      hard_byte_limit: 500,
    }]);
    let cluster = MockKvCluster::new();
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let shared = SharedMockClient::new(cluster, codec);
    let boot_client = shared.clone();
    let plugin_set = PluginSet::new();
    let (stop_tx, stop_rx) = mpmc::null_async();
    let core_stop = stop_rx.clone();
    let (hand_tx, hand_rx) = mpmc::bounded_async(1);
    hand_tx
      .try_send(stop_tx)
      .map_err(|_| "failed to hand off stop sender")?;
    drop(hand_tx);
    let (_source_tx, source_rx) = mpmc::bounded_async::<CatalogInvalidation>(4);
    let hour = settleable_hour_from_ms(anydb_base::now_ms(), SETTLE_GRACE_MS).saturating_sub(1);
    let node_id = 71_u32;
    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    let opts = TopologyOpts::unpinned();
    #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
    let (topo, cpu_li) = resolve_topology_plan(&cfg)?;
    #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
    let opts = TopologyOpts::resolved(&topo, &cpu_li);
    let boot_li =
      run_topology::<SharedMockClient, MockTenantPlane, SharedCdcFeed, _, _, _, _, _, _>(
        cfg,
        opts,
        TopologyRuntime {
          plugin_set: &plugin_set,
          boot: move |cfg, core| {
            let client = boot_client.clone();
            async move {
              let engine = EngineCtx::from_backend_with_wake_and_plane(
                client,
                Rc::new(MockTenantPlane::new()),
                &cfg,
                node_id,
                Rc::new(MeshLockWake::new()?),
              )?;
              if core == 0 {
                let tenant_id = TenantId::new(10).ok_or_else(|| engine_err("tenant id"))?;
                let mut txn = engine
                  .rel_catalog()
                  .begin(
                    tenant_id,
                    SpiDatabaseId::new(0),
                    SpiSchemaId::new(0),
                    TenantRow::TABLE,
                  )
                  .await
                  .map_err(engine_err)?;
                TenantRow::put(
                  &mut txn,
                  &TenantRow {
                    tenant_id: 10,
                    parent_id: 0,
                    depth: 0,
                    ancestor_path: vec![10],
                    name: String::from("t10"),
                    epoch: 1,
                    created_ms: 1,
                    updated_ms: 1,
                    ..TenantRow::default()
                  },
                )
                .await
                .map_err(engine_err)?;
                txn.commit().await.map_err(engine_err)?;
                let delta = UsageDeltaRow {
                  tenant_id: 10,
                  subject_kind: SUBJECT_DB,
                  subject_id: 101,
                  engine_id: EngineId::PG.get(),
                  hour_ts: hour,
                  byte_cnt: 1_000,
                  ..UsageDeltaRow::default()
                };
                let row = UsageRow::from_parts(
                  UsageTarget::Engine(EngineId::PG),
                  &usage_delta_key(10, SUBJECT_DB, 101, EngineId::PG.get(), hour),
                  &encode_usage_delta_row(&delta).map_err(engine_err)?,
                );
                let budget = TimeoutBudget::empty();
                let abort_src = AbortSource::new();
                engine
                  .usage_store()?
                  .write_target(
                    UsageTarget::Engine(EngineId::PG),
                    &[row],
                    budget,
                    &abort_src.token(),
                  )
                  .await
                  .map_err(engine_err)?;
              }
              Ok(engine)
            }
          },
        },
        &stop_rx,
        &source_rx,
        TopologyHooks::new(move |core, engine: Rc<EngineCtx<SharedMockClient, MockTenantPlane>>, _inv| {
          let hand_rx = hand_rx.clone();
          async move {
            if core != 1 {
              return Ok(());
            }
            let mut observed = None;
            for _ in 0..400 {
              let tenant_id = TenantId::new(10).ok_or_else(|| String::from("tenant id"))?;
              let txn = engine
                .rel_catalog()
                .begin(
                  tenant_id,
                  SpiDatabaseId::new(0),
                  SpiSchemaId::new(0),
                  TenantRow::TABLE,
                )
                .await
                .map_err(|err| err.to_string())?;
              let row = TenantRow::get(&txn, &TenantRowKey { tenant_id: 10 })
                .await
                .map_err(|err| err.to_string())?;
              let _ = txn.rollback().await;
              if let Some(row) = row
                && row.quota_exceeded
              {
                observed = Some(row);
                break;
              }
              sleep(Duration::from_millis(5)).await;
            }
            let row = observed
              .ok_or_else(|| String::from("tenant quota gate was not updated"))?;
            if row.epoch < 2 {
              return Err(format!("expected gate epoch >= 2, got {}", row.epoch));
            }
            let delta_key = usage_delta_key(10, SUBJECT_DB, 101, EngineId::PG.get(), hour);
            let consumed = engine
              .kv_backend()
              .get(delta_key.as_slice(), None, None)
              .await
              .map_err(|err| err.to_string())?;
            if consumed.is_some() {
              return Err(String::from("overdue usage delta row was not consumed"));
            }
            let stop_tx = hand_rx
              .recv()
              .await
              .map_err(|_| String::from("stop sender handoff closed"))?;
            drop(stop_tx);
            Ok(())
          }
        }),
      )?;
    assert_eq!(boot_li.len(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

struct LeaseThenDdlCdcFeed {
  store: SharedMockClient,
  slot: KeyspaceSlot,
  step: u8,
  abort: AbortSource,
  abort_tok: AbortToken,
}

impl LeaseThenDdlCdcFeed {
  async fn wait_key(&self, key: &[u8]) -> bool {
    loop {
      if self.abort_tok.is_aborted() {
        return false;
      }
      if matches!(self.store.get(key, None, None).await, Ok(Some(_))) {
        return true;
      }
      if matches!(
        select(self.abort_tok.aborted(), sleep(Duration::from_millis(5))).await,
        Either::Left(())
      ) {
        return false;
      }
    }
  }
}

impl CdcFeedSpi for LeaseThenDdlCdcFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    if self.slot == KeyspaceSlot::Sys {
      let _ = select(self.abort_tok.aborted(), pending::<()>()).await;
      return Ok(None);
    }
    match self.step {
      0 => {
        self.step = 1;
        if !self.wait_key(b"__test_core1_ready").await {
          return Ok(None);
        }
        let ts = Tso::new(500);
        Ok(Some(CdcChangeBatch {
          slot: self.slot,
          resolved_ts: ts,
          change_li: vec![CdcChange::put(
            node_lease_key(72),
            Vec::new(),
            Tso::ZERO,
            ts,
          )],
        }))
      }
      1 => {
        self.step = 2;
        if !self.wait_key(b"__test_emit_ddl").await {
          return Ok(None);
        }
        let ts = Tso::new(900);
        Ok(Some(CdcChangeBatch {
          slot: self.slot,
          resolved_ts: ts,
          change_li: vec![CdcChange::delete(obj_key(10, 1, 1, 99), Tso::ZERO, ts)],
        }))
      }
      _ => {
        let _ = select(self.abort_tok.aborted(), pending::<()>()).await;
        Ok(None)
      }
    }
  }

  fn abort(&mut self) {
    self.abort.abort();
  }
}

impl CdcOpen<SharedMockClient> for LeaseThenDdlCdcFeed {
  fn open(
    store: &SharedMockClient,
    _keyspace: &KeyspaceCodec,
    cfg: PipelineCfg,
  ) -> RuntimeResult<RuntimeCdcFeed<Self>> {
    let abort = AbortSource::new();
    let abort_tok = abort.token();
    Ok(RuntimeCdcFeed::new(Self {
      store: store.clone(),
      slot: cfg.slot,
      step: 0,
      abort,
      abort_tok,
    }))
  }
}

async fn write_marker(client: &SharedMockClient, key: &[u8]) -> Result<(), String> {
  let fence = client.shard_fence(key).map_err(|err| err.to_string())?;
  let mut txn = client.begin(None).await.map_err(|err| err.to_string())?;
  txn
    .put(key.to_vec(), vec![1])
    .map_err(|err| err.to_string())?;
  txn
    .commit(&[fence], None)
    .await
    .map(|_| ())
    .map_err(|err| err.to_string())
}

#[test]
fn node_lease_invalidation_does_not_block_unsubscribed_worker_control_ts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let node_id = 72_u32;
    let cfg = AnyDbConfig {
      shared: SharedEngineCfg {
        node_id: Some(node_id),
        worker_core_cnt: 2,
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    };
    let cluster = MockKvCluster::new();
    let codec = support::resolve_keyspace(&cluster, &cfg)?;
    let shared = SharedMockClient::new(cluster, codec);
    let boot_client = shared.clone();
    let check_client = shared.clone();
    let plugin_set = PluginSet::new();
    let (stop_tx, stop_rx) = mpmc::null_async();
    let core_stop = stop_rx.clone();
    let (hand_tx, hand_rx) = mpmc::bounded_async(1);
    hand_tx
      .try_send(stop_tx)
      .map_err(|_| "failed to hand off stop sender")?;
    drop(hand_tx);
    let (_source_tx, source_rx) = mpmc::bounded_async::<CatalogInvalidation>(4);
    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    let opts = TopologyOpts::unpinned();
    #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
    let (topo, cpu_li) = resolve_topology_plan(&cfg)?;
    #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
    let opts = TopologyOpts::resolved(&topo, &cpu_li);

    let boot_li =
      run_topology::<SharedMockClient, MockTenantPlane, LeaseThenDdlCdcFeed, _, _, _, _, _, _>(
        cfg,
        opts,
        TopologyRuntime {
          plugin_set: &plugin_set,
          boot: move |cfg, _core| {
            let client = boot_client.clone();
            async move {
              EngineCtx::from_backend_with_wake_and_plane(
                client,
                Rc::new(MockTenantPlane::new()),
                &cfg,
                node_id,
                Rc::new(MeshLockWake::new()?),
              )
            }
          },
        },
        &stop_rx,
        &source_rx,
        TopologyHooks::new(
          move |core,
                engine: Rc<EngineCtx<SharedMockClient, MockTenantPlane>>,
                mut inv: InvalidationRx| {
            let hand_rx = hand_rx.clone();
            let check_client = check_client.clone();
            let core2_stop = core_stop.clone();
            async move {
              if core == 2 {
                // Keep core 2 unsubscribed from org 10 while draining broadcast events until stop closes.
                loop {
                  match select(core2_stop.recv(), inv.recv()).await {
                    Either::Right(Ok(ev)) => {
                      let _ = engine.apply_invalidation(ev);
                    }
                    _ => break,
                  }
                }
                return Ok(());
              }
              engine
                .ensure_org_dbs_loaded(OrgId::new(10), TimeoutBudget::empty())
                .await
                .map_err(|err| err.to_string())?;
              write_marker(&engine.kv_backend(), b"__test_core1_ready").await?;
              timeout(Duration::from_secs(2), async {
                loop {
                  let ev = inv.recv().await.map_err(|err| err.to_string())?;
                  let is_lease = ev.key == InvalidationKey::NodeLease;
                  let _ = engine.apply_invalidation(ev);
                  if is_lease {
                    return Ok::<(), String>(());
                  }
                }
              })
              .await
              .map_err(|_| String::from("timed out waiting for NodeLease invalidation"))??;
              write_marker(&engine.kv_backend(), b"__test_emit_ddl").await?;
              timeout(Duration::from_secs(2), async {
                loop {
                  let ev = inv.recv().await.map_err(|err| err.to_string())?;
                  let is_table = matches!(
                    ev.key,
                    InvalidationKey::Table { org_id, .. } if org_id == OrgId::new(10)
                  );
                  let _ = engine.apply_invalidation(ev);
                  if is_table {
                    return Ok::<(), String>(());
                  }
                }
              })
              .await
              .map_err(|_| String::from("timed out waiting for org 10 Table invalidation"))??;
              let catalog = Catalog::new(check_client).map_err(|err| err.to_string())?;
              let mut converged = false;
              for _ in 0..400 {
                if let Some(lease) = catalog
                  .get_node_lease(u64::from(node_id), TimeoutBudget::empty())
                  .await
                  .map_err(|err| err.to_string())?
                  && lease.applied_control_ts >= 900
                {
                  converged = true;
                  break;
                }
                sleep(Duration::from_millis(5)).await;
              }
              if !converged {
                return Err(String::from(
                  "unsubscribed core 2 blocked node applied_control_ts convergence after NodeLease",
                ));
              }
              let stop_tx = hand_rx
                .recv()
                .await
                .map_err(|_| String::from("stop sender handoff closed"))?;
              drop(stop_tx);
              Ok(())
            }
          },
        ),
      )?;
    assert_eq!(boot_li.len(), 3);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
