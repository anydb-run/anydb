//! Infra-core wakeup latency and clean shutdown of a closed invalidation source.

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, TimeoutBudget};
use anydb_catalog::{CatalogInvalidation, MeshLockWake};
use anydb_cdc::{CdcChangeBatch, InvalidationKey, PipelineCfg};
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
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{
  DatabaseId as SpiDatabaseId, EngineId, KeyspaceCodec, SchemaId as SpiSchemaId, TenantId,
};
use anydb_usage::{
  SETTLE_GRACE_MS, SUBJECT_DB, TenantQuotaPolicy, UsageRow, UsageStore, UsageTarget,
  encode_usage_delta_row, settleable_hour_from_ms, usage_delta_key,
};
use hio::MockRuntime;
use hio_chan::mpmc;
use hio_exec::sleep;
use hio_sync::AbortSource;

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
