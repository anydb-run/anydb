//! Integration test verifying that the Infra core idle CDC backoff scales past 1s.

#[path = "support/shared_mock.rs"]
mod shared_mock;
mod support;

use core::time::Duration;
use std::{error, rc::Rc, time::Instant};

use anydb_catalog::{CatalogInvalidation, MeshLockWake};
use anydb_cdc::{CdcChangeBatch, PipelineCfg};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_mock_tenant::MockTenantPlane;
#[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
use anydb_pg_engine::resolve_topology_plan;
use anydb_pg_engine::{
  AnyDbConfig, EngineCtx, Result as RuntimeResult, SharedEngineCfg, TopologyHooks, TopologyOpts,
  TopologyRuntime,
  cdc_feed::{CdcFeedSpi, CdcOpen, RuntimeCdcFeed},
  run_topology,
};
use anydb_plugin_core::PluginSet;
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_type::KeyspaceCodec;
use hio::MockRuntime;
use hio_chan::mpmc;
use hio_exec::sleep;

use self::shared_mock::SharedMockClient;

type TestResult = Result<(), Box<dyn error::Error>>;

const GAP_MARKER_KEY: &[u8] = b"__test_wave2_cdc_idle_gap_ms";

struct CountingIdleCdcFeed {
  store: SharedMockClient,
  poll_times: Vec<Instant>,
  recorded: bool,
}

impl CdcFeedSpi for CountingIdleCdcFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    let now = Instant::now();
    self.poll_times.push(now);
    // Calls 1..=6 traverse 50 -> 100 -> 200 -> 400 -> 800 -> 1600ms backoff;
    // the gap before call 7 therefore exceeds the legacy 1000ms cap.
    if !self.recorded && self.poll_times.len() >= 7 {
      self.recorded = true;
      let gap_ms = u64::try_from(
        self.poll_times[6]
          .saturating_duration_since(self.poll_times[5])
          .as_millis(),
      )
      .unwrap_or(u64::MAX);
      if let Ok(fence) = self.store.shard_fence(GAP_MARKER_KEY)
        && let Ok(mut txn) = self.store.begin(None).await
        && txn
          .put(GAP_MARKER_KEY.to_vec(), gap_ms.to_le_bytes().to_vec())
          .is_ok()
      {
        let _ = txn.commit(&[fence], None).await;
      }
    }
    Ok(None)
  }

  fn abort(&mut self) {}
}

impl CdcOpen<SharedMockClient> for CountingIdleCdcFeed {
  fn open(
    store: &SharedMockClient,
    _keyspace: &KeyspaceCodec,
    _cfg: PipelineCfg,
  ) -> RuntimeResult<RuntimeCdcFeed<Self>> {
    Ok(RuntimeCdcFeed::new(Self {
      store: store.clone(),
      poll_times: Vec::with_capacity(8),
      recorded: false,
    }))
  }
}

#[test]
fn infra_idle_cdc_backoff_exceeds_legacy_1s_cap() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig {
      shared: SharedEngineCfg {
        node_id: Some(81),
        worker_core_cnt: 1,
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    };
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
    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    let opts = TopologyOpts::unpinned();
    #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
    let (topo, cpu_li) = resolve_topology_plan(&cfg)?;
    #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
    let opts = TopologyOpts::resolved(&topo, &cpu_li);

    let boot_li = run_topology::<
      SharedMockClient,
      MockTenantPlane,
      CountingIdleCdcFeed,
      _,
      _,
      _,
      _,
      _,
      _,
    >(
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
              81,
              Rc::new(MeshLockWake::new()?),
            )
          }
        },
      },
      &stop_rx,
      &source_rx,
      TopologyHooks::new(
        move |core, engine: Rc<EngineCtx<SharedMockClient, MockTenantPlane>>, _inv| {
          let hand_rx = hand_rx.clone();
          async move {
            if core != 1 {
              return Ok(());
            }
            let stop_tx = hand_rx
              .recv()
              .await
              .map_err(|_| String::from("stop sender closed"))?;
            let deadline = Instant::now() + Duration::from_secs(8);
            let mut gap_bytes = None;
            while Instant::now() < deadline {
              if let Some(val) = engine
                .kv_backend()
                .get(GAP_MARKER_KEY, None, None)
                .await
                .map_err(|err| err.to_string())?
              {
                gap_bytes = Some(val);
                break;
              }
              sleep(Duration::from_millis(20)).await;
            }
            drop(stop_tx);
            let raw = gap_bytes.ok_or_else(|| {
              String::from("timed out waiting for idle CDC backoff gap measurement")
            })?;
            let arr: [u8; 8] = raw
              .try_into()
              .map_err(|_| String::from("unexpected gap marker byte length"))?;
            let gap_ms = u64::from_le_bytes(arr);
            if gap_ms < 1_300 {
              return Err(format!(
                "expected 6th->7th idle CDC backoff >= 1300ms (past 1000ms legacy cap), got {gap_ms}ms"
              ));
            }
            Ok(())
          }
        },
      ),
    )?;
    assert_eq!(boot_li.len(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
