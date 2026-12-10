//! Infra-core wakeup latency and clean shutdown of a closed invalidation source.

mod support;
#[path = "support/topology.rs"]
mod support_topology;
use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, SchemaId, TableId, TenantId};
use anydb_catalog::CatalogInvalidation;
use anydb_cdc::InvalidationKey;
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EngineCtx, instance::InvalidationRx};
use anydb_runtime::AnyDbConfig;
use hio::{MockRuntime, chan::mpmc, time::sleep};

type TestResult = Result<(), Box<dyn error::Error>>;

fn sample_msg() -> CatalogInvalidation {
  CatalogInvalidation::Table {
    tenant_id: 3,
    db_id: 4,
    schema_id: 5,
    table_id: 6,
    new_epoch: 7,
  }
}

fn expected_key() -> InvalidationKey {
  InvalidationKey::Table {
    tenant_id: TenantId::new(3),
    db_id: DatabaseId::new(4),
    schema_id: SchemaId::new(5),
    table_id: TableId::new(6),
    new_epoch: 7,
  }
}

#[test]
fn local_invalidation_wakes_the_infra_core_without_sleep_latency() -> TestResult {
  // A round trip through the old drain-then-sleep loop costs one full 10ms
  // timer; a select on the source wakes on the send itself.
  const ROUND_CNT: usize = 30;
  const BUDGET: Duration = Duration::from_millis(150);

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_close, stop) = mpmc::null_async();
    let (src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(8);
    let (elapsed_tx, elapsed_rx) = mpmc::bounded_async::<Duration>(1);
    let cfg = AnyDbConfig {
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let worker =
      move |_worker: usize, _engine: Rc<EngineCtx<MockTiKvClient>>, inv: InvalidationRx| {
        let src_tx = src_tx.clone();
        let elapsed_tx = elapsed_tx.clone();
        async move {
          let mut measured = None;
          for round in 0..ROUND_CNT {
            src_tx
              .send(sample_msg())
              .await
              .map_err(|_| String::from("source closed"))?;
            let event = inv.recv().await.map_err(|err| err.to_string())?;
            let key = event.invalidation().ok_or("invalidation payload")?;
            if key != expected_key() {
              return Err(format!("unexpected key: {key:?}"));
            }
            // Exclude the cold first round that still publishes the node lease.
            if round == 0 {
              measured = Some(Instant::now());
            }
          }
          let elapsed = measured.map_or(Duration::ZERO, |start| start.elapsed());
          elapsed_tx
            .send(elapsed)
            .await
            .map_err(|_| String::from("elapsed channel closed"))?;
          Ok(())
        }
      };
    let boot_li = support_topology::run_mock_topology(cfg, &stop, &src_rx, worker)?;
    assert_eq!(boot_li.len(), 2);
    let elapsed = elapsed_rx.try_recv()?;
    assert!(
      elapsed < BUDGET,
      "infra wakeups lagged: {elapsed:?} for {} rounds",
      ROUND_CNT - 1
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn dropped_source_shuts_the_infra_core_down_cleanly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_close, stop) = mpmc::null_async();
    let (src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(8);
    // The receiver sees a permanently closed source; the loop must park on the
    // periodic timer instead of spinning on the ready closed receiver.
    drop(src_tx);
    let cfg = AnyDbConfig {
      worker_core_cnt: 1,
      ..AnyDbConfig::default()
    };
    let worker = |_worker: usize, _engine: Rc<EngineCtx<MockTiKvClient>>, _inv: InvalidationRx| async move {
      sleep(Duration::from_millis(30)).await;
      Ok::<(), String>(())
    };
    let boot_li = support_topology::run_mock_topology(cfg, &stop, &src_rx, worker)?;
    assert_eq!(boot_li.len(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
