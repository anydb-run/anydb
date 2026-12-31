#![cfg(feature = "role-sql")]

//! Regression tests for default database bootstrap retries on concurrent startup.
//!
//! The bootstrap must treat `KvErr::Undetermined` and stale epoch failures as
//! transient idempotent conflicts and must abort immediately when stop latches.

#[path = "pg_tenant_support/probe_store.rs"]
mod probe_store;

use core::time::Duration;
use std::{error, rc::Rc};

use anydb_mock_kv::spi::MockKvCluster;
use anydb_net::Shutdown;
use anydb_pg_engine::{AnyDbConfig, EngineCtx};
use anydb_spi_kv::KvErr;
use anydb_spi_type::{EngineId, EngineMask, Epoch};
use anydb_srv::server::pg::ensure_root_default_pg_database;
use anydb_tenant::TenantPlane;
use hio::MockRuntime;
use hio_exec::{sleep, spawn_local, timeout};
use probe_store::{ProbeFault, ProbeMetric, ProbeStore};

type TestResult = Result<(), Box<dyn error::Error>>;
type ProbeEngine = EngineCtx<ProbeStore, TenantPlane<ProbeStore>>;

const RETRY_WINDOW_DEADLINE: Duration = Duration::from_secs(10);

struct Setup {
  engine: Rc<ProbeEngine>,
  metric: Rc<ProbeMetric>,
}

fn setup() -> Result<Setup, Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = cluster
    .register_keyspace(&cfg.shared.keyspace)
    .map_err(|err| err.to_string())?;
  let (store, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let plane = Rc::new(TenantPlane::new(store.clone())?);
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
    store, keyspace, plane, &cfg,
  )?);
  Ok(Setup { engine, metric })
}

async fn bootstrap_root(engine: &ProbeEngine) -> TestResult {
  let mask = match EngineMask::one(EngineId::PG) {
    Some(mask) => mask,
    None => return Err(Box::from("pg engine mask unavailable")),
  };
  engine.tenant_plane().bootstrap_root(mask).await?;
  Ok(())
}

#[test]
fn default_db_bootstrap_retries_undetermined_and_stale_epoch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let setup = setup()?;
    bootstrap_root(&setup.engine).await?;
    setup.metric.reset();
    setup
      .metric
      .push_fault(ProbeFault::CommitErr(KvErr::Undetermined));
    setup
      .metric
      .push_fault(ProbeFault::CommitErr(KvErr::StaleEpoch {
        expected: Epoch::new(0),
        actual: Epoch::new(0),
      }));

    let stop = Shutdown::new();
    let bootstrap = timeout(
      RETRY_WINDOW_DEADLINE,
      ensure_root_default_pg_database(&setup.engine, &stop),
    )
    .await
    .map_err(|_| -> Box<dyn error::Error> { "default database bootstrap timed out".into() })?;
    bootstrap?;

    assert!(
      setup.metric.fault_q.borrow().is_empty(),
      "both transient faults must be consumed before convergence"
    );
    assert!(
      setup.metric.write_commit_cnt.get() >= 1,
      "default database bootstrap must commit after transient faults"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn default_db_bootstrap_aborts_immediately_on_stop() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let setup = setup()?;
    bootstrap_root(&setup.engine).await?;
    let stop = Shutdown::new();
    stop.trigger();
    let aborted = timeout(
      Duration::from_secs(2),
      ensure_root_default_pg_database(&setup.engine, &stop),
    )
    .await
    .map_err(|_| -> Box<dyn error::Error> { "stop abort timed out".into() })?;
    let err = match aborted {
      Ok(()) => return Err(Box::from("bootstrap must abort after stop latches")),
      Err(err) => err,
    };
    assert!(
      err.to_string().contains("aborted on stop"),
      "unexpected abort error: {err}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn default_db_bootstrap_stop_wakes_retry_backoff() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let setup = setup()?;
    bootstrap_root(&setup.engine).await?;
    for _ in 0..4 {
      setup
        .metric
        .push_fault(ProbeFault::CommitErr(KvErr::Undetermined));
    }
    let stop = Shutdown::new();
    let trigger = stop.clone();
    let engine = Rc::clone(&setup.engine);
    let task = spawn_local(async move { ensure_root_default_pg_database(&engine, &trigger).await });
    sleep(Duration::from_millis(20)).await;
    stop.trigger();
    let aborted = timeout(Duration::from_secs(2), task)
      .await
      .map_err(|_| -> Box<dyn error::Error> { "retry backoff stop timed out".into() })??;
    let err = match aborted {
      Ok(()) => return Err(Box::from("bootstrap must abort during retry backoff")),
      Err(err) => err,
    };
    assert!(
      err.to_string().contains("aborted on stop"),
      "unexpected abort error: {err}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
