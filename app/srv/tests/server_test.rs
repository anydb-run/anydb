//! Daemon assembly and graceful drain over real pinned listeners.

use std::{
  error,
  io::{Read, Write},
  net::{TcpListener, TcpStream},
  rc::Rc,
  time::Duration,
};

use anydb::{
  AnyDbConfig, EmbedAuthLookup, EngineCtx,
  instance::{DEFAULT_DATABASE, DEFAULT_ROLE, DEFAULT_TENANT},
  run_slot_coordinator, slot_coordinator_channel,
};
use anydb_base::{EngineKind, TimeoutBudget};
use anydb_catalog::CatalogInvalidation;
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_net::Shutdown;
use anydb_srv::{config, server};
use clap_args::clap::Command;
use hio::{Runtime, chan::mpmc, select, spawn_local, sync::AbortSource, time::sleep};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn daemon_binds_worker_li_and_drains_cleanly() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--plain-listen",
      "127.0.0.1:0",
      "--admin-listen",
      "127.0.0.1:0",
    ])?;
    let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
    assert_eq!(cfg.engine.worker_core_cnt, 1);
    let stop = Shutdown::new();
    let trigger = stop.clone();
    spawn_local(async move {
      sleep(Duration::from_millis(50)).await;
      trigger.trigger();
    });
    server::serve(cfg, stop).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn free_loopback_port() -> Result<u16, Box<dyn error::Error>> {
  let listener = TcpListener::bind("127.0.0.1:0")?;
  Ok(listener.local_addr()?.port())
}

fn http_get(addr: &str, path: &str) -> Result<String, Box<dyn error::Error>> {
  let mut stream = TcpStream::connect(addr)?;
  stream.set_read_timeout(Some(Duration::from_secs(2)))?;
  let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
  stream.write_all(req.as_bytes())?;
  let mut body = String::new();
  stream.read_to_string(&mut body)?;
  Ok(body)
}

#[test]
fn multicore_topology_aggregates_admin_metrics_and_drains() -> TestResult {
  let plain_port = free_loopback_port()?;
  let admin_port = free_loopback_port()?;
  let plain_addr = format!("127.0.0.1:{plain_port}");
  let admin_addr = format!("127.0.0.1:{admin_port}");
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
    "anydbd",
    "--plain-listen",
    &plain_addr,
    "--admin-listen",
    &admin_addr,
    "--worker-core-cnt",
    "2",
  ])?;
  let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
  assert_eq!(cfg.engine.worker_core_cnt, 2);

  let (stop_close, stop_rx) = mpmc::null_async();
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let topo = runtime.spawn_blocking(move || server::run_topology_until(cfg, stop_rx));
    let mut health = String::new();
    for _ in 0..80 {
      if let Ok(resp) = http_get(&admin_addr, "/healthz") {
        health = resp;
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    if health.is_empty() {
      drop(stop_close);
      let _ = topo.await;
      return Err(String::from("admin endpoint did not respond").into());
    }
    sleep(Duration::from_millis(80)).await;
    let metrics = http_get(&admin_addr, "/metrics")?;
    drop(stop_close);
    topo.await??;
    assert!(health.starts_with("HTTP/1.1 200 OK\r\n"), "{health}");
    assert!(
      metrics.contains("anydb_core_cnt{role=\"worker\"} 2"),
      "{metrics}"
    );
    assert!(
      metrics.contains("anydb_core_cnt{role=\"infra\"} 1"),
      "{metrics}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn slot_coordinator_enforces_global_connection_limit_and_release() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
    let (mut tenant, ..) = engine
      .seed(
        DEFAULT_TENANT,
        DEFAULT_DATABASE,
        DEFAULT_ROLE,
        engine.default_tenant_timeout,
      )
      .await?;
    tenant.max_conn = 2;
    engine
      .catalog
      .register_tenant(&tenant, TimeoutBudget::empty())
      .await?;

    let (slot_tx, slot_rx) = slot_coordinator_channel(32);
    let coord_stop = Shutdown::new();
    let coord_wait = coord_stop.clone();
    spawn_local(async move {
      let _ = select(run_slot_coordinator(slot_rx), coord_wait.wait()).await;
    });

    let auth_a = EmbedAuthLookup::new(
      Rc::clone(&engine.catalog),
      Rc::clone(&engine.dir),
      Some(DEFAULT_TENANT),
    )
    .with_slot_tx(slot_tx);
    let auth_b = auth_a.clone_shared();

    let req = EngineLoginReq {
      engine: EngineKind::Pg,
      role_name: DEFAULT_ROLE,
      database_name: DEFAULT_DATABASE,
      tenant_hint: None,
      sni_host: None,
      is_tls: false,
      default_tenant: Some(DEFAULT_TENANT),
    };
    let abort = AbortSource::new();
    let token = abort.token();
    let info = auth_a
      .resolve_auth(&req, TimeoutBudget::empty(), &token)
      .await
      .map_err(|err| format!("{err} ({})", err.sqlstate()))?;
    let slot1 = auth_a
      .acquire_conn_lease(&info, TimeoutBudget::empty(), &token)
      .await
      .map_err(|err| err.to_string())?;
    let slot2 = auth_b
      .acquire_conn_lease(&info, TimeoutBudget::empty(), &token)
      .await
      .map_err(|err| err.to_string())?;
    let rejected = auth_b
      .acquire_conn_lease(&info, TimeoutBudget::empty(), &token)
      .await;
    assert!(
      rejected.is_err(),
      "third connection across workers must exceed max_conn=2"
    );

    auth_a.release_conn_lease(slot1).await.expect("release");
    let slot3 = auth_b
      .acquire_conn_lease(&info, TimeoutBudget::empty(), &token)
      .await
      .map_err(|err| err.to_string())?;
    auth_b.release_conn_lease(slot2).await.expect("release");
    auth_b.release_conn_lease(slot3).await.expect("release");
    coord_stop.trigger();
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cross_core_invalidation_updates_epoch_without_echoing() -> TestResult {
  let engine = EngineCtx::new_mock(&AnyDbConfig::default())?;
  let (tx, rx) = mpmc::bounded_async::<CatalogInvalidation>(8);
  engine.set_invalidation_tx(tx);
  let epoch1 = engine.bump_catalog_epoch();
  let sent = rx.try_recv()?;
  assert_eq!(sent.new_epoch, epoch1);

  let applied = engine.apply_invalidation(CatalogInvalidation {
    tenant_id: 0,
    db_id: 0,
    schema_id: 0,
    table_id: 0,
    new_epoch: epoch1 + 5,
  });
  assert_eq!(applied, epoch1 + 5);
  assert!(
    rx.try_recv().is_err(),
    "apply_invalidation must never echo invalidations back to inv_tx"
  );
  Ok(())
}
