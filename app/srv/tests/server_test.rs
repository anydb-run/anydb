//! Daemon assembly and graceful drain over real pinned listeners.

mod support;

use std::{
  error,
  net::{SocketAddr, TcpListener},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb::{
  AnyDbConfig, PgTenantAuth,
  instance::{DEFAULT_DATABASE, DEFAULT_ROLE, DEFAULT_TENANT},
};
use anydb_base::{DatabaseId, EngineKind, TenantId, TimeoutBudget};
use anydb_catalog::CatalogInvalidation;
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_net::Shutdown;
use anydb_srv::{config, server};
use clap_args::clap::Command;
use hio::{
  Runtime,
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  chan::mpmc,
  current_net_core, spawn_local,
  sync::AbortSource,
  tcp::TcpStream,
  time::{sleep, timeout},
};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Pause between admin readiness probes.
const READY_RETRY_DELAY: Duration = Duration::from_millis(5);
/// Total time allowed for the topology to publish its admin endpoint.
const READY_DEADLINE: Duration = Duration::from_secs(15);

#[test]
fn daemon_binds_worker_li_and_drains_cleanly() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--pg-plain-listen",
      "127.0.0.1:0",
      "--admin-listen",
      "127.0.0.1:0",
    ])?;
    let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
    assert_eq!(cfg.engine.worker_core_cnt, 1);
    // Build the simulator instance before the serve task so the daemon only has
    // to bind its listeners once the probe loop starts polling.
    let (instance, cluster) = support::new_instance(cfg.engine.clone()).await?;
    let opener_cluster = cluster;
    let stop = Shutdown::new();
    let trigger = stop.clone();
    let serve = spawn_local(async move {
      server::serve_instance(
        cfg,
        instance,
        trigger,
        move |engine: Rc<support::MockEngine>| Ok(support::opener(engine, opener_cluster.clone())),
        support::hook,
        support::NoModuleListener,
      )
      .await
    });
    sleep(Duration::from_millis(50)).await;
    stop.trigger();
    serve.await.map_err(|err| err.to_string())??;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Reserves one released ephemeral loopback port for the daemon.
fn free_port() -> Result<String, Box<dyn error::Error>> {
  let listener = TcpListener::bind("127.0.0.1:0")?;
  Ok(listener.local_addr()?.to_string())
}

/// Connects one async probe client to `addr`.
async fn connect(addr: &str) -> Result<TcpStream, Box<dyn error::Error>> {
  let sock: SocketAddr = addr.parse()?;
  timeout(
    Duration::from_millis(300),
    TcpStream::connect(current_net_core(), sock),
  )
  .await
  .map_err(|_| String::from("connect timed out"))?
  .map_err(Into::into)
}

/// Reads one chunk, returning an empty vector on EOF.
async fn read_chunk(stream: &mut TcpStream) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let (res, buf) = timeout(Duration::from_millis(300), stream.read(vec![0_u8; 4096]))
    .await
    .map_err(|_| String::from("read timed out"))?;
  let n = res?;
  Ok(buf[..n].to_vec())
}

/// Issues one raw HTTP request and returns the raw response.
async fn http_raw(addr: &str, request: &str) -> Result<String, Box<dyn error::Error>> {
  let mut stream = connect(addr).await?;
  let (res, _) = stream.write_all(request.as_bytes().to_vec()).await;
  res?;
  stream.flush().await?;
  let mut body = Vec::new();
  loop {
    let chunk = read_chunk(&mut stream).await?;
    if chunk.is_empty() {
      break;
    }
    body.extend_from_slice(&chunk);
  }
  Ok(String::from_utf8_lossy(&body).into_owned())
}

/// Issues one HTTP GET and returns the raw response.
async fn http_get(addr: &str, path: &str) -> Result<String, Box<dyn error::Error>> {
  http_raw(
    addr,
    &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
  )
  .await
}

#[test]
fn multicore_topology_aggregates_admin_metrics_and_drains() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let plain_addr = free_port()?;
    let admin_addr = free_port()?;
    let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--pg-plain-listen",
      &plain_addr,
      "--admin-listen",
      &admin_addr,
      "--worker-core-cnt",
      "2",
    ])?;
    let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
    assert_eq!(cfg.engine.worker_core_cnt, 2);

    let (instance, cluster) = support::new_instance(cfg.engine.clone()).await?;
    let opener_cluster = cluster;
    let stop = Shutdown::new();
    let serve_stop = stop.clone();
    let serve = spawn_local(async move {
      server::serve_instance(
        cfg,
        instance,
        serve_stop,
        move |engine: Rc<support::MockEngine>| Ok(support::opener(engine, opener_cluster.clone())),
        support::hook,
        support::NoModuleListener,
      )
      .await
    });
    let mut health = String::new();
    let deadline = Instant::now() + READY_DEADLINE;
    while Instant::now() < deadline {
      match http_get(&admin_addr, "/healthz").await {
        Ok(resp) if !resp.is_empty() => {
          health = resp;
          break;
        }
        _ => sleep(READY_RETRY_DELAY).await,
      }
    }
    let mut failure: Option<Box<dyn error::Error>> = None;
    let mut metrics = String::new();
    let mut oversized_head = String::new();
    if health.is_empty() {
      failure = Some(String::from("admin endpoint did not respond").into());
    } else {
      match http_get(&admin_addr, "/metrics").await {
        Ok(body) => metrics = body,
        Err(err) => failure = Some(err),
      }
      if failure.is_none() {
        let overlong = format!(
          "GET /metrics HTTP/1.1\r\nHost: localhost\r\nX-Overlong: {}\r\n\r\n",
          "a".repeat(9 * 1024)
        );
        match http_raw(&admin_addr, &overlong).await {
          Ok(head) => oversized_head = head,
          Err(err) => failure = Some(err),
        }
      }
    }
    stop.trigger();
    let joined = serve.await;
    if let Some(err) = failure {
      return Err(err);
    }
    joined.map_err(|err| err.to_string())??;
    assert!(health.starts_with("HTTP/1.1 200 OK\r\n"), "{health}");
    assert!(
      metrics.contains("anydb_core_cnt{role=\"worker\"} 2"),
      "{metrics}"
    );
    assert!(
      metrics.contains("anydb_core_cnt{role=\"infra\"} 1"),
      "{metrics}"
    );
    assert!(
      oversized_head.starts_with("HTTP/1.1 431 "),
      "an overlong admin request head must be rejected explicitly: {oversized_head}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn distributed_lease_enforces_the_global_connection_cap() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (mut tenant, ..) = engine
      .seed(
        DEFAULT_TENANT,
        DEFAULT_DATABASE,
        DEFAULT_ROLE,
        cfg.default_tenant_timeout,
      )
      .await?;
    tenant.max_conn = 2;
    engine.update_tenant(&tenant).await?;

    let auth_a = PgTenantAuth::new(Rc::clone(&engine), 0, Some(DEFAULT_TENANT))
      .map_err(|err| err.to_string())?;
    let auth_b = PgTenantAuth::new(Rc::clone(&engine), 1, Some(DEFAULT_TENANT))
      .map_err(|err| err.to_string())?;
    // Zero grace makes the peer handover deterministic without waiting 5s.
    auth_a.plane().set_disconnect_grace_ms(0);
    auth_b.plane().set_disconnect_grace_ms(0);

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
    let info_a = auth_a
      .resolve_auth(&req, TimeoutBudget::empty(), &token)
      .await
      .map_err(|err| format!("{err} ({})", err.sqlstate()))?;
    let info_b = auth_b
      .resolve_auth(&req, TimeoutBudget::empty(), &token)
      .await
      .map_err(|err| format!("{err} ({})", err.sqlstate()))?;
    let slot1 = auth_a
      .acquire_conn_lease(&info_a, TimeoutBudget::empty(), &token)
      .await
      .map_err(|err| err.to_string())?;
    let slot2 = auth_b
      .acquire_conn_lease(&info_b, TimeoutBudget::empty(), &token)
      .await
      .map_err(|err| err.to_string())?;
    let rejected = auth_b
      .acquire_conn_lease(&info_b, TimeoutBudget::empty(), &token)
      .await;
    assert!(
      rejected.is_err(),
      "third connection across workers must exceed max_conn=2"
    );

    auth_a.release_conn_lease(slot1).await.expect("release");
    let slot3 = auth_b
      .acquire_conn_lease(&info_b, TimeoutBudget::empty(), &token)
      .await
      .map_err(|err| err.to_string())?;
    auth_b.release_conn_lease(slot2).await.expect("release");
    auth_b.release_conn_lease(slot3).await.expect("release");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cross_core_invalidation_updates_epoch_without_echoing() -> TestResult {
  let engine = support::mock_engine(&AnyDbConfig::default())?;
  let (tx, rx) = mpmc::bounded_async::<CatalogInvalidation>(8);
  engine.set_invalidation_tx(tx);
  let tenant = TenantId::new(1);
  let db = DatabaseId::new(1);
  let epoch1 = engine.bump_catalog_epoch(tenant, db, None);
  let sent = rx.try_recv()?;
  assert_eq!(sent, CatalogInvalidation::database(tenant.get(), db.get()));

  let applied = engine.apply_invalidation(CatalogInvalidation::database(tenant.get(), db.get()));
  assert_eq!(applied, epoch1 + 1);
  assert!(
    rx.try_recv().is_err(),
    "apply_invalidation must never echo invalidations back to inv_tx"
  );
  Ok(())
}
