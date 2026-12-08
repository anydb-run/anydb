//! Daemon assembly and graceful drain over real pinned listeners.

use std::{
  error,
  io::{Read, Write},
  net::{SocketAddr, TcpStream},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb::{
  AnyDbConfig, EngineCtx, PgTenantAuth,
  instance::{DEFAULT_DATABASE, DEFAULT_ROLE, DEFAULT_TENANT},
};
use anydb_base::{DatabaseId, EngineKind, TenantId, TimeoutBudget};
use anydb_catalog::CatalogInvalidation;
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_net::{ListenerCfg, NetListener, Shutdown};
use anydb_srv::{config, server};
use clap_args::clap::Command;
use hio::{
  Runtime, chan::mpmc, net::current_net_core, spawn_local, sync::AbortSource, time::sleep,
};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Read deadline used while a listener reservation can still take a share of
/// the kernel's reuse-port connections.
const READY_READ_TIMEOUT: Duration = Duration::from_millis(25);
/// Pause between admin readiness probes.
const READY_RETRY_DELAY: Duration = Duration::from_millis(5);
/// Total time allowed for the topology to publish its admin endpoint.
const READY_DEADLINE: Duration = Duration::from_secs(3);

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

/// Reserves one ephemeral loopback port through the daemon's reuse-port
/// listener.
///
/// The reservation stays bound until the caller drops it, so the port never
/// returns to the kernel's ephemeral pool while the daemon starts. Releasing a
/// port first and rebinding it later would let a concurrently running test be
/// handed that port and then share it through `SO_REUSEPORT`.
fn reserve_loopback() -> Result<NetListener, Box<dyn error::Error>> {
  Ok(NetListener::bind_tcp(
    current_net_core(),
    "127.0.0.1:0",
    ListenerCfg::default(),
  )?)
}

fn http_get(addr: &str, path: &str) -> Result<String, Box<dyn error::Error>> {
  http_get_with(addr, path, Duration::from_secs(2))
}

fn http_get_with(
  addr: &str,
  path: &str,
  timeout: Duration,
) -> Result<String, Box<dyn error::Error>> {
  http_raw(
    addr,
    &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
    timeout,
  )
}

fn http_raw(addr: &str, request: &str, timeout: Duration) -> Result<String, Box<dyn error::Error>> {
  let sock: SocketAddr = addr.parse()?;
  let mut stream = TcpStream::connect_timeout(&sock, timeout)?;
  stream.set_read_timeout(Some(timeout))?;
  stream.write_all(request.as_bytes())?;
  let mut body = String::new();
  stream.read_to_string(&mut body)?;
  Ok(body)
}

#[test]
fn multicore_topology_aggregates_admin_metrics_and_drains() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    // Hold both ports through the daemon's own reuse-port listener until the
    // topology has bound them; the kernel then never hands either port to a
    // concurrently running test, so no two processes can share one listener.
    let plain_reservation = reserve_loopback()?;
    let plain_addr = plain_reservation.tcp_addr()?.to_string();
    let admin_reservation = reserve_loopback()?;
    let admin_addr = admin_reservation.tcp_addr()?.to_string();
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
    let topo = runtime.spawn_blocking(move || server::run_topology_until(cfg, stop_rx));
    let mut health = String::new();
    let deadline = Instant::now() + READY_DEADLINE;
    while Instant::now() < deadline {
      // The reservation still owns part of the reuse-port group, so a probe
      // may land there and never answer; a short deadline keeps polling until
      // the real admin endpoint takes its share.
      match http_get_with(&admin_addr, "/healthz", READY_READ_TIMEOUT) {
        Ok(resp) if !resp.is_empty() => {
          health = resp;
          break;
        }
        _ => sleep(READY_RETRY_DELAY).await,
      }
    }
    let mut admin_reservation = Some(admin_reservation);
    let mut failure: Option<Box<dyn error::Error>> = None;
    let mut metrics = String::new();
    let mut oversized_head = String::new();
    if health.is_empty() {
      failure = Some(String::from("admin endpoint did not respond").into());
    } else {
      // The admin answered, so its listener is bound and the daemon now owns
      // the admin port by itself; only then may the reservation go.
      drop(admin_reservation.take());
      sleep(Duration::from_millis(80)).await;
      match http_get(&admin_addr, "/metrics") {
        Ok(body) => metrics = body,
        Err(err) => failure = Some(err),
      }
      if failure.is_none() {
        let overlong = format!(
          "GET /metrics HTTP/1.1\r\nHost: localhost\r\nX-Overlong: {}\r\n\r\n",
          "a".repeat(9 * 1024)
        );
        match http_raw(&admin_addr, &overlong, Duration::from_secs(2)) {
          Ok(head) => oversized_head = head,
          Err(err) => failure = Some(err),
        }
      }
    }
    // Every path drains the workers before releasing either reservation,
    // because a worker may still be binding the plain port.
    drop(stop_close);
    let joined = topo.await;
    drop(admin_reservation.take());
    drop(plain_reservation);
    if let Some(err) = failure {
      return Err(err);
    }
    joined??;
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
  let engine = EngineCtx::new_mock(&AnyDbConfig::default())?;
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
