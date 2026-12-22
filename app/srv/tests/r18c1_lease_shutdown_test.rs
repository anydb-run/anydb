//! Regression tests for tickless grace sweeping and shutdown lease release (`r18c1`).

mod support;

use core::{cell::Cell, time::Duration};
use std::{error, net::TcpListener, rc::Rc};

use anydb_base::{EngineKind, NodeId, TimeoutBudget, TimeoutCeiling};
use anydb_cli::{
  cfg::SslMode,
  wire::{ClientCfg, PgClient},
};
use anydb_net::Shutdown;
use anydb_org::{ConnLeaseScope, ConnLeaseSlice, Result as OrgResult, conn_lease_key};
use anydb_pg_proto::ServerSecret;
use anydb_srv::{
  config,
  server::{LeaseAuth, serve_instance, spawn_lease_renew_task},
};
use clap_args::clap::Command;
use hio::{Runtime, spawn_local};
use hio_exec::sleep;
use hio_sync::AbortToken;

use crate::support::{MockEngine, NoModuleListener, hook, new_instance, opener};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Minimal fake auth plane tracking grace sweeps and shutdown stops.
struct FakeLeaseAuth {
  active: Cell<usize>,
  pending_grace: Cell<usize>,
  flush_cnt: Cell<usize>,
  stop_cnt: Cell<usize>,
}

impl FakeLeaseAuth {
  fn new(active: usize, pending_grace: usize) -> Self {
    Self {
      active: Cell::new(active),
      pending_grace: Cell::new(pending_grace),
      flush_cnt: Cell::new(0),
      stop_cnt: Cell::new(0),
    }
  }
}

impl LeaseAuth for FakeLeaseAuth {
  fn lease_cnt(&self) -> usize {
    self.active.get()
  }

  fn pending_grace_cnt(&self) -> usize {
    self.pending_grace.get()
  }

  async fn flush_grace(&self, _budget: TimeoutBudget, _abort: &AbortToken) -> OrgResult<usize> {
    self.flush_cnt.set(self.flush_cnt.get().saturating_add(1));
    self.pending_grace.set(0);
    Ok(1)
  }

  async fn stop_leases(&self, _budget: TimeoutBudget, _abort: &AbortToken) -> OrgResult<usize> {
    self.stop_cnt.set(self.stop_cnt.get().saturating_add(1));
    Ok(self.active.get())
  }
}

/// Reserves one ephemeral localhost port for `serve_instance`.
fn free_addr() -> Result<String, Box<dyn error::Error>> {
  let listener = TcpListener::bind("127.0.0.1:0")?;
  Ok(listener.local_addr()?.to_string())
}

#[test]
fn lease_sweeper_stays_silent_with_active_connections_and_no_grace() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let auth = Rc::new(FakeLeaseAuth::new(100_000, 0));
    let stop = Shutdown::new();
    spawn_lease_renew_task(Rc::clone(&auth), "pg", &stop);
    sleep(Duration::from_millis(200)).await;
    stop.trigger();
    sleep(Duration::from_millis(20)).await;
    assert_eq!(
      auth.flush_cnt.get(),
      0,
      "active connections without pending disconnect grace must not sweep"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn serve_instance_shutdown_releases_conn_lease_slices() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let pg_addr = free_addr()?;
    let port: u16 = pg_addr.rsplit(':').next().ok_or("missing port")?.parse()?;
    let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--pg-plain-listen",
      &pg_addr,
      "--admin-listen",
      "127.0.0.1:0",
    ])?;
    let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
    let (instance, cluster) = new_instance(cfg.engine.clone()).await?;
    let engine = instance.engine_handle();
    let (mut org, _db, mut role) = engine
      .seed("anydb", "r18c1_db", "r18c1_role", TimeoutCeiling::default())
      .await?;
    org.max_conn = 4;
    engine.update_org(&org).await?;
    let secret = ServerSecret::from_password(b"secret", b"r18c1-salt", 4096)?;
    role.set_scram_verifier(Some(secret.encode().into_bytes()));
    role.engine = EngineKind::Pg;
    engine.alter_role(&role).await?;
    let node_id = NodeId::new(u64::from(engine.node_id_wire())).expect("non-zero");
    let scope = ConnLeaseScope::Org { org_id: org.org_id };
    let key = conn_lease_key(scope, node_id);

    let opener_cluster = cluster.clone();
    let stop = Shutdown::new();
    let trigger = stop.clone();
    let handle = spawn_local(async move {
      let _ = serve_instance(
        cfg,
        instance,
        trigger,
        move |engine: Rc<MockEngine>| Ok(opener(engine, opener_cluster.clone())),
        hook,
        NoModuleListener,
      )
      .await;
    });

    sleep(Duration::from_millis(100)).await;
    let client = PgClient::connect(&ClientCfg {
      host: String::from("127.0.0.1"),
      port,
      user: String::from("r18c1_role"),
      password: String::from("secret"),
      database: Some(String::from("r18c1_db")),
      org: Some(String::from("anydb")),
      keyspace: None,
      application_name: String::from("r18c1-shutdown-test"),
      ssl: SslMode::Disable,
    })
    .await?;

    let raw_before = engine
      .probe()
      .kv
      .get_raw(&key, TimeoutBudget::empty())
      .await?;
    assert!(
      raw_before.is_some(),
      "node-level slice must exist while held"
    );
    let slice_before = ConnLeaseSlice::decode(&raw_before.expect("present"))?;
    assert_eq!(slice_before.node_id, node_id);
    assert_eq!(slice_before.expires_at_ms, u64::MAX);

    // Keep the client open until shutdown so the slice is still held (and
    // would otherwise stay in disconnect grace) when `serve_instance` drains.
    stop.trigger();
    handle.await?;
    drop(client);
    let raw_after = engine
      .probe()
      .kv
      .get_raw(&key, TimeoutBudget::empty())
      .await?;
    assert!(
      raw_after.is_none(),
      "serve_instance shutdown must invoke OrgPlane::stop and release the node-level slice"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
