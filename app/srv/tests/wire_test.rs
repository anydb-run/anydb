//! Live PostgreSQL Wire end-to-end against the embedded engine.

use core::time::Duration;
mod support;

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_cli::{
  cfg::SslMode,
  wire::{ClientCfg, PgClient},
};
use anydb_net::Shutdown;
use anydb_pg_engine::{AnyDbConfig, CreateRoleSpec, PgOrgAuth};
use anydb_pg_net::NetCfg;
use anydb_pg_proto::ServerSecret;
use anydb_pg_server::{Listener, ServerCfg};
use anydb_spi_tenant::CapMask;
use hio::{Runtime, current_net_core, spawn_local};
use hio_conn::TlsMode;
use hio_exec::sleep;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn wire_session_runs_sql_and_billing_guard() -> TestResult {
  let runtime = Runtime::new().map_err(|err| err.to_string())?;
  runtime
    .block_on(async {
      let (instance, cluster) = support::new_instance(AnyDbConfig::default()).await?;
      let engine = instance.engine_handle();
      let org = engine
        .create_org("default", TimeoutCeiling::default())
        .await?;
      let org_id = OrgId::new(org.tenant_id);
      let mut role = engine
        .get_role_by_name(org_id, "anydb", TimeoutBudget::empty())
        .await?
        .ok_or("default role missing")?;
      let secret = ServerSecret::from_password(b"secret", b"anydb-salt", 4096)?;
      role.scram_verifier = Some(secret.encode().into_bytes());
      engine.alter_role(&role).await?;
      let db_id = engine
        .probe()
        .kv
        .get_database_by_name(org_id, "anydb", TimeoutBudget::empty())
        .await?
        .ok_or("default database missing")?
        .db_id;
      engine
        .create_role(CreateRoleSpec::login(
          org_id,
          db_id,
          "reader",
          false,
          CapMask::EMPTY,
          Some(secret.encode().into_bytes()),
        ))
        .await?;

      let server_cfg = ServerCfg {
        tls_mode: TlsMode::Disabled,
        node_id: 1,
        ..ServerCfg::default()
      };
      let net_cfg = server_cfg.listener_cfg(NetCfg::default());
      let listener = Listener::bind_tcp(current_net_core(), "127.0.0.1:0", net_cfg)?;
      let addr = listener.tcp_addr()?;
      let stop = Shutdown::new();
      let server_stop = stop.clone();
      let auth =
        PgOrgAuth::new(Rc::clone(&engine), 0, Some("default")).map_err(|err| err.to_string())?;
      let server =
        support::MockServer::new(server_cfg, auth, None, support::hook(Rc::clone(&engine)))
          .map_err(|err| err.to_string())?;
      let opener = support::opener(engine, cluster);
      spawn_local(async move {
        let _ = server.run(listener, server_stop, opener).await;
      });

      let mut client = PgClient::connect(&ClientCfg {
        host: String::from("127.0.0.1"),
        port: addr.port(),
        user: String::from("anydb"),
        password: String::from("secret"),
        database: Some(String::from("anydb")),
        org: None,
        keyspace: None,
        application_name: String::from("anydbd-wire-test"),
        ssl: SslMode::Disable,
      })
      .await?;

      assert_eq!(
        client.execute("SELECT 1 AS one").await?.as_deref(),
        Some("SELECT 1")
      );
      let result = client.query("SELECT 'x' AS v").await?;
      assert_eq!(result.row_cnt(), 1);
      assert_eq!(result.row_li[0][0].as_deref(), Some(b"x".as_slice()));

      client.close().await;

      let mut reader = PgClient::connect(&ClientCfg {
        host: String::from("127.0.0.1"),
        port: addr.port(),
        user: String::from("reader"),
        password: String::from("secret"),
        database: Some(String::from("anydb")),
        org: None,
        keyspace: None,
        application_name: String::from("anydbd-wire-test"),
        ssl: SslMode::Disable,
      })
      .await?;
      let err = reader
        .query("SELECT * FROM pg_stat_org_usage")
        .await
        .expect_err("billing views are protected");
      assert!(
        format!("{err}").contains("42501"),
        "expected 42501, got {err}"
      );
      reader.close().await;
      stop.trigger();
      sleep(Duration::from_millis(20)).await;
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
  Ok(())
}
