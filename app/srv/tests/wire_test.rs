//! Live PostgreSQL Wire end-to-end against the embedded engine.

use core::time::Duration;
use std::{error, rc::Rc, thread::Builder};

use anydb::{AnyDbConfig, AnyDbInstance, EmbedAuthLookup, EmbedReplBackend, EmbedSqlSession};
use anydb_base::{RoleScope, TimeoutBudget};
use anydb_cli::{
  cfg::SslMode,
  wire::{ClientCfg, PgClient},
};
use anydb_net::{Shutdown, TlsMode};
use anydb_pg_net::{Listener, NetCfg};
use anydb_pg_proto::ServerSecret;
use anydb_pg_repl::PgReplService;
use anydb_pg_server::{Server, ServerCfg};
use anydb_srv::server::TikvOpener;
use hio::{Runtime, net::current_net_core, spawn_local, time::sleep};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Stack size for the debug-build instance and wire future chain.
const TEST_STACK: usize = 16 * 1024 * 1024;

fn on_test_stack<F>(body: F) -> TestResult
where
  F: FnOnce() -> Result<(), String> + Send + 'static,
{
  Builder::new()
    .stack_size(TEST_STACK)
    .spawn(body)?
    .join()
    .map_err(|_| String::from("test thread panicked"))?
    .map_err(Into::into)
}

#[test]
fn wire_session_runs_sql_and_billing_guard() -> TestResult {
  on_test_stack(|| {
    let runtime = Runtime::new().map_err(|err| err.to_string())?;
    runtime
      .block_on(async {
        let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
        let engine = instance.engine_handle();
        let tenant_id = engine
          .dir
          .borrow()
          .tenant("anydb")
          .ok_or("default tenant missing")?;
        let mut role = engine
          .catalog
          .get_role_by_name(tenant_id, "anydb", TimeoutBudget::empty())
          .await?
          .ok_or("default role missing")?;
        let secret = ServerSecret::from_password(b"secret", b"anydb-salt", 4096)?;
        role.scram_verifier = Some(secret.encode().into_bytes());
        engine
          .catalog
          .alter_role(&role, TimeoutBudget::empty())
          .await?;
        let db_id = engine
          .dir
          .borrow()
          .database(tenant_id, "anydb")
          .ok_or("default database missing")?;
        engine
          .create_role(
            tenant_id,
            db_id,
            "reader",
            RoleScope::DatabaseScoped,
            Some(secret.encode().into_bytes()),
          )
          .await?;

        let server_cfg = ServerCfg {
          tls_mode: TlsMode::Disabled,
          ..ServerCfg::default()
        };
        let net_cfg = server_cfg.listener_cfg(NetCfg::default());
        let listener = Listener::bind_tcp(current_net_core(), "127.0.0.1:0", net_cfg)?;
        let addr = listener.tcp_addr()?;
        let stop = Shutdown::new();
        let server_stop = stop.clone();
        let auth = EmbedAuthLookup::new(
          Rc::clone(&engine.catalog),
          Rc::clone(&engine.dir),
          Some("anydb"),
        );
        let server =
          Server::<EmbedSqlSession, PgReplService<EmbedReplBackend>, EmbedAuthLookup>::new(
            server_cfg, auth, None,
          )
          .map_err(|err| err.to_string())?;
        let opener = TikvOpener::new(engine);
        spawn_local(async move {
          let _ = server.run(listener, server_stop, opener).await;
        });

        let mut client = PgClient::connect(&ClientCfg {
          host: String::from("127.0.0.1"),
          port: addr.port(),
          user: String::from("anydb"),
          password: String::from("secret"),
          database: Some(String::from("anydb")),
          tenant: None,
          keyspace: None,
          application_name: String::from("anydbd-wire-test"),
          ssl: SslMode::Disable,
        })
        .await?;

        assert_eq!(client.execute("SELECT 1 AS one").await?, "SELECT 1");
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
          tenant: None,
          keyspace: None,
          application_name: String::from("anydbd-wire-test"),
          ssl: SslMode::Disable,
        })
        .await?;
        let err = reader
          .query("SELECT * FROM pg_stat_tenant_usage")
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
  })
}
