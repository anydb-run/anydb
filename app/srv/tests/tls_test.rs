//! Dedicated TLS listener end-to-end over the real PEM certificate pair.

use std::{error, rc::Rc, thread::Builder, time::Duration};

use anydb::{AnyDbConfig, AnyDbInstance, EmbedAuthLookup, EmbedReplBackend, EmbedSqlSession};
use anydb_base::{RoleScope, TimeoutBudget};
use anydb_cli::{
  cfg::SslMode,
  wire::{ClientCfg, PgClient},
};
use anydb_net::{Shutdown, TlsAcceptorSlot, TlsMode, TlsSource};
use anydb_pg_net::{Listener, NetCfg};
use anydb_pg_proto::ServerSecret;
use anydb_pg_repl::PgReplService;
use anydb_pg_server::{Server, ServerCfg};
use anydb_srv::server::TikvOpener;
use hio::{Runtime, net::current_net_core, spawn_local, time::sleep};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Stack size for the debug-build instance and wire future chain.
const TEST_STACK: usize = 16 * 1024 * 1024;

fn data_path(name: &str) -> String {
  format!("{}/../cli/tests/data/{name}", env!("CARGO_MANIFEST_DIR"))
}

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
fn dedicated_tls_listener_accepts_a_verified_handshake() -> TestResult {
  on_test_stack(|| {
    let runtime = Runtime::new().map_err(|err| err.to_string())?;
    runtime
      .block_on(async {
        let instance = AnyDbInstance::new(AnyDbConfig::default())
          .await
          .map_err(|err| err.to_string())?;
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
          tls_mode: TlsMode::Require,
          ..ServerCfg::default()
        };
        let mut net_cfg = server_cfg.listener_cfg(NetCfg::default());
        net_cfg.tls = Some(TlsAcceptorSlot::new(TlsSource::pem(
          data_path("tls_cert.pem"),
          data_path("tls_key.pem"),
        ))?);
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
          application_name: String::from("anydbd-tls-test"),
          ssl: SslMode::Require,
        })
        .await
        .map_err(|err| err.to_string())?;
        assert_eq!(client.execute("SELECT 1 AS one").await?, "SELECT 1");
        client.close().await;
        stop.trigger();
        sleep(Duration::from_millis(20)).await;
        Ok::<(), Box<dyn error::Error>>(())
      })
      .map_err(|err| err.to_string())?;
    Ok(())
  })
}
