//! Live PostgreSQL 19 wire compatibility with the host psql client.

use anydb_base::EngineKind;
mod test_support;

use std::{
  env,
  path::{Path, PathBuf},
  process::Command,
  rc::Rc,
  time::Duration,
};

use anydb::{AnyDbConfig, PgTenantAuth};
use anydb_base::TimeoutBudget;
use anydb_net::{Shutdown, TlsAcceptorSlot, TlsMode, TlsSource};
use anydb_pg_net::{Listener, NetCfg};
use anydb_pg_proto::ServerSecret;
use anydb_pg_server::ServerCfg;
use hio::{Runtime, net::current_net_core, spawn_local, time::sleep};
use test_support::TestError;

type TestResult = Result<(), TestError>;

/// Resolves the host PostgreSQL client from `ANYDB_PSQL_BIN` or `PATH`.
fn psql_bin() -> Result<PathBuf, TestError> {
  if let Some(raw) = env::var_os("ANYDB_PSQL_BIN") {
    let path = PathBuf::from(raw);
    if path.is_file() {
      return Ok(path);
    }
    return Err(TestError::Message(format!(
      "ANYDB_PSQL_BIN={} is not a psql executable",
      path.display()
    )));
  }
  let search = env::var_os("PATH").ok_or_else(|| {
    TestError::Message(String::from(
      "psql client not found: install the PostgreSQL 19 client or set ANYDB_PSQL_BIN=/path/to/psql",
    ))
  })?;
  for dir in env::split_paths(&search) {
    let candidate = dir.join("psql");
    if candidate.is_file() {
      return Ok(candidate);
    }
  }
  Err(TestError::Message(String::from(
    "psql client not found on PATH: install the PostgreSQL 19 client or set ANYDB_PSQL_BIN=/path/to/psql",
  )))
}

/// One captured `psql` invocation.
#[derive(Debug, Clone)]
struct PsqlOut {
  /// SQL sent to the server.
  sql: &'static str,
  /// Standard output.
  stdout: String,
  /// Standard error.
  stderr: String,
  /// Exit status code.
  code: Option<i32>,
}

/// Runs each SQL statement through one fresh `psql` connection.
#[expect(
  clippy::disallowed_methods,
  reason = "integration test drives the host psql client"
)]
fn psql_script(psql: &Path, port: u16, sslmode: &str, query_li: &[&'static str]) -> Vec<PsqlOut> {
  let mut out_li = Vec::with_capacity(query_li.len());
  for sql in query_li {
    let output = Command::new(psql)
      .arg("-X")
      .arg("-q")
      .arg("-A")
      .arg("-t")
      .arg("-v")
      .arg("ON_ERROR_STOP=0")
      .arg("-v")
      .arg("VERBOSITY=verbose")
      .arg("-h")
      .arg("127.0.0.1")
      .arg("-p")
      .arg(port.to_string())
      .arg("-U")
      .arg("anydb")
      .arg("-d")
      .arg("anydb")
      .arg("-c")
      .arg(sql)
      .env("PGPASSWORD", "secret")
      .env("PGSSLMODE", sslmode)
      .env("PGCONNECT_TIMEOUT", "10")
      .output();
    let (stdout, stderr, code) = match output {
      Ok(output) => (
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
        output.status.code(),
      ),
      Err(err) => (String::new(), err.to_string(), None),
    };
    out_li.push(PsqlOut {
      sql,
      stdout,
      stderr,
      code,
    });
  }
  out_li
}

/// Starts the in-process server and returns its loopback port.
async fn start_server(
  tls: TlsMode,
) -> Result<(u16, Shutdown, test_support::MockInstance), TestError> {
  let (instance, cluster) = test_support::new_instance(AnyDbConfig::default()).await?;
  let engine = instance.engine_handle();
  let tenant_id = engine
    .dir
    .borrow()
    .tenant("anydb")
    .ok_or("default tenant missing")?;
  let mut role = engine
    .tenant_store()
    .map_err(|err| err.to_string())?
    .get_role_by_name(tenant_id, EngineKind::Pg, "anydb", TimeoutBudget::empty())
    .await?
    .ok_or("default role missing")?;
  let secret = ServerSecret::from_password(b"secret", b"anydb-salt", 4096)?;
  role.set_scram_verifier(Some(secret.encode().into_bytes()));
  engine.alter_role(&role).await?;

  let server_cfg = ServerCfg {
    tls_mode: tls,
    ..ServerCfg::default()
  };
  let mut net_cfg = server_cfg.listener_cfg(NetCfg::default());
  if tls == TlsMode::Require {
    let data = format!("{}/../../app/cli/tests/data", env!("CARGO_MANIFEST_DIR"));
    net_cfg.tls = Some(TlsAcceptorSlot::new(TlsSource::pem(
      format!("{data}/tls_cert.pem"),
      format!("{data}/tls_key.pem"),
    ))?);
  }
  let listener = Listener::bind_tcp(current_net_core(), "127.0.0.1:0", net_cfg)?;
  let addr = listener.tcp_addr()?;
  let stop = Shutdown::new();
  let server_stop = stop.clone();
  let auth =
    PgTenantAuth::new(Rc::clone(&engine), 0, Some("anydb")).map_err(|err| err.to_string())?;
  let server = test_support::MockServer::new(
    server_cfg,
    auth,
    None,
    test_support::hook(Rc::clone(&engine)),
  )
  .map_err(|err| err.to_string())?;
  let opener = test_support::opener(engine, cluster);
  spawn_local(async move {
    server.run(listener, server_stop, opener).await.ok();
  });
  Ok((addr.port(), stop, instance))
}

#[test]
#[ignore = "requires a host psql client via ANYDB_PSQL_BIN or PATH"]
fn psql_runs_pg19_query_over_plaintext_tcp() -> TestResult {
  let psql = psql_bin()?;
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let (port, stop, _instance) = start_server(TlsMode::Disabled).await?;
    let query_li = [
      "SHOW server_version;",
      "SELECT 1 + 1;",
      "CREATE TABLE psql_t (id int8 PRIMARY KEY, v text);",
      "INSERT INTO psql_t VALUES (1, 'a');",
      "INSERT INTO psql_t VALUES (1, 'a') ON CONFLICT (id) DO SELECT RETURNING id, v;",
      "SELECT pid, gss_authenticated, principal, encrypted, credentials_delegated FROM pg_stat_gssapi;",
      "SELECT rolname FROM pg_roles ORDER BY rolname;",
      "SELECT 1 / 0;",
      "INSERT INTO psql_t VALUES (2, 'c') ON CONFLICT (id) DO SELECT;",
    ];
    let out_li = runtime
      .spawn_blocking(move || psql_script(&psql, port, "disable", &query_li))
      .await?;
    stop.trigger();
    sleep(Duration::from_millis(20)).await;

    for out in &out_li[..7] {
      assert_eq!(out.code, Some(0), "psql failed for {:?}: {out:?}", out.sql);
    }
    assert_ne!(
      out_li[7].code,
      Some(0),
      "the division must fail: {:?}",
      out_li[7]
    );
    assert_ne!(
      out_li[8].code,
      Some(0),
      "the gate must fail: {:?}",
      out_li[8]
    );
    assert_eq!(out_li[0].stdout.trim(), "19.0");
    assert_eq!(out_li[1].stdout.trim(), "2");
    assert_eq!(out_li[4].stdout.trim(), "1|a", "{:?}", out_li[4]);
    let row5 = out_li[5].stdout.trim();
    let (pid_text, rest) = row5
      .split_once('|')
      .ok_or_else(|| format!("expected pid column in pg_stat_gssapi row: {row5:?}"))?;
    let pid: i32 = pid_text.parse()?;
    assert!(pid > 0, "expected live backend pid > 0: {:?}", out_li[5]);
    assert_eq!(rest, "f||f|f", "{:?}", out_li[5]);
    assert_eq!(out_li[6].stdout.trim(), "anydb");
    assert!(
      out_li[7].stderr.contains("22012") && out_li[7].stderr.contains("division by zero"),
      "psql error output: {:?}",
      out_li[7]
    );
    assert!(
      out_li[8].stderr.contains("42601")
        && out_li[8]
          .stderr
          .contains("ON CONFLICT DO SELECT requires a RETURNING clause"),
      "psql error output: {:?}",
      out_li[8]
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
#[ignore = "requires a host psql client via ANYDB_PSQL_BIN or PATH"]
fn psql_talks_pg19_wire_over_required_tls() -> TestResult {
  let psql = psql_bin()?;
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let (port, stop, _instance) = start_server(TlsMode::Require).await?;
    let query_li = ["SHOW server_version;", "SELECT 'tls' AS channel;"];
    let out_li = runtime
      .spawn_blocking(move || psql_script(&psql, port, "require", &query_li))
      .await?;
    stop.trigger();
    sleep(Duration::from_millis(20)).await;
    for out in &out_li {
      assert_eq!(out.code, Some(0), "psql failed for {:?}: {out:?}", out.sql);
      assert!(
        out.stderr.is_empty(),
        "psql stderr for {:?}: {out:?}",
        out.sql
      );
    }
    assert_eq!(out_li[0].stdout.trim(), "19.0");
    assert_eq!(out_li[1].stdout.trim(), "tls");
    Ok::<(), TestError>(())
  })?;
  Ok(())
}
