//! Live environment probe and real `/usr/bin/psql` loopback smoke test.
//!
//! The Docker Compose stack (`anydb-pgadmin`, `anydb-pd1`, `anydb-tikv1`,
//! `anydb-pg`) is optional and is reported accurately when absent. The psql
//! test never needs
//! it: an ephemeral in-process mock `anydbd` listener is bound on
//! `127.0.0.1:0`, a real PostgreSQL 19 client connects over TCP and runs the
//! wire-level smoke queries. No external container or network is involved.

mod support;

use std::{
  env,
  fs::{self, File},
  io::{self, Write},
  path::Path,
  process::{Child, Command, ExitStatus, Stdio, id},
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb::{AnyDbConfig, PgTenantAuth};
use anydb_base::{EngineKind, TimeoutBudget, TimeoutCeiling};
use anydb_kv_mock::MockCluster;
use anydb_net::{Shutdown, TlsMode};
use anydb_pg_net::{Listener, NetCfg};
use anydb_pg_proto::ServerSecret;
use anydb_pg_server::{Server, ServerCfg};
use anydb_srv::config::{EngineCfg, ValkeyCfg};
use anydb_verify_e2e::{VerifyError, message};
use hio::{Runtime, join, net::current_net_core, time::sleep};

/// Password seeded into the ephemeral mock role.
const PASSWORD: &str = "verify-secret";
/// Salt of the deterministic SCRAM verifier.
const SALT: &[u8] = b"verify-salt-0123";
/// Absolute path of the host PostgreSQL client.
const PSQL: &str = "/usr/bin/psql";
/// Containers of the optional live stack.
const COMPOSE_NAME_LI: [&str; 4] = ["anydb-pgadmin", "anydb-pd1", "anydb-tikv1", "anydb-pg"];

/// Builds a deterministic mock engine with a password-authenticated role.
async fn probe_engine() -> Result<(Rc<support::MockEngine>, MockCluster), VerifyError> {
  let (engine, cluster) = support::engine_parts(&AnyDbConfig::default())?;
  let engine = Rc::new(engine);
  let (tenant, _database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let secret = ServerSecret::from_password(PASSWORD.as_bytes(), SALT, 4_096)
    .map_err(|err| message(err.to_string()))?;
  let mut role = engine
    .tenant_store()?
    .get_role(
      tenant.tenant_id,
      EngineKind::Pg,
      role.role_id,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or_else(|| message("seeded role missing"))?;
  role.set_scram_verifier(Some(secret.encode().into_bytes()));
  engine.alter_role(&role).await?;
  Ok((engine, cluster))
}

/// Spawns the real psql client against the loopback listener.
#[expect(
  clippy::disallowed_methods,
  reason = "the live probe must execute the real host psql client"
)]
fn spawn_psql(
  port: u16,
  sql_li: &[&str],
  stdout_path: &Path,
  stderr_path: &Path,
) -> Result<Child, VerifyError> {
  let stdout = File::create(stdout_path).map_err(|err| message(err.to_string()))?;
  let stderr = File::create(stderr_path).map_err(|err| message(err.to_string()))?;
  let mut command = Command::new(PSQL);
  command
    .args([
      "-X",
      "-w",
      "-h",
      "127.0.0.1",
      "-p",
      &port.to_string(),
      "-U",
      "alice",
      "-d",
      "acme_db",
      "-A",
      "-t",
      "-v",
      "ON_ERROR_STOP=1",
    ])
    .env("PGPASSWORD", PASSWORD)
    .env("PGAPPNAME", "anydb_verify_e2e")
    .env("PGCONNECT_TIMEOUT", "5")
    .stdin(Stdio::null())
    .stdout(Stdio::from(stdout))
    .stderr(Stdio::from(stderr));
  for sql in sql_li {
    command.arg("-c").arg(sql);
  }
  command.spawn().map_err(|err| message(err.to_string()))
}

/// Waits for `child` while yielding to the `hio` server task.
async fn wait_child(child: &mut Child) -> Result<ExitStatus, VerifyError> {
  for _ in 0..500 {
    if let Some(status) = child.try_wait().map_err(|err| message(err.to_string()))? {
      return Ok(status);
    }
    sleep(Duration::from_millis(10)).await;
  }
  Err(message("psql did not finish within the probe window"))
}

/// Runs one psql command and returns `(exit_ok, stdout, stderr)`.
///
/// Output goes to per-run temp files rather than pipes, so a large result can
/// never fill a pipe and deadlock the child before it exits. A timed-out child
/// is killed and reaped before the error is returned.
async fn run_psql(port: u16, sql_li: &[&str]) -> Result<(bool, String, String), VerifyError> {
  let stamp = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|elapsed| elapsed.as_nanos())
    .unwrap_or(0);
  let base = format!("anydb_psql_{}_{stamp}", id());
  let stdout_path = env::temp_dir().join(format!("{base}.out"));
  let stderr_path = env::temp_dir().join(format!("{base}.err"));
  let mut child = spawn_psql(port, sql_li, &stdout_path, &stderr_path)?;
  let status = match wait_child(&mut child).await {
    Ok(status) => status,
    Err(err) => {
      let _ = child.kill();
      let _ = child.wait();
      let _ = fs::remove_file(&stdout_path);
      let _ = fs::remove_file(&stderr_path);
      return Err(err);
    }
  };
  let stdout = fs::read_to_string(&stdout_path).map_err(|err| message(err.to_string()))?;
  let stderr = fs::read_to_string(&stderr_path).map_err(|err| message(err.to_string()))?;
  let _ = fs::remove_file(&stdout_path);
  let _ = fs::remove_file(&stderr_path);
  Ok((status.success(), stdout, stderr))
}

/// Describes whether the optional Docker Compose stack is running.
#[expect(
  clippy::disallowed_methods,
  reason = "the environment probe inspects the host Docker daemon"
)]
fn probe_docker() -> String {
  let output = Command::new("docker")
    .args(["ps", "--format", "{{.Names}}"])
    .output();
  let Ok(output) = output else {
    return String::from(
      "docker_compose: docker CLI unavailable; pgAdmin/Playwright live checks skipped",
    );
  };
  if !output.status.success() {
    return String::from(
      "docker_compose: daemon unavailable; pgAdmin/Playwright live checks skipped",
    );
  }
  let name_out = String::from_utf8_lossy(&output.stdout);
  let mut present = Vec::new();
  for name in COMPOSE_NAME_LI {
    if name_out.lines().any(|line| line.trim() == name) {
      present.push(name);
    }
  }
  if present.is_empty() {
    String::from(
      "docker_compose: no anydb container running; pgAdmin/Playwright live checks skipped",
    )
  } else {
    format!(
      "docker_compose: running containers {} (live pgAdmin/Playwright available)",
      present.join(",")
    )
  }
}

/// Writes one probe line to standard output; the test binary owns stdout.
fn emit(line: &str) {
  let mut out = io::stdout();
  let _ = writeln!(out, "{line}");
}

#[test]
fn daemon_config_is_constructible_for_a_loopback_stack() {
  let plain_listen = "127.0.0.1:0".parse().expect("loopback address");
  let cfg = anydb_srv::DaemonCfg {
    engine: AnyDbConfig::default(),
    engine_li: vec![EngineCfg {
      kind: EngineKind::Pg,
      enabled: true,
      plain_listen,
      tls_listen: None,
    }],
    valkey: ValkeyCfg {
      inline_value_max_bytes: 1_024,
      gc_batch_size: 256,
    },
    plain_listen,
    tls_listen: None,
    admin_listen: "127.0.0.1:0".parse().expect("admin address"),
    uds_dir: None,
    pg_port: 5_432,
    shutdown_grace_ms: 100,
  };
  assert!(cfg.plain_listen.ip().is_loopback());
  assert!(cfg.admin_listen.ip().is_loopback());
  let pg_cfg = cfg
    .engine_cfg(EngineKind::Pg)
    .expect("the PostgreSQL engine listener must be registered");
  assert_eq!(pg_cfg.plain_listen, cfg.plain_listen);
  assert!(!cfg.engine.pd_endpoint_li.is_empty());
}

#[test]
fn docker_compose_state_is_reported_accurately() {
  let note = probe_docker();
  emit(&note);
  assert!(
    note.starts_with("docker_compose: "),
    "the Docker probe must state its decision explicitly"
  );
  // The loopback psql path below needs zero containers, so an absent stack is
  // a reported skip rather than a failure. Exactly one classification is valid.
  let skipped = note.contains("skipped");
  let live = note.contains("running containers") && note.contains("available");
  assert!(
    skipped ^ live,
    "the Docker probe must classify exactly one outcome: {note}"
  );
}

#[test]
fn real_psql_runs_the_pg19_wire_smoke_over_loopback() -> Result<(), VerifyError> {
  if !Path::new(PSQL).exists() {
    emit("psql: /usr/bin/psql missing; loopback wire smoke skipped");
    return Ok(());
  }
  let runtime = Runtime::new().map_err(|err| message(err.to_string()))?;
  runtime.block_on(async {
    let (engine, cluster) = probe_engine().await?;
    let auth = PgTenantAuth::new(Rc::clone(&engine), 0, Some("acme"))
      .map_err(|err| message(err.to_string()))?;
    let cfg = ServerCfg {
      tls_mode: TlsMode::Disabled,
      default_tenant: Some("acme".into()),
      ..ServerCfg::default()
    };
    let listener = Listener::bind_tcp(
      current_net_core(),
      "127.0.0.1:0",
      cfg.listener_cfg(NetCfg::default()),
    )
    .map_err(|err| message(err.to_string()))?;
    let addr = listener
      .tcp_addr()
      .map_err(|err| message(err.to_string()))?;
    let server = Server::new(cfg, auth, None).map_err(|err| message(err.to_string()))?;
    let stop = Shutdown::new();
    let server_stop = stop.clone();
    let client_stop = stop.clone();
    let server_task = async move {
      let opener = support::opener(engine, cluster);
      server
        .run(listener, server_stop, opener)
        .await
        .map_err(|err| err.to_string())
    };
    let client_task = async move {
      let outcome = async {
        let (ok, stdout, stderr) = run_psql(
          addr.port(),
          &[
            "SHOW server_version",
            "SELECT 1 + 1",
            "CREATE TABLE live (id int8, v text)",
            "INSERT INTO live (id, v) VALUES (1, 'ok')",
            "SELECT id, v FROM live",
          ],
        )
        .await?;
        assert!(ok, "psql failed: {stderr}");
        let line_li: Vec<&str> = stdout
          .lines()
          .map(str::trim)
          .filter(|line| !line.is_empty())
          .collect();
        assert!(
          line_li.iter().any(|line| line.starts_with("19.0")),
          "server_version: {stdout}"
        );
        assert!(line_li.contains(&"2"), "1 + 1: {stdout}");
        assert!(line_li.contains(&"1|ok"), "live row: {stdout}");
        emit(&format!("psql: loopback wire smoke passed ({stdout:?})"));

        let (ok, _stdout, stderr) =
          run_psql(addr.port(), &["SELECT * FROM definitely_missing"]).await?;
        assert!(!ok, "missing table unexpectedly succeeded");
        assert!(
          stderr.contains("42P01") || stderr.contains("does not exist"),
          "missing SQLSTATE in psql stderr: {stderr}"
        );
        emit(&format!("psql: SQLSTATE error path passed ({stderr:?})"));
        Ok::<(), VerifyError>(())
      }
      .await;
      client_stop.trigger();
      outcome
    };
    let (server_result, client_result) = join(server_task, client_task).await;
    if let Err(err) = server_result {
      return Err(message(format!("server run failed: {err}")));
    }
    client_result?;
    Ok::<(), VerifyError>(())
  })?;
  Ok(())
}
