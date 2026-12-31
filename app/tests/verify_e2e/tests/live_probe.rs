//! Live environment probe and real host psql loopback smoke test.
//!
//! The Docker Compose stack (`anydb-pgadmin`, `anydb-pg`) is optional and is
//! reported accurately when absent. The psql test never needs
//! it: an ephemeral in-process mock `anydbd` listener is bound on
//! `127.0.0.1:0`, a real PostgreSQL 19 client connects over TCP and runs the
//! wire-level smoke queries. No external container or network is involved.

#![recursion_limit = "256"]
mod support;

use std::{
  env,
  fs::File,
  io::{self, ErrorKind, Read, Write},
  os::{
    fd::{FromRawFd, RawFd},
    unix::process::ExitStatusExt,
  },
  panic::resume_unwind,
  path::{Path, PathBuf},
  process::ExitStatus,
  rc::Rc,
  thread,
  time::Duration,
};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_net::Shutdown;
use anydb_pg_engine::{AnyDbConfig, PgOrgAuth};
use anydb_pg_net::NetCfg;
use anydb_pg_proto::ServerSecret;
use anydb_pg_server::{Listener, Server, ServerCfg};
use anydb_runtime_meta::AnyDbConfig as RuntimeAnyDbConfig;
use anydb_spi_type::EngineId;
use anydb_srv::{
  DaemonCfg,
  config::{DEFAULT_CONF_DIR, EngineCfg},
  role::NodeRoleCfg,
};
use anydb_verify_e2e::{VerifyError, message};
use hio::{
  Runtime, current_driver, current_net_core, join,
  proc::{ProcSignal, ProcSpawnDriver, SpawnOpt, SpawnedProc, StdioMode},
  spawn_blocking,
};
use hio_conn::TlsMode;
use hio_exec::{cold_pin, timeout};

/// Password seeded into the ephemeral mock role.
const PASSWORD: &str = "verify-secret";
/// Salt of the deterministic SCRAM verifier.
const SALT: &[u8] = b"verify-salt-0123";
/// Containers of the optional live stack.
const COMPOSE_NAME_LI: [&str; 2] = ["anydb-pgadmin", "anydb-pg"];
/// Deadline for one host client to close its output streams.
const HOST_PROC_TIMEOUT: Duration = Duration::from_secs(5);

/// Builds a deterministic mock engine with a password-authenticated role.
async fn probe_engine() -> Result<(Rc<support::MockEngine>, MockKvCluster), VerifyError> {
  let (engine, cluster) = support::engine_parts(&AnyDbConfig::default())?;
  let engine = Rc::new(engine);
  let (org, _database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let secret = ServerSecret::from_password(PASSWORD.as_bytes(), SALT, 4_096)
    .map_err(|err| message(err.to_string()))?;
  let mut role = engine
    .get_role(
      OrgId::new(org.tenant_id),
      role.role_id,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or_else(|| message("seeded role missing"))?;
  role.scram_verifier = Some(secret.encode().into_bytes());
  engine.alter_role(&role).await?;
  Ok((engine, cluster))
}

/// Resolves the host PostgreSQL client from `ANYDB_PSQL_BIN` or `PATH`.
fn psql_bin() -> Result<PathBuf, VerifyError> {
  if let Some(raw) = env::var_os("ANYDB_PSQL_BIN") {
    let path = PathBuf::from(raw);
    if path.is_file() {
      return Ok(path);
    }
    return Err(message(format!(
      "ANYDB_PSQL_BIN={} is not a psql executable",
      path.display()
    )));
  }
  let search = env::var_os("PATH").ok_or_else(|| {
    message(
      "psql client not found: install the PostgreSQL 19 client or set ANYDB_PSQL_BIN=/path/to/psql",
    )
  })?;
  for dir in env::split_paths(&search) {
    let candidate = dir.join("psql");
    if candidate.is_file() {
      return Ok(candidate);
    }
  }
  Err(message(
    "psql client not found on PATH: install the PostgreSQL 19 client or set ANYDB_PSQL_BIN=/path/to/psql",
  ))
}

/// One spawned host client and the pipes carrying its output.
struct HostProc {
  /// Child process identifier.
  pid: u32,
  /// Parent read end of the child standard output.
  stdout: Option<File>,
  /// Parent read end of the child standard error.
  stderr: Option<File>,
}

/// Wraps one parent pipe end reported by `proc_spawn` in an owning file.
fn pipe_file(fd: RawFd) -> File {
  // SAFETY: `proc_spawn` returns the sole parent read end of this pipe, so the
  // file takes ownership of it and closes it exactly once.
  unsafe { File::from_raw_fd(fd) }
}

/// Wraps one spawned host client and its captured pipe ends.
fn capture_proc(spawned: SpawnedProc<RawFd>) -> HostProc {
  HostProc {
    pid: spawned.pid,
    stdout: spawned.stdout.map(pipe_file),
    stderr: spawned.stderr.map(pipe_file),
  }
}

/// Spawns the real psql client against the loopback listener.
fn spawn_psql(psql: &Path, port: u16, sql_li: &[&str]) -> Result<HostProc, VerifyError> {
  let driver = current_driver();
  let port_text = port.to_string();
  let mut arg_owned: Vec<String> = [
    "-X",
    "-w",
    "-h",
    "127.0.0.1",
    "-p",
    port_text.as_str(),
    "-U",
    "alice",
    "-d",
    "acme_db",
    "-A",
    "-t",
    "-v",
    "ON_ERROR_STOP=1",
  ]
  .iter()
  .map(|arg| String::from(*arg))
  .collect();
  for sql in sql_li {
    arg_owned.push(String::from("-c"));
    arg_owned.push(String::from(*sql));
  }
  let arg_view_li = arg_owned
    .iter()
    .map(|arg| Path::new(arg).into())
    .collect::<Vec<_>>();
  let env_view_li = [
    ("PGPASSWORD", PASSWORD),
    ("PGAPPNAME", "anydb_verify_e2e"),
    ("PGCONNECT_TIMEOUT", "5"),
  ]
  .iter()
  .map(|(key, value)| (Path::new(key).into(), Path::new(value).into()))
  .collect::<Vec<_>>();
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_view_li)
    .with_env_li(&env_view_li)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Pipe)
    .with_stderr(StdioMode::Pipe);
  let spawned = driver
    .proc_spawn(psql.into(), &opt, &[])
    .map_err(|err| message(err.to_string()))?;
  Ok(capture_proc(spawned))
}

/// Reads one captured pipe to the end on the blocking pool.
async fn read_pipe(file: Option<File>) -> Result<String, VerifyError> {
  let Some(mut file) = file else {
    return Ok(String::new());
  };
  spawn_blocking(move || {
    let mut text = String::new();
    file.read_to_string(&mut text).map(|_| text)
  })
  .await
  .map_err(|err| message(err.to_string()))?
  .map_err(|err| message(err.to_string()))
}

/// Reaps one spawned host client and returns its wait status.
///
/// The runtime binds process spawning, but the process-watch contract that
/// exports `waitpid` is not compiled into this suite, so the one symbol the
/// reaping path needs is declared here. Every child the suite spawns has
/// stdout and stderr redirected to pipes, so the status word is all that stays
/// to be collected after both streams reach EOF.
async fn wait_exit(pid: u32) -> Result<ExitStatus, VerifyError> {
  spawn_blocking(move || {
    let pid =
      i32::try_from(pid).map_err(|_| message("child pid does not fit the platform type"))?;
    let mut status: i32 = 0;
    loop {
      // SAFETY: `pid` names a direct child this process spawned and has not
      // reaped yet, and `status` points to one writable `c_int`.
      let rc = unsafe { waitpid(pid, &raw mut status, 0) };
      if rc >= 0 {
        return Ok(ExitStatus::from_raw(status));
      }
      let err = io::Error::last_os_error();
      if err.kind() != ErrorKind::Interrupted {
        return Err(message(err.to_string()));
      }
    }
  })
  .await
  .map_err(|err| message(err.to_string()))?
}

// Waits for one child process to change state.
//
// SAFETY: this is the platform C library symbol already linked into the
// process; callers pass a live child identifier and a writable status word.
unsafe extern "C" {
  fn waitpid(pid: i32, status: *mut i32, options: i32) -> i32;
}

/// Runs one psql command and returns `(exit_ok, stdout, stderr)`.
///
/// Both streams are drained on the blocking pool while the loopback server
/// keeps serving, so a slow client can never stall the worker core. The child
/// is always reaped after its streams close, and only a timed-out child is
/// killed first, so a reused identifier is never signalled. The ON_ERROR_STOP
/// setting reports every failed statement on stderr, which also marks a smoke
/// run as failed.
async fn run_psql(
  psql: &Path,
  port: u16,
  sql_li: &[&str],
) -> Result<(bool, String, String), VerifyError> {
  let HostProc {
    pid,
    stdout,
    stderr,
  } = spawn_psql(psql, port, sql_li)?;
  let read = join(read_pipe(stdout), read_pipe(stderr));
  let (stdout, stderr) = match timeout(HOST_PROC_TIMEOUT, read).await {
    Ok(completed) => completed,
    Err(_) => {
      current_driver().proc_kill(pid, ProcSignal::Kill).ok();
      wait_exit(pid).await.ok();
      return Err(message("psql did not finish within the probe window"));
    }
  };
  let status = wait_exit(pid).await?;
  let stdout = stdout?;
  let stderr = stderr?;
  Ok((status.success() && stderr.is_empty(), stdout, stderr))
}

/// Runs `docker ps` through the active `hio` process driver.
async fn docker_name_li() -> Result<Option<String>, VerifyError> {
  let driver = current_driver();
  let arg_owned = ["ps", "--format", "{{.Names}}"];
  let arg_view_li = arg_owned
    .iter()
    .map(|arg| Path::new(arg).into())
    .collect::<Vec<_>>();
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_view_li)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Pipe)
    .with_stderr(StdioMode::Pipe);
  let spawned = driver
    .proc_spawn(Path::new("docker").into(), &opt, &[])
    .map_err(|err| message(err.to_string()))?;
  let HostProc {
    pid,
    stdout,
    stderr,
  } = capture_proc(spawned);
  let read = join(read_pipe(stdout), read_pipe(stderr));
  let (stdout, stderr) = match timeout(HOST_PROC_TIMEOUT, read).await {
    Ok(completed) => completed,
    Err(_) => {
      driver.proc_kill(pid, ProcSignal::Kill).ok();
      wait_exit(pid).await.ok();
      return Err(message("docker ps did not finish within the probe window"));
    }
  };
  let status = wait_exit(pid).await?;
  let stdout = stdout?;
  let stderr = stderr?;
  // A daemon reachability failure is reported by the CLI on stderr or through a
  // non-zero exit status; only a clean run means the listing itself succeeded.
  Ok((status.success() && stderr.is_empty()).then_some(stdout))
}

/// Describes whether the optional Docker Compose stack is running.
fn probe_docker() -> String {
  let Ok(runtime) = Runtime::new() else {
    return String::from(
      "docker_compose: docker CLI unavailable; pgAdmin/Playwright live checks skipped",
    );
  };
  let Ok(output) = runtime.block_on(Box::pin(docker_name_li())) else {
    return String::from(
      "docker_compose: docker CLI unavailable; pgAdmin/Playwright live checks skipped",
    );
  };
  let Some(name_out) = output else {
    return String::from(
      "docker_compose: daemon unavailable; pgAdmin/Playwright live checks skipped",
    );
  };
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
  writeln!(out, "{line}").ok();
}

#[test]
fn daemon_config_is_constructible_for_a_loopback_stack() {
  let plain_listen = "127.0.0.1:0".parse().expect("loopback address");
  let cfg = DaemonCfg {
    engine: RuntimeAnyDbConfig::default(),
    engine_li: vec![EngineCfg {
      kind: EngineId::PG,
      enabled: true,
      plain_listen,
      tls_listen: None,
    }],
    admin_listen: "127.0.0.1:0".parse().expect("admin address"),
    uds_dir: None,
    admin_uds: None,
    node_key: None,
    conf_dir: PathBuf::from(DEFAULT_CONF_DIR),
    shutdown_grace_ms: 100,
    node: NodeRoleCfg::default(),
    dir_services: Default::default(),
  };
  assert!(cfg.admin_listen.ip().is_loopback());
  let pg_cfg = cfg
    .engine_cfg(EngineId::PG)
    .expect("the PostgreSQL engine listener must be registered");
  assert!(pg_cfg.plain_listen.ip().is_loopback());
  assert!(!cfg.engine.shared.keyspace.is_empty());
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
#[ignore = "requires a host psql client via ANYDB_PSQL_BIN or PATH"]
fn real_psql_runs_the_pg19_wire_smoke_over_loopback() -> Result<(), VerifyError> {
  let psql = psql_bin()?;
  let handle = thread::Builder::new()
    .name(String::from("live_probe_psql"))
    .stack_size(16 * 1024 * 1024)
    .spawn(move || -> Result<(), VerifyError> {
      let runtime = Runtime::new().map_err(|err| message(err.to_string()))?;
      runtime.block_on(cold_pin(|| async {
        let (engine, _cluster) = probe_engine().await?;
        let auth = PgOrgAuth::new(Rc::clone(&engine), Some("acme"));
        let cfg = ServerCfg {
          tls_mode: TlsMode::Disabled,
          default_org: Some("acme".into()),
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
        let server = Server::new(cfg, auth, None, support::hook(Rc::clone(&engine)))
          .map_err(|err| message(err.to_string()))?;
        let stop = Shutdown::new();
        let server_stop = stop.clone();
        let client_stop = stop.clone();
        let server_task = async move {
          let opener = support::opener(engine).map_err(|err| err.to_string())?;
          cold_pin(|| server.run(listener, server_stop, opener))
            .await
            .map_err(|err| err.to_string())
        };
        let client_task = async move {
          let outcome = async {
            let (ok, stdout, stderr) = run_psql(
              &psql,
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
              run_psql(&psql, addr.port(), &["SELECT * FROM definitely_missing"]).await?;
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
      }))
    })
    .expect("spawn live probe psql thread");
  match handle.join() {
    Ok(res) => res,
    Err(payload) => resume_unwind(payload),
  }
}
