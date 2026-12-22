//! Live PostgreSQL 19 wire compatibility with the host psql client.

use core::ptr::null;

use anydb_base::EngineKind;
mod test_support;

use std::{
  env,
  ffi::{CString, c_char},
  fs::File,
  io::{self, Read},
  os::{
    fd::{AsRawFd, FromRawFd},
    unix::process::ExitStatusExt,
  },
  path::{Path, PathBuf},
  process::ExitStatus,
  rc::Rc,
  time::Duration,
};

use anydb_base::TimeoutBudget;
use anydb_net::{Shutdown, TlsAcceptorSlot};
use anydb_pg_engine::PgOrgAuth;
use anydb_pg_net::NetCfg;
use anydb_pg_proto::ServerSecret;
use anydb_pg_server::{Listener, ServerCfg};
use anydb_runtime::AnyDbConfig;
use hio::{Runtime, current_net_core, spawn_local};
use hio_conn::{TlsMode, TlsSource};
use hio_exec::sleep;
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

/// One spawned `psql` client and the parent pipe ends of its output.
struct PsqlProc {
  /// Child process identifier.
  pid: i32,
  /// Parent read end of the standard output.
  stdout: File,
  /// Parent read end of the standard error.
  stderr: File,
}

/// Program, argument vector and environment vector of one `execve` call.
type ExecBlock = (CString, Vec<CString>, Vec<CString>);

/// Builds the `argv` and `envp` blocks for one `execve` call.
fn exec_block(program: &Path, arg_li: &[&str], env_li: &[(&str, &str)]) -> io::Result<ExecBlock> {
  let program = CString::new(program.as_os_str().as_encoded_bytes())
    .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "program contains NUL"))?;
  let mut argv = Vec::with_capacity(arg_li.len() + 1);
  argv.push(CString::new("psql").expect("psql argv[0]"));
  for arg in arg_li {
    argv.push(
      CString::new(*arg)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "argument contains NUL"))?,
    );
  }
  let mut envp = env::vars()
    .map(|(key, val)| format!("{key}={val}"))
    .collect::<Vec<_>>();
  for (key, val) in env_li {
    let entry = format!("{key}={val}");
    match envp
      .iter_mut()
      .find(|item| item.starts_with(&format!("{key}=")))
    {
      Some(slot) => *slot = entry,
      None => envp.push(entry),
    }
  }
  let envp = envp
    .into_iter()
    .map(|item| CString::new(item).expect("environment entry has no NUL"))
    .collect();
  Ok((program, argv, envp))
}

/// Calls one pointer vector into a null-terminated `char *const *`.
fn ptr_block(items: &[CString]) -> Vec<*const c_char> {
  let mut ptr_li = items.iter().map(|item| item.as_ptr()).collect::<Vec<_>>();
  ptr_li.push(null());
  ptr_li
}

/// Creates one close-on-exec pipe and wraps both ends.
fn pipe_pair() -> io::Result<(File, File)> {
  let mut fd_li = [0_i32; 2];
  // SAFETY: `fd_li` points to two writable `c_int` slots owned by this frame.
  if unsafe { pipe(fd_li.as_mut_ptr()) } < 0 {
    return Err(io::Error::last_os_error());
  }
  // SAFETY: `pipe` returned two fresh descriptors owned by this process and
  // neither is used elsewhere.
  Ok(unsafe { (File::from_raw_fd(fd_li[0]), File::from_raw_fd(fd_li[1])) })
}

/// Spawns one fresh `psql` connection with captured standard streams.
fn spawn_psql(psql: &Path, port: u16, sslmode: &str, sql: &'static str) -> io::Result<PsqlProc> {
  let port_text = port.to_string();
  let arg_li = [
    "-X",
    "-q",
    "-A",
    "-t",
    "-v",
    "ON_ERROR_STOP=0",
    "-v",
    "VERBOSITY=verbose",
    "-h",
    "127.0.0.1",
    "-p",
    port_text.as_str(),
    "-U",
    "anydb",
    "-d",
    "anydb",
    "-c",
    sql,
  ];
  let env_li = [
    ("PGPASSWORD", "secret"),
    ("PGSSLMODE", sslmode),
    ("PGCONNECT_TIMEOUT", "10"),
  ];
  let (program, argv, envp) = exec_block(psql, &arg_li, &env_li)?;
  let argv_ptr = ptr_block(&argv);
  let envp_ptr = ptr_block(&envp);
  let (out_r, out_w) = pipe_pair()?;
  let (err_r, err_w) = pipe_pair()?;
  let devnull = File::open("/dev/null")?;
  let devnull_fd = devnull.as_raw_fd();
  // SAFETY: the child branch only calls async-signal-safe libc functions and
  // `_exit`, and every pointer it uses was built before the fork.
  let pid = unsafe { fork() };
  if pid < 0 {
    return Err(io::Error::last_os_error());
  }
  if pid == 0 {
    // SAFETY: this is the post-fork child image; `dup2` installs the pipe ends
    // on the standard descriptors and `execve` replaces the image.
    unsafe {
      if dup2(devnull_fd, 0) < 0 || dup2(out_w.as_raw_fd(), 1) < 0 || dup2(err_w.as_raw_fd(), 2) < 0
      {
        _exit(127);
      }
      execve(program.as_ptr(), argv_ptr.as_ptr(), envp_ptr.as_ptr());
      _exit(127);
    }
  }
  drop(out_w);
  drop(err_w);
  drop(devnull);
  Ok(PsqlProc {
    pid,
    stdout: out_r,
    stderr: err_r,
  })
}

/// Captured streams and exit status of one `psql` client.
struct PsqlCapture {
  /// Standard output.
  stdout: String,
  /// Standard error.
  stderr: String,
  /// Exit status code.
  code: Option<i32>,
}

/// Reads both pipes and reaps the child.
fn capture_psql(proc: PsqlProc) -> io::Result<PsqlCapture> {
  let PsqlProc {
    pid,
    mut stdout,
    mut stderr,
  } = proc;
  let mut out = String::new();
  stdout.read_to_string(&mut out)?;
  let mut err = String::new();
  stderr.read_to_string(&mut err)?;
  Ok(PsqlCapture {
    stdout: out,
    stderr: err,
    code: wait_exit(pid)?.code(),
  })
}

/// Reaps one child and returns its wait status.
fn wait_exit(pid: i32) -> io::Result<ExitStatus> {
  let mut status = 0_i32;
  loop {
    // SAFETY: `pid` names a direct child this test spawned and has not reaped,
    // and `status` points to one writable `c_int`.
    let rc = unsafe { waitpid(pid, &raw mut status, 0) };
    if rc >= 0 {
      return Ok(ExitStatus::from_raw(status));
    }
    let err = io::Error::last_os_error();
    if err.kind() != io::ErrorKind::Interrupted {
      return Err(err);
    }
  }
}

// Process primitives used by the local spawn wrapper.
//
// SAFETY: every symbol is the platform C library contract; callers pass values
// produced by the matching libc call in this file.
unsafe extern "C" {
  fn pipe(fd_li: *mut i32) -> i32;
  fn fork() -> i32;
  fn dup2(old_fd: i32, new_fd: i32) -> i32;
  fn execve(program: *const c_char, argv: *const *const c_char, envp: *const *const c_char) -> i32;
  fn _exit(code: i32) -> !;
  fn waitpid(pid: i32, status: *mut i32, options: i32) -> i32;
}

/// Runs each SQL statement through one fresh `psql` connection.
async fn psql_script(
  psql: &Path,
  port: u16,
  sslmode: &str,
  query_li: &[&'static str],
) -> Vec<PsqlOut> {
  let mut out_li = Vec::with_capacity(query_li.len());
  for sql in query_li {
    let captured = match spawn_psql(psql, port, sslmode, sql) {
      Ok(proc) => match hio::spawn_blocking(move || capture_psql(proc)).await {
        Ok(Ok(captured)) => captured,
        Ok(Err(err)) => PsqlCapture {
          stdout: String::new(),
          stderr: err.to_string(),
          code: None,
        },
        Err(err) => PsqlCapture {
          stdout: String::new(),
          stderr: err.to_string(),
          code: None,
        },
      },
      Err(err) => PsqlCapture {
        stdout: String::new(),
        stderr: err.to_string(),
        code: None,
      },
    };
    out_li.push(PsqlOut {
      sql,
      stdout: captured.stdout,
      stderr: captured.stderr,
      code: captured.code,
    });
  }
  out_li
}

/// Starts the in-process server and returns its loopback port.
async fn start_server(
  tls: TlsMode,
) -> Result<(u16, Shutdown, test_support::MockInstance), TestError> {
  let (instance, _cluster) = test_support::new_instance(AnyDbConfig::default()).await?;
  let engine = instance.engine_handle();
  let org_id = engine
    .probe()
    .dir
    .borrow()
    .org("anydb")
    .ok_or("default org missing")?;
  let mut role = engine
    .org_store()
    .map_err(|err| err.to_string())?
    .get_role_by_name(org_id, EngineKind::Pg, "anydb", TimeoutBudget::empty())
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
  let auth = PgOrgAuth::new(Rc::clone(&engine), 0, Some("anydb")).map_err(|err| err.to_string())?;
  let server = test_support::MockServer::new(
    server_cfg,
    auth,
    None,
    test_support::hook(Rc::clone(&engine)),
  )
  .map_err(|err| err.to_string())?;
  let opener = test_support::opener(engine)?;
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
    let out_li = psql_script(&psql, port, "disable", &query_li).await;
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
    let out_li = psql_script(&psql, port, "require", &query_li).await;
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
