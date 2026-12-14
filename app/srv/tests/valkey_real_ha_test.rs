//! Real two-node Valkey HA probe over one shared TiKV 9 + PD 9 cluster.
//!
//! The suite launches two `anydbd` processes from `CARGO_BIN_EXE_anydbd`, each
//! listening on its own loopback port and sharing the keyspace resolved from
//! `ANYDB_TEST_PD_ENDPOINT`. It never falls back to a mock cluster or to an
//! in-process simulator: a missing endpoint or an unavailable cluster fails the
//! run instead of skipping it.

#![cfg(feature = "valkey")]

use core::{mem::size_of, ptr::null, str::from_utf8};
use std::{
  env,
  ffi::{CString, c_char},
  fs::{self, File},
  io::{self, Read, Write},
  net::{TcpListener, TcpStream},
  os::{fd::AsRawFd, unix::process::ExitStatusExt},
  path::PathBuf,
  process::{self, ExitStatus},
  thread::sleep,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anydb_valkey_server::ValkeyIdle;

/// Deadline for one daemon to accept authenticated traffic.
const STARTUP_DEADLINE: Duration = Duration::from_secs(30);
/// Deadline for a metadata change committed by one node to reach its peer.
const CONVERGE_DEADLINE: Duration = Duration::from_secs(20);
/// Pause that forces one idle connection through the parking path.
const IDLE_PAUSE: Duration = Duration::from_secs(2);
/// Keyspace prefix shared by both daemon processes of the probe.
const KEYSPACE_PREFIX: &str = "vkhareal";
/// Password of the temporary ACL user created by the probe.
const ACL_PASSWORD: &str = "ha-pass";
/// `ACL SETUSER` password clause of the temporary user.
const ACL_PASSWORD_ARG: &[u8] = b">ha-pass";
/// Name of the temporary ACL user created by the probe.
const ACL_USER: &str = "ha_rw";
/// One RESP reply frame used by the assertions of this suite.
#[derive(Debug, PartialEq, Eq)]
enum Frame {
  /// Simple string.
  Status(Vec<u8>),
  /// Error string.
  Error(Vec<u8>),
  /// Integer reply.
  Int(i64),
  /// Bulk string, or null when the length is negative.
  Bulk(Option<Vec<u8>>),
  /// Array reply, or null when the length is negative.
  Array(Option<Vec<Frame>>),
}

impl Frame {
  /// Consumes one simple-string reply.
  fn status(self) -> Vec<u8> {
    match self {
      Self::Status(raw) => raw,
      other => panic!("expected a status reply, got {other:?}"),
    }
  }

  /// Consumes one integer reply.
  fn int(self) -> i64 {
    match self {
      Self::Int(raw) => raw,
      other => panic!("expected an integer reply, got {other:?}"),
    }
  }

  /// Consumes one bulk-string reply.
  fn bulk(self) -> Option<Vec<u8>> {
    match self {
      Self::Bulk(raw) => raw,
      other => panic!("expected a bulk reply, got {other:?}"),
    }
  }
}

/// One RESP client bound to a loopback daemon port.
struct Client {
  /// Socket talking to the daemon.
  stream: TcpStream,
  /// Bytes read from the socket but not decoded yet.
  buf: Vec<u8>,
}

impl Client {
  /// Connects one client to `port`.
  fn dial(port: u16) -> io::Result<Self> {
    let stream = TcpStream::connect(("127.0.0.1", port))?;
    stream.set_read_timeout(Some(Duration::from_secs(15)))?;
    stream.set_write_timeout(Some(Duration::from_secs(15)))?;
    Ok(Self {
      stream,
      buf: Vec::new(),
    })
  }

  /// Sends one command and decodes its single reply.
  fn call(&mut self, arg_li: &[&[u8]]) -> io::Result<Frame> {
    let mut out = format!("*{}\r\n", arg_li.len()).into_bytes();
    for arg in arg_li {
      out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
      out.extend_from_slice(arg);
      out.extend_from_slice(b"\r\n");
    }
    self.stream.write_all(&out)?;
    self.stream.flush()?;
    self.read_frame()
  }

  /// Reads one complete RESP frame.
  fn read_frame(&mut self) -> io::Result<Frame> {
    let line = self.read_line()?;
    let tag = *line
      .first()
      .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "empty RESP line"))?;
    let body = &line[1..];
    match tag {
      b'+' => Ok(Frame::Status(body.to_vec())),
      b'-' => Ok(Frame::Error(body.to_vec())),
      b':' => Ok(Frame::Int(parse_i64(body)?)),
      b'$' => {
        let len = parse_i64(body)?;
        if len < 0 {
          return Ok(Frame::Bulk(None));
        }
        let len = usize::try_from(len)
          .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "negative bulk length"))?;
        Ok(Frame::Bulk(Some(self.read_payload(len)?)))
      }
      b'*' => {
        let len = parse_i64(body)?;
        if len < 0 {
          return Ok(Frame::Array(None));
        }
        let len = usize::try_from(len)
          .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "negative array length"))?;
        let mut item_li = Vec::with_capacity(len);
        for _ in 0..len {
          item_li.push(self.read_frame()?);
        }
        Ok(Frame::Array(Some(item_li)))
      }
      other => Err(io::Error::new(
        io::ErrorKind::InvalidData,
        format!("unsupported RESP tag {:?}", char::from(other)),
      )),
    }
  }

  /// Reads one CRLF-terminated line without its terminator.
  fn read_line(&mut self) -> io::Result<Vec<u8>> {
    loop {
      if let Some(pos) = self.buf.windows(2).position(|pair| pair == b"\r\n") {
        let line = self.buf[..pos].to_vec();
        self.buf.drain(..pos + 2);
        return Ok(line);
      }
      self.fill()?;
    }
  }

  /// Reads one bulk payload plus its CRLF terminator.
  fn read_payload(&mut self, len: usize) -> io::Result<Vec<u8>> {
    while self.buf.len() < len + 2 {
      self.fill()?;
    }
    if self.buf.get(len..len + 2) != Some(b"\r\n") {
      return Err(io::Error::new(
        io::ErrorKind::InvalidData,
        "bulk payload is not CRLF terminated",
      ));
    }
    let payload = self.buf[..len].to_vec();
    self.buf.drain(..len + 2);
    Ok(payload)
  }

  /// Appends more bytes to the decode buffer.
  fn fill(&mut self) -> io::Result<()> {
    let mut chunk = [0_u8; 8192];
    let cnt = self.stream.read(&mut chunk)?;
    if cnt == 0 {
      return Err(io::Error::new(
        io::ErrorKind::UnexpectedEof,
        "daemon closed the connection",
      ));
    }
    self.buf.extend_from_slice(&chunk[..cnt]);
    Ok(())
  }
}

/// One `anydbd` child process and its captured startup log.
struct Daemon {
  /// Child process identifier.
  pid: i32,
  /// Valkey listener port.
  port: u16,
  /// Captured standard output.
  log: PathBuf,
  /// Captured standard error.
  err_log: PathBuf,
}

impl Daemon {
  /// Starts one daemon against `endpoint` with an explicit node identity.
  fn spawn(exe: &str, endpoint: &str, port: u16, node_id: u32, log: PathBuf) -> Self {
    let err_log = log.with_extension("err");
    let stdout = File::create(&log).expect("create the anydbd log file");
    let stderr = File::create(&err_log).expect("create the anydbd error log file");
    let pid = spawn_child(exe, endpoint, port, node_id, &stdout, &stderr)
      .unwrap_or_else(|err| panic!("spawn {exe} for {}: {err}", log.display()));
    Self {
      pid,
      port,
      log,
      err_log,
    }
  }

  /// Waits until the daemon serves `PING` on its Valkey port.
  fn wait_ready(&mut self) -> Client {
    let deadline = Instant::now() + STARTUP_DEADLINE;
    loop {
      if let Some(status) = try_wait(self.pid).expect("poll anydbd") {
        panic!("anydbd exited with {status}: {}", self.log_text());
      }
      if let Ok(mut client) = Client::dial(self.port)
        && let Ok(Frame::Status(raw)) = client.call(&[b"PING"])
        && raw.as_slice() == b"PONG"
      {
        return client;
      }
      assert!(
        Instant::now() < deadline,
        "anydbd on {} did not become ready: {}",
        self.port,
        self.log_text()
      );
      sleep(Duration::from_millis(50));
    }
  }

  /// Kills and reaps the daemon process.
  fn kill(&mut self) {
    // The child belongs to this process, so a direct signal needs no driver.
    // SAFETY: `kill` is the platform signal delivery call and the pid names a
    // direct child this test spawned.
    unsafe {
      kill(self.pid, SIGKILL);
    }
    wait_exit(self.pid).ok();
  }

  /// Reads the captured startup log for a failure message.
  fn log_text(&self) -> String {
    let mut text = fs::read_to_string(&self.log).unwrap_or_default();
    text.push_str(&fs::read_to_string(&self.err_log).unwrap_or_default());
    text
  }
}

impl Drop for Daemon {
  fn drop(&mut self) {
    self.kill();
    let _ = fs::remove_file(&self.log);
    let _ = fs::remove_file(&self.err_log);
  }
}

/// Builds one null-terminated `char *const` vector over `items`.
fn ptr_block(items: &[CString]) -> Vec<*const c_char> {
  let mut ptr_li = items.iter().map(|item| item.as_ptr()).collect::<Vec<_>>();
  ptr_li.push(null());
  ptr_li
}

/// Spawns the built daemon with the production-only Valkey listener.
fn spawn_child(
  exe: &str,
  endpoint: &str,
  port: u16,
  node_id: u32,
  stdout: &File,
  stderr: &File,
) -> io::Result<i32> {
  let listen = format!("127.0.0.1:{port}");
  let node_text = node_id.to_string();
  let arg_owned = [
    "--pg-enabled",
    "false",
    "--mariadb-enabled",
    "false",
    "--oracle-enabled",
    "false",
    "--valkey-enabled",
    "true",
    "--valkey-plain-listen",
    listen.as_str(),
    "--admin-listen",
    "127.0.0.1:0",
    "--worker-core-cnt",
    "1",
    "--node-id",
    node_text.as_str(),
    "--keyspace-prefix",
    KEYSPACE_PREFIX,
    "--pd-endpoint-li",
    endpoint,
    "--auto-create-keyspace",
    "true",
    "--shutdown-grace-ms",
    "1000",
  ];
  let program = CString::new(exe).expect("daemon path has no NUL");
  let mut argv = Vec::with_capacity(arg_owned.len() + 2);
  argv.push(program.clone());
  for arg in arg_owned {
    argv.push(CString::new(arg).expect("daemon argument has no NUL"));
  }
  let argv_ptr = ptr_block(&argv);
  let mut envp = env::vars()
    .map(|(key, val)| format!("{key}={val}"))
    .collect::<Vec<_>>();
  // The engine's recursive decode paths exceed the 2 MiB std default.
  let stack = String::from("RUST_MIN_STACK=16777216");
  match envp
    .iter_mut()
    .find(|item| item.starts_with("RUST_MIN_STACK="))
  {
    Some(slot) => *slot = stack,
    None => envp.push(stack),
  }
  let envp = envp
    .into_iter()
    .map(|item| CString::new(item).expect("environment entry has no NUL"))
    .collect::<Vec<_>>();
  let envp_ptr = ptr_block(&envp);
  let devnull = File::open("/dev/null")?;
  let devnull_fd = devnull.as_raw_fd();
  let stdout_fd = stdout.as_raw_fd();
  let stderr_fd = stderr.as_raw_fd();
  // SAFETY: the child branch only calls async-signal-safe libc functions and
  // `_exit`, and every pointer it uses was built before the fork.
  let pid = unsafe { fork() };
  if pid < 0 {
    return Err(io::Error::last_os_error());
  }
  if pid == 0 {
    // SAFETY: this is the post-fork child image; `dup2` installs the log files
    // on the standard descriptors and `execve` replaces the image.
    unsafe {
      if dup2(devnull_fd, 0) < 0 || dup2(stdout_fd, 1) < 0 || dup2(stderr_fd, 2) < 0 {
        _exit(127);
      }
      execve(program.as_ptr(), argv_ptr.as_ptr(), envp_ptr.as_ptr());
      _exit(127);
    }
  }
  drop(devnull);
  Ok(pid)
}

/// Polls one child without blocking.
fn try_wait(pid: i32) -> io::Result<Option<ExitStatus>> {
  let mut status = 0_i32;
  // SAFETY: `pid` names a direct child this test spawned and has not reaped,
  // and `status` points to one writable `c_int`.
  let rc = unsafe { waitpid(pid, &raw mut status, WNOHANG) };
  match rc {
    0 => Ok(None),
    rc if rc > 0 => Ok(Some(ExitStatus::from_raw(status))),
    _ => Err(io::Error::last_os_error()),
  }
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

/// Wait flag that reports a child state change without blocking.
const WNOHANG: i32 = 1;
/// Unconditional kill signal on the supported Unix targets.
const SIGKILL: i32 = 9;

// Process primitives used by the local spawn wrapper.
//
// SAFETY: every symbol is the platform C library contract; callers pass values
// produced by the matching libc call in this file.
unsafe extern "C" {
  fn fork() -> i32;
  fn dup2(old_fd: i32, new_fd: i32) -> i32;
  fn execve(program: *const c_char, argv: *const *const c_char, envp: *const *const c_char) -> i32;
  fn _exit(code: i32) -> !;
  fn kill(pid: i32, sig: i32) -> i32;
  fn waitpid(pid: i32, status: *mut i32, options: i32) -> i32;
}

/// Resolves one currently free loopback port.
fn free_port() -> u16 {
  let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind an ephemeral port");
  listener.local_addr().expect("ephemeral address").port()
}

/// Builds one run-unique key suffix so reruns never observe stale rows.
fn run_tag() -> String {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .expect("system clock after the epoch")
    .as_nanos();
  format!("{:x}{nanos:x}", process::id())
}

/// Parses one RESP integer.
fn parse_i64(raw: &[u8]) -> io::Result<i64> {
  let text = from_utf8(raw)
    .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "RESP integer is not UTF-8"))?;
  text
    .parse()
    .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid RESP integer"))
}

/// Asserts one `+OK` reply.
fn expect_ok(frame: Frame) {
  assert_eq!(frame.status().as_slice(), b"OK");
}

/// Asserts one error reply starting with `prefix`.
fn expect_error(frame: Frame, prefix: &[u8]) {
  let Frame::Error(raw) = frame else {
    panic!("expected an error reply, got {frame:?}");
  };
  assert!(
    raw.starts_with(prefix),
    "expected error {prefix:?}, got {raw:?}"
  );
}

/// Reads one bulk reply of `key`.
fn get_bulk(client: &mut Client, key: &[u8]) -> Option<Vec<u8>> {
  client.call(&[b"GET", key]).expect("GET reply").bulk()
}

/// Polls `probe` until it holds or the convergence deadline expires.
fn wait_until(mut probe: impl FnMut() -> bool, what: &str) {
  let deadline = Instant::now() + CONVERGE_DEADLINE;
  loop {
    if probe() {
      return;
    }
    assert!(
      Instant::now() < deadline,
      "{what} did not converge within {}s",
      CONVERGE_DEADLINE.as_secs()
    );
    sleep(Duration::from_millis(100));
  }
}

/// Two nodes of one real TiKV cluster must serve one consistent keyspace.
#[test]
#[ignore = "requires a real PD/TiKV cluster and ANYDB_TEST_PD_ENDPOINT"]
fn peer_pair_serves_one_keyspace() {
  let endpoint = env::var("ANYDB_TEST_PD_ENDPOINT").expect(
    "ANYDB_TEST_PD_ENDPOINT must name a real PD 9 endpoint; the suite never falls back to a mock",
  );
  let exe = env!("CARGO_BIN_EXE_anydbd");
  let tag = run_tag();
  let log_dir = env::temp_dir();
  let port_a = free_port();
  let mut port_b = free_port();
  while port_b == port_a {
    port_b = free_port();
  }
  let mut node_a = Daemon::spawn(
    exe,
    &endpoint,
    port_a,
    101,
    log_dir.join(format!("anydbd-ha-a-{tag}.log")),
  );
  let mut a = node_a.wait_ready();
  let mut node_b = Daemon::spawn(
    exe,
    &endpoint,
    port_b,
    102,
    log_dir.join(format!("anydbd-ha-b-{tag}.log")),
  );
  let mut b = node_b.wait_ready();

  // Cross-node visibility and the remote WATCH conflict on the default database.
  let k1 = format!("ha:{tag}:k1");
  let k1b = k1.as_bytes();
  expect_ok(a.call(&[b"SET", k1b, b"one"]).expect("SET"));
  assert_eq!(
    get_bulk(&mut b, k1b).as_deref(),
    Some(b"one".as_slice()),
    "a key written on node A must be visible on node B"
  );
  let watch = format!("ha:{tag}:watch");
  let watchb = watch.as_bytes();
  expect_ok(a.call(&[b"SET", watchb, b"base"]).expect("SET watch"));
  expect_ok(a.call(&[b"WATCH", watchb]).expect("WATCH"));
  expect_ok(a.call(&[b"MULTI"]).expect("MULTI"));
  assert_eq!(
    a.call(&[b"SET", watchb, b"queued"])
      .expect("queue")
      .status()
      .as_slice(),
    b"QUEUED"
  );
  expect_ok(b.call(&[b"SET", watchb, b"remote"]).expect("remote SET"));
  assert_eq!(
    a.call(&[b"EXEC"]).expect("EXEC"),
    Frame::Array(None),
    "a remote write must abort the watching transaction"
  );
  assert_eq!(
    get_bulk(&mut b, watchb).as_deref(),
    Some(b"remote".as_slice())
  );

  // The Lua `server.*` alias calls the same dispatcher as `redis.*`.
  let lua_key = format!("ha:{tag}:lua");
  let lua_keyb = lua_key.as_bytes();
  expect_ok(
    a.call(&[
      b"EVAL",
      b"return server.call('SET', KEYS[1], ARGV[1])",
      b"1",
      lua_keyb,
      b"lua-value",
    ])
    .expect("EVAL server.call"),
  );
  assert_eq!(
    get_bulk(&mut b, lua_keyb).as_deref(),
    Some(b"lua-value".as_slice())
  );
  let sha = a
    .call(&[b"EVAL", b"return server.sha1hex('abc')", b"0"])
    .expect("EVAL server.sha1hex")
    .bulk();
  assert_eq!(
    sha.as_deref(),
    Some(b"a9993e364706816aba3e25717850c26c9cd0d89d".as_slice())
  );

  // Read-only and write-only key patterns plus the all-channel rule converge on
  // the peer at login time.
  let ro_key = format!("ro:{tag}");
  let ro_keyb = ro_key.as_bytes();
  let wo_key = format!("wo:{tag}");
  let wo_keyb = wo_key.as_bytes();
  expect_ok(a.call(&[b"SET", ro_keyb, b"readable"]).expect("SET ro"));
  expect_ok(
    a.call(&[
      b"ACL",
      b"SETUSER",
      ACL_USER.as_bytes(),
      b"reset",
      b"on",
      ACL_PASSWORD_ARG,
      b"%R~ro:*",
      b"%W~wo:*",
      b"+@all",
      b"resetchannels",
      b"&*",
    ])
    .expect("ACL SETUSER"),
  );
  expect_ok(
    b.call(&[b"AUTH", ACL_USER.as_bytes(), ACL_PASSWORD.as_bytes()])
      .expect("AUTH the ACL user on the peer"),
  );
  assert_eq!(
    get_bulk(&mut b, ro_keyb).as_deref(),
    Some(b"readable".as_slice()),
    "%R~ro:* must allow reads on the peer"
  );
  assert_eq!(
    b.call(&[b"LPUSH", wo_keyb, b"write"]).expect("LPUSH").int(),
    1,
    "%W~wo:* must allow writes on the peer"
  );
  expect_error(b.call(&[b"GET", wo_keyb]).expect("GET wo"), b"NOPERM");
  expect_error(
    b.call(&[b"LPUSH", ro_keyb, b"write"]).expect("LPUSH ro"),
    b"NOPERM",
  );
  assert_eq!(
    b.call(&[b"PUBLISH", b"ha-channel", b"payload"])
      .expect("PUBLISH")
      .int(),
    0,
    "&* must allow every channel"
  );
  expect_ok(
    b.call(&[b"AUTH", b"default", b"reset"])
      .expect("AUTH default"),
  );

  // A sparse database far beyond any dense array must stay addressable on both
  // nodes, and a peer FLUSHDB must converge to every node.
  expect_ok(b.call(&[b"SELECT", b"1000000"]).expect("SELECT sparse"));
  let sparse = format!("ha:{tag}:sparse");
  let sparseb = sparse.as_bytes();
  expect_ok(
    b.call(&[b"SET", sparseb, b"sparse-value"])
      .expect("SET sparse"),
  );
  expect_ok(
    a.call(&[b"SELECT", b"1000000"])
      .expect("SELECT sparse on peer"),
  );
  assert_eq!(
    get_bulk(&mut a, sparseb).as_deref(),
    Some(b"sparse-value".as_slice())
  );
  expect_ok(b.call(&[b"FLUSHDB"]).expect("FLUSHDB sparse"));
  wait_until(
    || get_bulk(&mut a, sparseb).is_none(),
    "the peer FLUSHDB of database 1000000",
  );

  // SWAPDB must swap both physical bindings and converge on the peer.
  let swap = format!("ha:{tag}:swap");
  let swapb = swap.as_bytes();
  expect_ok(a.call(&[b"SELECT", b"1000001"]).expect("SELECT swap a"));
  expect_ok(a.call(&[b"SET", swapb, b"one"]).expect("SET swap a"));
  expect_ok(a.call(&[b"SELECT", b"1000002"]).expect("SELECT swap b"));
  expect_ok(a.call(&[b"SET", swapb, b"two"]).expect("SET swap b"));
  expect_ok(
    b.call(&[b"SELECT", b"1000001"])
      .expect("SELECT swap a peer"),
  );
  assert_eq!(get_bulk(&mut b, swapb).as_deref(), Some(b"one".as_slice()));
  expect_ok(
    b.call(&[b"SELECT", b"1000002"])
      .expect("SELECT swap b peer"),
  );
  assert_eq!(get_bulk(&mut b, swapb).as_deref(), Some(b"two".as_slice()));
  expect_ok(
    a.call(&[b"SWAPDB", b"1000001", b"1000002"])
      .expect("SWAPDB"),
  );
  assert_eq!(
    get_bulk(&mut a, swapb).as_deref(),
    Some(b"one".as_slice()),
    "SWAPDB must swap the local logical databases"
  );
  wait_until(
    || get_bulk(&mut b, swapb).as_deref() == Some(b"one".as_slice()),
    "the peer SWAPDB of databases 1000001 and 1000002",
  );

  // A hard stop of one node must leave the other serving the same keyspace.
  node_a.kill();
  expect_ok(b.call(&[b"SELECT", b"0"]).expect("SELECT default"));
  expect_ok(
    b.call(&[b"SET", k1b, b"after-kill"])
      .expect("SET after kill"),
  );
  assert_eq!(
    get_bulk(&mut b, k1b).as_deref(),
    Some(b"after-kill".as_slice())
  );

  // A parked connection must keep its selected database and answer after the
  // idle window; the parked slot itself never exceeds the 112-byte budget.
  assert!(size_of::<ValkeyIdle>() <= 112);
  let mut idle = Client::dial(port_b).expect("dial the surviving node");
  expect_ok(idle.call(&[b"SELECT", b"5"]).expect("SELECT idle"));
  let idle_key = format!("ha:{tag}:idle");
  let idle_keyb = idle_key.as_bytes();
  expect_ok(idle.call(&[b"SET", idle_keyb, b"idle"]).expect("SET idle"));
  sleep(IDLE_PAUSE);
  assert_eq!(
    idle
      .call(&[b"PING"])
      .expect("PING after idle")
      .status()
      .as_slice(),
    b"PONG"
  );
  assert_eq!(
    get_bulk(&mut idle, idle_keyb).as_deref(),
    Some(b"idle".as_slice()),
    "an idle connection must resume with its selected database"
  );
}
