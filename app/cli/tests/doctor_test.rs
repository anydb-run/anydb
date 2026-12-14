//! Doctor multi-engine keyspace discovery against fake PD and PostgreSQL endpoints.

use core::{cell::Cell, time::Duration};
use std::{io, net::Ipv4Addr, rc::Rc};

use anydb_cli::{
  cfg::{CliFileCfg, Target},
  cli::{build_cfg, configure_cmd},
  command::doctor,
};
use clap_args::clap::{ArgMatches, Command};
use hio::{
  buf::{AsyncReadRent, WriteRentExt},
  tcp::{TcpListener, TcpStream, listen},
  time::timeout,
};

/// Header terminator of one fake HTTP request.
const HEAD_END: &[u8] = b"\r\n\r\n";
/// A healthy PD version reply.
const VERSION_BODY: &str = r#"{"version":"8.5.0"}"#;
/// A healthy region count reply.
const REGION_BODY: &str = r#"{"count":5}"#;
/// A healthy store list reply.
const STORE_BODY: &str = r#"{"stores":[]}"#;
/// Control-plane keyspace of the default `anydb` prefix.
const SYS: &str = "anydb_sys";
/// PostgreSQL engine keyspace of the default `anydb` prefix.
const PG: &str = "anydb_pg";
/// Valkey engine keyspace of the default `anydb` prefix.
const VALKEY: &str = "anydb_valkey";
/// Idle interval after which a fake listener rechecks its stop flag.
const POLL: Duration = Duration::from_millis(20);

/// One keyspace served by the fake PD.
#[derive(Clone, Copy)]
struct FakeKs {
  /// Keyspace name.
  name: &'static str,
  /// Lifecycle state in upper case.
  state: &'static str,
}

fn ks(name: &'static str, state: &'static str) -> FakeKs {
  FakeKs { name, state }
}

/// One response per PD endpoint the doctor reads.
struct PdReply {
  /// Body of `/pd/api/v1/version`.
  version: &'static str,
  /// Keyspaces served by the listing and lookup endpoints.
  keyspace_li: Vec<FakeKs>,
  /// Body of `/pd/api/v1/regions`.
  region: &'static str,
  /// Body of `/pd/api/v1/stores`.
  store_body: &'static str,
  /// Status of the keyspace listing endpoint.
  list_status: u16,
}

impl PdReply {
  /// A fully healthy reply serving the given keyspaces.
  fn healthy(keyspace_li: Vec<FakeKs>) -> Self {
    Self {
      version: VERSION_BODY,
      keyspace_li,
      region: REGION_BODY,
      store_body: STORE_BODY,
      list_status: 200,
    }
  }
}

/// One doctor run result.
struct Outcome {
  /// Failure rendered by the command, empty on success.
  error: String,
  /// Printable result set.
  text: String,
  /// Whether the fake PostgreSQL listener accepted a connection.
  pg_probed: bool,
}

/// Clears the CLI's thread-local HTTP client before the test thread exits.
///
/// The pooled client owns the runtime driver, so letting it drop after the
/// runtime thread locals are destroyed aborts the process at thread exit.
struct ClearClient;

impl Drop for ClearClient {
  fn drop(&mut self) {
    hio_req::clear_default_client();
  }
}

fn parse_match(arg_li: &[&str]) -> ArgMatches {
  let mut full = vec!["anydb"];
  full.extend_from_slice(arg_li);
  configure_cmd(Command::new("anydb"))
    .try_get_matches_from(full)
    .expect("arguments parse")
}

async fn read_request(stream: &mut TcpStream) -> io::Result<String> {
  let mut buf = vec![0_u8; 4 * 1024];
  let mut acc = Vec::new();
  loop {
    let (read, rented) = stream.read(buf).await;
    buf = rented;
    let cnt = read?;
    if cnt == 0 {
      break;
    }
    acc.extend_from_slice(&buf[..cnt]);
    if acc.windows(HEAD_END.len()).any(|window| window == HEAD_END) {
      break;
    }
  }
  String::from_utf8(acc).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

async fn write_reply(stream: &mut TcpStream, status: u16, body: &str) -> io::Result<()> {
  let reason = match status {
    404 => "Not Found",
    500 => "Internal Server Error",
    _ => "OK",
  };
  let head = format!(
    "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
    body.len()
  );
  let mut raw = head.into_bytes();
  raw.extend_from_slice(body.as_bytes());
  let (written, _) = stream.write_all(raw).await;
  written?;
  Ok(())
}

fn lookup_body(ks: &FakeKs, id: u64) -> String {
  format!(
    r#"{{"id":{id},"name":"{}","state":"{}"}}"#,
    ks.name, ks.state
  )
}

fn list_body(keyspace_li: &[FakeKs]) -> String {
  let mut out = String::from(r#"{"keyspaces":["#);
  for (idx, ks) in keyspace_li.iter().enumerate() {
    if idx > 0 {
      out.push(',');
    }
    out.push_str(&lookup_body(ks, idx as u64 + 1));
  }
  out.push_str("]}");
  out
}

fn respond(path: &str, reply: &PdReply, list: &str) -> (u16, String) {
  if path.starts_with("/pd/api/v1/version") {
    (200, String::from(reply.version))
  } else if path.starts_with("/pd/api/v1/regions") {
    (200, String::from(reply.region))
  } else if path.starts_with("/pd/api/v1/stores") {
    (200, String::from(reply.store_body))
  } else if let Some(rest) = path.strip_prefix("/pd/api/v2/keyspaces") {
    if rest.is_empty() || rest.starts_with('?') {
      if reply.list_status == 200 {
        (200, String::from(list))
      } else {
        (reply.list_status, String::new())
      }
    } else {
      let name = rest.trim_start_matches('/');
      match reply
        .keyspace_li
        .iter()
        .enumerate()
        .find(|(_, ks)| ks.name == name)
      {
        Some((idx, ks)) => (200, lookup_body(ks, idx as u64 + 1)),
        None => (404, String::new()),
      }
    }
  } else {
    (200, String::new())
  }
}

async fn pd_server(listener: TcpListener, reply: PdReply, stop: Rc<Cell<bool>>) -> io::Result<()> {
  let list = list_body(&reply.keyspace_li);
  while !stop.get() {
    let accepted = timeout(POLL, listener.accept()).await;
    let (mut stream, _peer) = match accepted {
      Ok(Ok(pair)) => pair,
      Ok(Err(error)) => return Err(error.into()),
      Err(_) => continue,
    };
    let request = read_request(&mut stream).await?;
    let path = request.split(' ').nth(1).unwrap_or_default();
    let (status, body) = respond(path, &reply, &list);
    write_reply(&mut stream, status, &body).await?;
  }
  Ok(())
}

/// Serves PostgreSQL SSL probes and records that one happened.
async fn pg_server(
  listener: TcpListener,
  probed: Rc<Cell<bool>>,
  stop: Rc<Cell<bool>>,
) -> io::Result<()> {
  while !stop.get() {
    let accepted = timeout(POLL, listener.accept()).await;
    let (mut stream, _peer) = match accepted {
      Ok(Ok(pair)) => pair,
      Ok(Err(error)) => return Err(error.into()),
      Err(_) => continue,
    };
    probed.set(true);
    let (read, _rented) = stream.read(vec![0_u8; 8]).await;
    read?;
    let (written, _) = stream.write_all(vec![b'N']).await;
    written?;
  }
  Ok(())
}

async fn run_doctor(reply: PdReply, sslmode: &str, engine_li: &[&str]) -> io::Result<Outcome> {
  let _clear = ClearClient;
  let pd = listen((Ipv4Addr::LOCALHOST, 0))?;
  let pd_port = pd.local_addr()?.port();
  let pg = listen((Ipv4Addr::LOCALHOST, 0))?;
  let pg_port = pg.local_addr()?.port();
  let stop = Rc::new(Cell::new(false));
  let probed = Rc::new(Cell::new(false));
  let pd_task = hio::spawn_local(pd_server(pd, reply, Rc::clone(&stop)));
  let pg_task = hio::spawn_local(pg_server(pg, Rc::clone(&probed), Rc::clone(&stop)));

  let port_text = pg_port.to_string();
  let pd_text = format!("http://127.0.0.1:{pd_port}");
  let mut arg_li = vec![
    "--host",
    "127.0.0.1",
    "--port",
    &port_text,
    "--pd",
    &pd_text,
    "--sslmode",
    sslmode,
    "doctor",
  ];
  for engine in engine_li {
    arg_li.push("--engine");
    arg_li.push(*engine);
  }
  let matches = parse_match(&arg_li);
  let cfg = build_cfg(&matches, CliFileCfg::default()).expect("resolve config");
  let target = Target::from_cfg(&cfg);
  let (_, sub) = matches.subcommand().expect("doctor subcommand");
  let mut out = Vec::new();
  let result = doctor::run(sub, &cfg, &target, &mut out).await;
  stop.set(true);
  pd_task.await.expect("join PD server")?;
  pg_task.await.expect("join PG server")?;
  let text =
    String::from_utf8(out).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
  let error = match result {
    Ok(()) => String::new(),
    Err(error) => error.to_string(),
  };
  Ok(Outcome {
    error,
    text,
    pg_probed: probed.get(),
  })
}

#[hio::test]
async fn missing_keyspace_fails_the_doctor() -> io::Result<()> {
  let outcome = run_doctor(PdReply::healthy(Vec::new()), "disable", &[]).await?;
  assert!(outcome.error.contains("is missing"), "{}", outcome.error);
  assert!(
    outcome.text.contains("missing"),
    "unexpected output: {}",
    outcome.text
  );
  Ok(())
}

#[hio::test]
async fn offline_store_fails_the_doctor() -> io::Result<()> {
  let reply = PdReply {
    store_body: r#"{"stores":[{"store":{"id":1,"state_name":"Offline"},"status":{"slow_score":0,"region_count":3}}]}"#,
    ..PdReply::healthy(vec![ks(SYS, "ENABLED"), ks(PG, "ENABLED")])
  };
  let outcome = run_doctor(reply, "disable", &[]).await?;
  assert!(
    outcome.error.contains("unhealthy store"),
    "{}",
    outcome.error
  );
  assert!(
    outcome.text.contains("Offline"),
    "unexpected output: {}",
    outcome.text
  );
  Ok(())
}

#[hio::test]
async fn overloaded_store_fails_the_doctor() -> io::Result<()> {
  let reply = PdReply {
    store_body: r#"{"stores":[{"store":{"id":2,"state_name":"Up"},"status":{"slow_score":5,"region_count":7}}]}"#,
    ..PdReply::healthy(vec![ks(SYS, "ENABLED"), ks(PG, "ENABLED")])
  };
  let outcome = run_doctor(reply, "disable", &[]).await?;
  assert!(
    outcome.error.contains("unhealthy store"),
    "{}",
    outcome.error
  );
  assert!(
    outcome.text.contains("slow_score=5"),
    "unexpected output: {}",
    outcome.text
  );
  Ok(())
}

#[hio::test]
async fn missing_region_count_fails_the_doctor() -> io::Result<()> {
  let reply = PdReply {
    region: "{}",
    ..PdReply::healthy(vec![ks(SYS, "ENABLED"), ks(PG, "ENABLED")])
  };
  let outcome = run_doctor(reply, "disable", &[]).await?;
  assert!(
    outcome.error.contains("region count is missing"),
    "{}",
    outcome.error
  );
  assert!(
    outcome.text.contains("region"),
    "unexpected output: {}",
    outcome.text
  );
  Ok(())
}

#[hio::test]
async fn missing_version_fails_the_doctor() -> io::Result<()> {
  let reply = PdReply {
    version: "{}",
    ..PdReply::healthy(vec![ks(SYS, "ENABLED"), ks(PG, "ENABLED")])
  };
  let outcome = run_doctor(reply, "disable", &[]).await?;
  assert!(
    outcome.error.contains("missing `version`"),
    "{}",
    outcome.error
  );
  assert!(
    outcome.text.contains("pd"),
    "unexpected output: {}",
    outcome.text
  );
  Ok(())
}

#[hio::test]
async fn store_without_an_id_fails_the_doctor() -> io::Result<()> {
  let reply = PdReply {
    store_body: r#"{"stores":[{"store":{"state_name":"Up"},"status":{"slow_score":0,"region_count":1}}]}"#,
    ..PdReply::healthy(vec![ks(SYS, "ENABLED"), ks(PG, "ENABLED")])
  };
  let outcome = run_doctor(reply, "disable", &[]).await?;
  assert!(outcome.error.contains("missing `id`"), "{}", outcome.error);
  assert!(
    outcome.text.contains("store"),
    "unexpected output: {}",
    outcome.text
  );
  Ok(())
}

#[hio::test]
async fn required_tls_declined_by_postgres_fails_the_doctor() -> io::Result<()> {
  let outcome = run_doctor(
    PdReply::healthy(vec![ks(SYS, "ENABLED"), ks(PG, "ENABLED")]),
    "require",
    &[],
  )
  .await?;
  assert!(outcome.error.contains("declined"), "{}", outcome.error);
  assert!(
    outcome.text.contains("TLS declined"),
    "unexpected output: {}",
    outcome.text
  );
  Ok(())
}

#[hio::test]
async fn single_pg_cluster_passes() -> io::Result<()> {
  let outcome = run_doctor(
    PdReply::healthy(vec![ks(SYS, "ENABLED"), ks(PG, "ENABLED")]),
    "disable",
    &["pg"],
  )
  .await?;
  assert!(outcome.error.is_empty(), "{}", outcome.error);
  assert!(
    outcome.text.contains("keyspace pg"),
    "unexpected output: {}",
    outcome.text
  );
  assert!(outcome.pg_probed, "PostgreSQL was not probed");
  Ok(())
}

#[hio::test]
async fn auto_single_pg_cluster_passes() -> io::Result<()> {
  let outcome = run_doctor(
    PdReply::healthy(vec![ks(SYS, "ENABLED"), ks(PG, "ENABLED")]),
    "disable",
    &[],
  )
  .await?;
  assert!(outcome.error.is_empty(), "{}", outcome.error);
  assert!(outcome.pg_probed, "PostgreSQL was not probed");
  Ok(())
}

#[hio::test]
async fn single_valkey_cluster_passes_without_pg_probe() -> io::Result<()> {
  let outcome = run_doctor(
    PdReply::healthy(vec![ks(SYS, "ENABLED"), ks(VALKEY, "ENABLED")]),
    "disable",
    &[],
  )
  .await?;
  assert!(outcome.error.is_empty(), "{}", outcome.error);
  assert!(!outcome.pg_probed, "Valkey mode probed PostgreSQL");
  assert!(
    !outcome.text.contains("postgres"),
    "unexpected PostgreSQL row: {}",
    outcome.text
  );
  assert!(
    !outcome.text.contains("keyspace pg"),
    "unexpected PostgreSQL keyspace row: {}",
    outcome.text
  );
  Ok(())
}

#[hio::test]
async fn explicit_single_valkey_skips_pg_probe() -> io::Result<()> {
  let outcome = run_doctor(
    PdReply::healthy(vec![ks(SYS, "ENABLED"), ks(VALKEY, "ENABLED")]),
    "disable",
    &["valkey"],
  )
  .await?;
  assert!(outcome.error.is_empty(), "{}", outcome.error);
  assert!(!outcome.pg_probed, "Valkey mode probed PostgreSQL");
  assert!(
    !outcome.text.contains("postgres"),
    "unexpected PostgreSQL row: {}",
    outcome.text
  );
  Ok(())
}

#[hio::test]
async fn coexisting_cluster_passes() -> io::Result<()> {
  let outcome = run_doctor(
    PdReply::healthy(vec![
      ks(SYS, "ENABLED"),
      ks(PG, "ENABLED"),
      ks(VALKEY, "ENABLED"),
    ]),
    "disable",
    &[],
  )
  .await?;
  assert!(outcome.error.is_empty(), "{}", outcome.error);
  assert!(outcome.pg_probed, "PostgreSQL was not probed");
  assert!(
    outcome.text.contains("keyspace valkey"),
    "unexpected output: {}",
    outcome.text
  );
  Ok(())
}

#[hio::test]
async fn archived_valkey_fails_the_doctor() -> io::Result<()> {
  let outcome = run_doctor(
    PdReply::healthy(vec![
      ks(SYS, "ENABLED"),
      ks(PG, "ENABLED"),
      ks(VALKEY, "ARCHIVED"),
    ]),
    "disable",
    &[],
  )
  .await?;
  assert!(outcome.error.contains("not ENABLED"), "{}", outcome.error);
  assert!(
    outcome.text.contains("ARCHIVED"),
    "unexpected output: {}",
    outcome.text
  );
  Ok(())
}

#[hio::test]
async fn tombstone_valkey_fails_the_doctor() -> io::Result<()> {
  let outcome = run_doctor(
    PdReply::healthy(vec![
      ks(SYS, "ENABLED"),
      ks(PG, "ENABLED"),
      ks(VALKEY, "TOMBSTONE"),
    ]),
    "disable",
    &[],
  )
  .await?;
  assert!(outcome.error.contains("not ENABLED"), "{}", outcome.error);
  assert!(
    outcome.text.contains("TOMBSTONE"),
    "unexpected output: {}",
    outcome.text
  );
  Ok(())
}

#[hio::test]
async fn explicit_comma_engine_li_passes() -> io::Result<()> {
  let outcome = run_doctor(
    PdReply::healthy(vec![
      ks(SYS, "ENABLED"),
      ks(PG, "ENABLED"),
      ks(VALKEY, "ENABLED"),
    ]),
    "disable",
    &["pg,valkey"],
  )
  .await?;
  assert!(outcome.error.is_empty(), "{}", outcome.error);
  assert!(outcome.pg_probed, "PostgreSQL was not probed");
  Ok(())
}

#[hio::test]
async fn explicit_repeated_engine_li_passes() -> io::Result<()> {
  let outcome = run_doctor(
    PdReply::healthy(vec![
      ks(SYS, "ENABLED"),
      ks(PG, "ENABLED"),
      ks(VALKEY, "ENABLED"),
    ]),
    "disable",
    &["pg", "valkey"],
  )
  .await?;
  assert!(outcome.error.is_empty(), "{}", outcome.error);
  assert!(outcome.pg_probed, "PostgreSQL was not probed");
  Ok(())
}

#[hio::test]
async fn explicit_missing_engine_fails_the_doctor() -> io::Result<()> {
  let outcome = run_doctor(
    PdReply::healthy(vec![ks(SYS, "ENABLED"), ks(PG, "ENABLED")]),
    "disable",
    &["pg,valkey"],
  )
  .await?;
  assert!(outcome.error.contains("valkey"), "{}", outcome.error);
  assert!(outcome.error.contains("is missing"), "{}", outcome.error);
  assert!(
    outcome.text.contains("keyspace valkey"),
    "unexpected output: {}",
    outcome.text
  );
  Ok(())
}

#[hio::test]
async fn unknown_engine_is_rejected() -> io::Result<()> {
  let outcome = run_doctor(
    PdReply::healthy(vec![ks(SYS, "ENABLED")]),
    "disable",
    &["bogus"],
  )
  .await?;
  assert!(
    outcome.error.contains("unknown engine"),
    "{}",
    outcome.error
  );
  assert!(!outcome.pg_probed, "invalid engine triggered a probe");
  Ok(())
}

#[hio::test]
async fn no_engine_keyspace_fails_the_doctor() -> io::Result<()> {
  let outcome = run_doctor(PdReply::healthy(vec![ks(SYS, "ENABLED")]), "disable", &[]).await?;
  assert!(
    outcome.error.contains("no engine keyspace"),
    "{}",
    outcome.error
  );
  assert!(!outcome.pg_probed, "missing engine probe ran");
  Ok(())
}

#[hio::test]
async fn disabled_sys_fails_the_doctor() -> io::Result<()> {
  let outcome = run_doctor(
    PdReply::healthy(vec![ks(SYS, "DISABLED"), ks(PG, "ENABLED")]),
    "disable",
    &[],
  )
  .await?;
  assert!(outcome.error.contains("not ENABLED"), "{}", outcome.error);
  assert!(
    outcome.text.contains("DISABLED"),
    "unexpected output: {}",
    outcome.text
  );
  Ok(())
}

#[hio::test]
async fn pd_list_failure_fails_the_doctor() -> io::Result<()> {
  let reply = PdReply {
    list_status: 500,
    ..PdReply::healthy(Vec::new())
  };
  let outcome = run_doctor(reply, "disable", &[]).await?;
  assert!(outcome.error.contains("HTTP 500"), "{}", outcome.error);
  assert!(!outcome.pg_probed, "PD failure triggered a probe");
  Ok(())
}
