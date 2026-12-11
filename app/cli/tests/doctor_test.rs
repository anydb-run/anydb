//! Doctor failure propagation against fake PD and PostgreSQL endpoints.

use std::{io, net::Ipv4Addr};

use anydb_cli::{
  cfg::{CliFileCfg, Target},
  cli::{build_cfg, configure_cmd},
  command::doctor,
};
use clap_args::clap::{ArgMatches, Command};
use hio::{
  buf::{AsyncReadRent, WriteRentExt},
  tcp::{TcpListener, TcpStream, listen},
};

/// Header terminator of one fake HTTP request.
const HEAD_END: &[u8] = b"\r\n\r\n";
/// A healthy PD version reply.
const VERSION_BODY: &str = r#"{"version":"8.5.0"}"#;
/// A healthy keyspace reply.
const KEYSPACE_BODY: &str =
  r#"{"keyspace":{"id":1,"name":"anydb","state":"ENABLED","created_at":0,"state_changed_at":0}}"#;
/// Marker that makes the fake PD answer every keyspace lookup with 404.
const KEYSPACE_MISSING: &str = "__missing__";
/// A healthy region count reply.
const REGION_BODY: &str = r#"{"count":5}"#;

/// One response per PD endpoint the doctor reads.
struct PdReply {
  /// Body of `/pd/api/v1/version`.
  version: &'static str,
  /// Body of `/pd/api/v2/keyspaces/{name}`.
  keyspace: &'static str,
  /// Body of `/pd/api/v1/regions`.
  region: &'static str,
  /// Body of `/pd/api/v1/stores`.
  stores: &'static str,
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

async fn reply(stream: &mut TcpStream, status: u16, body: &str) -> io::Result<()> {
  let reason = match status {
    404 => "Not Found",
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

async fn pd_server(listener: TcpListener, reply_body: PdReply) -> io::Result<()> {
  for _ in 0..5 {
    let (mut stream, _peer) = listener.accept().await?;
    let request = read_request(&mut stream).await?;
    let path = request.split(' ').nth(1).unwrap_or_default();
    let (status, body) = if path.starts_with("/pd/api/v1/version") {
      (200, reply_body.version)
    } else if path.starts_with("/pd/api/v2/keyspaces") {
      if reply_body.keyspace == KEYSPACE_MISSING {
        (404, "")
      } else {
        (200, reply_body.keyspace)
      }
    } else if path.starts_with("/pd/api/v1/regions") {
      (200, reply_body.region)
    } else if path.starts_with("/pd/api/v1/stores") {
      (200, reply_body.stores)
    } else {
      (200, "")
    };
    reply(&mut stream, status, body).await?;
  }
  Ok(())
}

async fn pg_server(listener: TcpListener) -> io::Result<()> {
  let (mut stream, _peer) = listener.accept().await?;
  let (read, _rented) = stream.read(vec![0_u8; 8]).await;
  read?;
  let (written, _) = stream.write_all(vec![b'N']).await;
  written?;
  Ok(())
}

async fn run_doctor(reply_body: PdReply, sslmode: &str) -> io::Result<(String, String)> {
  let pd = listen((Ipv4Addr::LOCALHOST, 0))?;
  let pd_port = pd.local_addr()?.port();
  let pg = listen((Ipv4Addr::LOCALHOST, 0))?;
  let pg_port = pg.local_addr()?.port();
  let pd_task = hio::spawn_local(pd_server(pd, reply_body));
  let pg_task = hio::spawn_local(pg_server(pg));

  let port_text = pg_port.to_string();
  let pd_text = format!("http://127.0.0.1:{pd_port}");
  let matches = parse_match(&[
    "--host",
    "127.0.0.1",
    "--port",
    &port_text,
    "--pd",
    &pd_text,
    "--sslmode",
    sslmode,
    "doctor",
  ]);
  let cfg = build_cfg(&matches, CliFileCfg::default()).expect("resolve config");
  let target = Target::from_cfg(&cfg);
  let mut out = Vec::new();
  let result = doctor::run(&cfg, &target, &mut out).await;
  pd_task.await.expect("join PD server")?;
  pg_task.await.expect("join PG probe")?;
  let text =
    String::from_utf8(out).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
  match result {
    Ok(()) => Ok((String::new(), text)),
    Err(error) => Ok((error.to_string(), text)),
  }
}

#[hio::test]
async fn missing_keyspace_fails_the_doctor() -> io::Result<()> {
  let reply_body = PdReply {
    version: VERSION_BODY,
    keyspace: KEYSPACE_MISSING,
    region: REGION_BODY,
    stores: r#"{"stores":[]}"#,
  };
  let (error, text) = run_doctor(reply_body, "disable").await?;
  assert!(error.contains("is missing"), "{error}");
  assert!(text.contains("missing"), "unexpected output: {text}");
  Ok(())
}

#[hio::test]
async fn offline_store_fails_the_doctor() -> io::Result<()> {
  let reply_body = PdReply {
    version: VERSION_BODY,
    keyspace: KEYSPACE_BODY,
    region: REGION_BODY,
    stores: r#"{"stores":[{"store":{"id":1,"state_name":"Offline"},"status":{"slow_score":0,"region_count":3}}]}"#,
  };
  let (error, text) = run_doctor(reply_body, "disable").await?;
  assert!(error.contains("unhealthy store"), "{error}");
  assert!(text.contains("Offline"), "unexpected output: {text}");
  Ok(())
}

#[hio::test]
async fn overloaded_store_fails_the_doctor() -> io::Result<()> {
  let reply_body = PdReply {
    version: VERSION_BODY,
    keyspace: KEYSPACE_BODY,
    region: REGION_BODY,
    stores: r#"{"stores":[{"store":{"id":2,"state_name":"Up"},"status":{"slow_score":5,"region_count":7}}]}"#,
  };
  let (error, text) = run_doctor(reply_body, "disable").await?;
  assert!(error.contains("unhealthy store"), "{error}");
  assert!(text.contains("slow_score=5"), "unexpected output: {text}");
  Ok(())
}

#[hio::test]
async fn missing_region_count_fails_the_doctor() -> io::Result<()> {
  let reply_body = PdReply {
    version: VERSION_BODY,
    keyspace: KEYSPACE_BODY,
    region: "{}",
    stores: r#"{"stores":[]}"#,
  };
  let (error, text) = run_doctor(reply_body, "disable").await?;
  assert!(error.contains("region count is missing"), "{error}");
  assert!(text.contains("region"), "unexpected output: {text}");
  Ok(())
}

#[hio::test]
async fn missing_version_fails_the_doctor() -> io::Result<()> {
  let reply_body = PdReply {
    version: "{}",
    keyspace: KEYSPACE_BODY,
    region: REGION_BODY,
    stores: r#"{"stores":[]}"#,
  };
  let (error, text) = run_doctor(reply_body, "disable").await?;
  assert!(error.contains("missing `version`"), "{error}");
  assert!(text.contains("pd"), "unexpected output: {text}");
  Ok(())
}

#[hio::test]
async fn store_without_an_id_fails_the_doctor() -> io::Result<()> {
  let reply_body = PdReply {
    version: VERSION_BODY,
    keyspace: KEYSPACE_BODY,
    region: REGION_BODY,
    stores: r#"{"stores":[{"store":{"state_name":"Up"},"status":{"slow_score":0,"region_count":1}}]}"#,
  };
  let (error, text) = run_doctor(reply_body, "disable").await?;
  assert!(error.contains("missing `id`"), "{error}");
  assert!(text.contains("store"), "unexpected output: {text}");
  Ok(())
}

#[hio::test]
async fn required_tls_declined_by_postgres_fails_the_doctor() -> io::Result<()> {
  let reply_body = PdReply {
    version: VERSION_BODY,
    keyspace: KEYSPACE_BODY,
    region: REGION_BODY,
    stores: r#"{"stores":[]}"#,
  };
  let (error, text) = run_doctor(reply_body, "require").await?;
  assert!(error.contains("declined"), "{error}");
  assert!(text.contains("TLS declined"), "unexpected output: {text}");
  Ok(())
}
