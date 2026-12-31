//! Doctor multi-engine reachability probes against fake PostgreSQL endpoints.

use core::{cell::Cell, time::Duration};
use std::{io, net::Ipv4Addr, rc::Rc};

use anydb_cli::{
  cfg::{CliFileCfg, Target},
  cli::{build_cfg, configure_cmd},
  command::doctor,
  error::Error,
};
use clap_args::clap::{ArgMatches, Command};
use hio::tcp::{TcpListener, listen};
use hio_buf::WriteRentExt;
use hio_exec::timeout;
use hio_trait::AsyncReadRent;

/// Idle interval after which a fake listener rechecks its stop flag.
const POLL: Duration = Duration::from_millis(20);

/// One doctor run result.
struct Outcome {
  /// Failure rendered by the command, empty on success.
  error: String,
  /// Printable result set.
  text: String,
  /// Whether the fake PostgreSQL listener accepted a connection.
  pg_probed: bool,
}

fn parse_match(arg_li: &[&str]) -> ArgMatches {
  let mut full = vec!["anydb"];
  full.extend_from_slice(arg_li);
  configure_cmd(Command::new("anydb"))
    .try_get_matches_from(full)
    .expect("arguments parse")
}

/// Serves PostgreSQL SSL probes or Valkey RESP `PING` probes and records that one happened.
async fn probe_server(
  listener: TcpListener,
  reply_bytes: Vec<u8>,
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
    let (read, _rented) = stream.read(vec![0_u8; 64]).await;
    read?;
    let (written, _) = stream.write_all(reply_bytes.clone()).await;
    written?;
  }
  Ok(())
}

async fn run_doctor_with_reply(
  reply_bytes: &[u8],
  sslmode: &str,
  engine_li: &[&str],
) -> io::Result<Outcome> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
  let port = listener.local_addr()?.port();
  let stop = Rc::new(Cell::new(false));
  let probed = Rc::new(Cell::new(false));
  let task = hio::spawn_local(probe_server(
    listener,
    reply_bytes.to_vec(),
    Rc::clone(&probed),
    Rc::clone(&stop),
  ));

  let port_text = port.to_string();
  let mut arg_li = vec![
    "--host",
    "127.0.0.1",
    "--port",
    &port_text,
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
  task.await.expect("join probe server")?;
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

async fn run_doctor(accept_ssl: bool, sslmode: &str, engine_li: &[&str]) -> io::Result<Outcome> {
  let reply = if accept_ssl { *b"S" } else { *b"N" };
  run_doctor_with_reply(&reply, sslmode, engine_li).await
}

#[hio::test]
async fn required_tls_accepted_by_postgres_passes() -> io::Result<()> {
  let outcome = run_doctor(true, "require", &[]).await?;
  assert!(outcome.error.is_empty(), "{}", outcome.error);
  assert!(outcome.pg_probed, "PostgreSQL was not probed");
  assert!(
    outcome.text.contains("TLS accepted"),
    "unexpected output: {}",
    outcome.text
  );
  Ok(())
}

#[hio::test]
async fn required_tls_declined_by_postgres_fails_the_doctor() -> io::Result<()> {
  let outcome = run_doctor(false, "require", &[]).await?;
  assert!(outcome.error.contains("declined"), "{}", outcome.error);
  assert!(outcome.pg_probed, "PostgreSQL was not probed");
  assert!(
    outcome.text.contains("TLS declined"),
    "unexpected output: {}",
    outcome.text
  );
  Ok(())
}

#[hio::test]
async fn default_probe_checks_pg_with_disable_sslmode() -> io::Result<()> {
  let outcome = run_doctor(false, "disable", &[]).await?;
  assert!(outcome.error.is_empty(), "{}", outcome.error);
  assert!(outcome.pg_probed, "PostgreSQL was not probed");
  assert!(
    outcome.text.contains("engine pg"),
    "unexpected output: {}",
    outcome.text
  );
  Ok(())
}

#[hio::test]
async fn explicit_single_valkey_probes_ping_and_skips_pg_probe() -> io::Result<()> {
  let outcome = run_doctor_with_reply(b"+PONG\r\n", "disable", &["valkey"]).await?;
  assert!(outcome.error.is_empty(), "{}", outcome.error);
  assert!(outcome.pg_probed, "Valkey was not probed");
  assert!(
    !outcome.text.contains("postgres"),
    "unexpected PostgreSQL row: {}",
    outcome.text
  );
  assert!(
    outcome.text.contains("engine valkey") && outcome.text.contains("PONG"),
    "unexpected output: {}",
    outcome.text
  );
  Ok(())
}

#[hio::test]
async fn valkey_unexpected_reply_fails_doctor() -> io::Result<()> {
  let outcome = run_doctor_with_reply(b"-ERR nope\r\n", "disable", &["valkey"]).await?;
  assert!(
    outcome.error.contains("valkey probe failed"),
    "{}",
    outcome.error
  );
  assert!(
    outcome.text.contains("engine valkey") && outcome.text.contains("error"),
    "unexpected output: {}",
    outcome.text
  );
  Ok(())
}

#[hio::test]
async fn explicit_comma_engine_li_runs_each_probe() -> io::Result<()> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
  let port = listener.local_addr()?.port();
  let stop = Rc::new(Cell::new(false));
  let hit_cnt = Rc::new(Cell::new(0_usize));
  let task = hio::spawn_local({
    let stop = Rc::clone(&stop);
    let hit_cnt = Rc::clone(&hit_cnt);
    async move {
      while !stop.get() {
        let Ok(Ok((mut stream, _))) = timeout(POLL, listener.accept()).await else {
          continue;
        };
        hit_cnt.set(hit_cnt.get() + 1);
        let (read, buf) = stream.read(vec![0_u8; 64]).await;
        let n = read?;
        let reply: &[u8] = if buf[..n].starts_with(b"*1\r\n$4\r\nPING\r\n") {
          b"+PONG\r\n"
        } else {
          b"N"
        };
        let (written, _) = stream.write_all(reply.to_vec()).await;
        written?;
      }
      io::Result::Ok(())
    }
  });
  let port_text = port.to_string();
  let matches = parse_match(&[
    "--host",
    "127.0.0.1",
    "--port",
    &port_text,
    "--sslmode",
    "disable",
    "doctor",
    "--engine",
    "pg,valkey",
  ]);
  let cfg = build_cfg(&matches, CliFileCfg::default()).expect("resolve config");
  let target = Target::from_cfg(&cfg);
  let (_, sub) = matches.subcommand().expect("doctor subcommand");
  let mut out = Vec::new();
  let result = doctor::run(sub, &cfg, &target, &mut out).await;
  stop.set(true);
  task.await.expect("join dual server")?;
  assert!(result.is_ok(), "{result:?}");
  assert_eq!(hit_cnt.get(), 2, "expected both PG and Valkey probes");
  let text =
    String::from_utf8(out).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
  assert!(
    text.contains("engine valkey") && text.contains("PONG"),
    "{text}"
  );
  assert!(text.contains("postgres"), "{text}");
  Ok(())
}

#[hio::test]
async fn explicit_repeated_engine_li_reports_unsupported_for_mariadb_and_oracle() -> io::Result<()>
{
  let outcome = run_doctor(false, "disable", &["mariadb", "oracle"]).await?;
  assert!(!outcome.error.is_empty(), "expected unsupported error");
  assert!(!outcome.pg_probed, "unsupported engines probed PostgreSQL");
  assert!(
    outcome.text.contains("engine mariadb") && outcome.text.contains("unsupported"),
    "unexpected output: {}",
    outcome.text
  );
  assert!(
    outcome.text.contains("engine oracle") && outcome.text.contains("unsupported"),
    "unexpected output: {}",
    outcome.text
  );
  assert!(
    !outcome.text.contains("configured"),
    "must not claim configured for unsupported engines: {}",
    outcome.text
  );
  Ok(())
}

#[hio::test]
async fn unknown_engine_is_rejected() -> io::Result<()> {
  let outcome = run_doctor(false, "disable", &["bogus"]).await?;
  assert!(
    outcome.error.contains("unknown engine"),
    "{}",
    outcome.error
  );
  assert!(!outcome.pg_probed, "invalid engine triggered a probe");
  Ok(())
}

#[hio::test]
async fn unreachable_postgres_port_fails_the_doctor() -> io::Result<()> {
  let matches = parse_match(&[
    "--host",
    "127.0.0.1",
    "--port",
    "1",
    "--sslmode",
    "disable",
    "doctor",
  ]);
  let cfg = build_cfg(&matches, CliFileCfg::default()).expect("resolve config");
  let target = Target::from_cfg(&cfg);
  let (_, sub) = matches.subcommand().expect("doctor subcommand");
  let mut out = Vec::new();
  let err = doctor::run(sub, &cfg, &target, &mut out)
    .await
    .expect_err("unreachable port must fail doctor");
  assert!(
    matches!(
      err,
      Error::Net(_) | Error::Connect(_) | Error::Io(_) | Error::ProbeTimeout(_)
    ),
    "unexpected unreachable port error: {err:?}"
  );
  let text =
    String::from_utf8(out).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
  assert!(text.contains("postgres"), "unexpected output: {text}");
  assert!(text.contains("error"), "unexpected output: {text}");
  Ok(())
}
