//! One-shot node diagnostics.

use core::result::Result as CoreResult;
use std::{io::Write, time::Duration};

use anydb_pg_net::{StreamCfg, dial};
use anydb_spi_type::EngineId;
use clap_args::clap::ArgMatches;
use hio::buf::{AsyncReadRent, WriteRentExt};
use hio_conn::Endpoint;
use hio_exec::timeout;

use super::{text_li, write_set};
use crate::{
  cfg::{GlobalCfg, Target},
  error::{Error, Result},
  format::ResultSet,
};

type Row = Vec<Option<String>>;

/// Deadline of one PostgreSQL or Valkey reachability probe.
const PROBE_TIMEOUT: Duration = Duration::from_secs(10);
/// Maximum RESP reply bytes read during a Valkey `PING` probe.
const MAX_VALKEY_PROBE_BYTES: usize = 256;

/// Accumulated diagnostics of one probe.
#[derive(Default)]
struct Check {
  /// Printable rows.
  row_li: Vec<Row>,
  /// First failure, retained for the process exit code.
  failure: Option<Error>,
}

impl Check {
  fn row(mut self, check: &str, status: &str, detail: &str) -> Self {
    self.row_li.push(row(check, status, detail));
    self
  }

  fn fail(mut self, error: Error) -> Self {
    self.failure.get_or_insert(error);
    self
  }

  fn absorb(&mut self, other: Self) {
    self.row_li.extend(other.row_li);
    if self.failure.is_none() {
      self.failure = other.failure;
    }
  }
}

/// Runs the doctor subcommand.
pub async fn run<W: Write>(
  matches: &ArgMatches,
  cfg: &GlobalCfg,
  target: &Target,
  out: &mut W,
) -> Result<()> {
  let requested_li = engine_arg_li(matches)?;
  let active_li = if requested_li.is_empty() {
    vec![EngineId::PG]
  } else {
    requested_li
  };
  let mut check =
    Check::default().row("keyspace", "ok", &format!("prefix={}", cfg.keyspace_prefix));
  for kind in &active_li {
    match *kind {
      EngineId::PG => {
        check = check.row("engine pg", "ok", "configured");
        check.absorb(pg_probe(target, cfg).await);
      }
      EngineId::VALKEY => {
        check.absorb(valkey_probe(target).await);
      }
      other => {
        let name = other.as_str().unwrap_or("custom");
        check = check
          .row(
            &format!("engine {name}"),
            "unsupported",
            "doctor probe is not implemented for this engine",
          )
          .fail(Error::Invalid(format!(
            "doctor probe is not implemented for engine `{name}`"
          )));
      }
    }
  }
  let set = ResultSet::from_text(&["check", "status", "detail"], check.row_li);
  write_set(out, cfg.format, &set)?;
  match check.failure {
    Some(error) => Err(error),
    None => Ok(()),
  }
}

/// Parses the repeatable, comma-separated `--engine` values.
///
/// An empty result means the caller did not restrict the engine set.
fn engine_arg_li(matches: &ArgMatches) -> Result<Vec<EngineId>> {
  let raw_li = text_li(matches, "engine");
  if raw_li.is_empty() {
    return Ok(Vec::new());
  }
  let mut out = Vec::new();
  for raw in raw_li {
    for part in raw.split(',') {
      let part = part.trim();
      if part.is_empty() {
        continue;
      }
      let kind = EngineId::from_name(part)
        .ok_or_else(|| Error::Invalid(format!("unknown engine `{part}`")))?;
      if !out.contains(&kind) {
        out.push(kind);
      }
    }
  }
  if out.is_empty() {
    return Err(Error::Invalid(String::from("no engine specified")));
  }
  Ok(out)
}

async fn pg_probe(target: &Target, cfg: &GlobalCfg) -> Check {
  match timeout(PROBE_TIMEOUT, probe_ssl(target)).await {
    Ok(Ok(true)) => Check::default().row("postgres", "ok", "plain reachable, TLS accepted"),
    Ok(Ok(false)) if cfg.sslmode.requires_tls() => Check::default()
      .row("postgres", "error", "plain reachable, TLS declined")
      .fail(Error::TlsDeclined),
    Ok(Ok(false)) => Check::default().row("postgres", "ok", "plain reachable, TLS declined"),
    Ok(Err(error)) => Check::default()
      .row("postgres", "error", &error.to_string())
      .fail(error),
    Err(_) => {
      let label = format!("{}:{}", target.host, target.port);
      Check::default()
        .row("postgres", "error", &format!("{label} did not answer"))
        .fail(Error::ProbeTimeout(label))
    }
  }
}

async fn probe_ssl(target: &Target) -> Result<bool> {
  let mut stream = dial(
    Endpoint::Tcp {
      host: &target.host,
      port: target.port,
    },
    StreamCfg::default(),
  )
  .await?;
  Ok(stream.request_ssl().await?)
}

/// Probes a Valkey endpoint by sending RESP `PING` and verifying `+PONG`.
async fn valkey_probe(target: &Target) -> Check {
  match timeout(PROBE_TIMEOUT, probe_valkey_ping(target)).await {
    Ok(Ok(reply)) => match classify_valkey_reply(&reply) {
      Ok(detail) => Check::default().row("engine valkey", "ok", detail),
      Err(detail) => Check::default()
        .row("engine valkey", "error", &detail)
        .fail(Error::Connect(format!("valkey probe failed: {detail}"))),
    },
    Ok(Err(error)) => Check::default()
      .row("engine valkey", "error", &error.to_string())
      .fail(error),
    Err(_) => {
      let label = format!("{}:{}", target.host, target.port);
      Check::default()
        .row(
          "engine valkey",
          "error",
          &format!("{label} did not answer PING"),
        )
        .fail(Error::ProbeTimeout(label))
    }
  }
}

async fn probe_valkey_ping(target: &Target) -> Result<Vec<u8>> {
  let stream = dial(
    Endpoint::Tcp {
      host: &target.host,
      port: target.port,
    },
    StreamCfg::default(),
  )
  .await
  .map_err(|err| Error::Connect(err.to_string()))?;
  let mut io = stream.into_inner();
  let (written, _) = io.write_all(b"*1\r\n$4\r\nPING\r\n".to_vec()).await;
  written.map_err(|err| Error::Connect(format!("valkey PING write failed: {err}")))?;
  let mut reply = Vec::new();
  while reply.len() < MAX_VALKEY_PROBE_BYTES {
    let remaining = MAX_VALKEY_PROBE_BYTES - reply.len();
    let (result, chunk) = io.read(vec![0_u8; remaining]).await;
    let count = result.map_err(|err| Error::Connect(format!("valkey PING read failed: {err}")))?;
    if count == 0 {
      break;
    }
    reply.extend_from_slice(&chunk[..count]);
    if reply.windows(2).any(|window| window == b"\r\n") {
      break;
    }
  }
  Ok(reply)
}

fn classify_valkey_reply(raw: &[u8]) -> CoreResult<&'static str, String> {
  if raw.is_empty() {
    return Err(String::from("empty reply to PING"));
  }
  let line_end = raw
    .windows(2)
    .position(|window| window == b"\r\n")
    .unwrap_or(raw.len());
  let line = &raw[..line_end];
  if line.eq_ignore_ascii_case(b"+PONG") {
    return Ok("reachable, PING returned PONG");
  }
  if line.starts_with(b"-NOAUTH") || line.starts_with(b"-WRONGPASS") {
    return Err(String::from("server rejected unauthenticated PING"));
  }
  let text = String::from_utf8_lossy(line);
  let sanitized: String = text
    .chars()
    .filter(|ch| !ch.is_control())
    .take(80)
    .collect();
  Err(format!("unexpected PING reply `{sanitized}`"))
}

fn row(check: &str, status: &str, detail: &str) -> Row {
  vec![
    Some(String::from(check)),
    Some(String::from(status)),
    Some(String::from(detail)),
  ]
}
