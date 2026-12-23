//! One-shot node diagnostics.

use std::{io::Write, time::Duration};

use anydb_pg_net::{StreamCfg, dial};
use anydb_spi_type::EngineId;
use clap_args::clap::ArgMatches;
use hio_conn::Endpoint;
use hio_exec::timeout;

use super::{text_li, write_set};
use crate::{
  cfg::{GlobalCfg, Target},
  error::{Error, Result},
  format::ResultSet,
};

type Row = Vec<Option<String>>;

/// Deadline of one PostgreSQL reachability probe.
const PROBE_TIMEOUT: Duration = Duration::from_secs(10);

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
    check = check.row(
      &format!("engine {}", kind.as_str().unwrap_or("custom")),
      "ok",
      "configured",
    );
  }
  let pg = pg_probe_if(target, cfg, active_li.contains(&EngineId::PG)).await;
  check.absorb(pg);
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

/// Probes PostgreSQL only when it is one of the diagnosed engines.
async fn pg_probe_if(target: &Target, cfg: &GlobalCfg, enabled: bool) -> Check {
  if enabled {
    pg_probe(target, cfg).await
  } else {
    Check::default()
  }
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

fn row(check: &str, status: &str, detail: &str) -> Row {
  vec![
    Some(String::from(check)),
    Some(String::from(status)),
    Some(String::from(detail)),
  ]
}
