//! One-shot cluster diagnostics.

use std::{io::Write, time::Duration};

use anydb_base::{EngineKind, KeyspaceLayout};
use anydb_pg_net::{Endpoint, StreamCfg, dial};
use clap_args::clap::ArgMatches;
use hio::time::timeout;
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value};

use super::{text_li, write_set};
use crate::{
  cfg::{GlobalCfg, Target},
  error::{Error, Result},
  format::ResultSet,
  http, keyspace as ks,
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
  // Keyspace discovery selects which engines are live, so it runs before the
  // independent PD and PostgreSQL probes.
  let (keyspace, active_li) = keyspace_report(cfg, &requested_li).await;
  let probe = pg_probe_if(target, cfg, active_li.contains(&EngineKind::Pg));
  // Independent PD and PostgreSQL probes run concurrently; a dropped PD
  // packet no longer stalls the whole diagnosis for minutes.
  let ((pd, region), store_pg) = hio::join(
    hio::join(pd_version(cfg), region_count(cfg)),
    hio::join(store_report(cfg), probe),
  )
  .await;
  let (store, pg) = store_pg;
  let mut check = Check::default();
  check.absorb(pd);
  check.absorb(keyspace);
  check.absorb(region);
  check.absorb(store);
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
/// An empty result means the caller did not restrict the engine set and the
/// cluster is discovered from PD instead.
fn engine_arg_li(matches: &ArgMatches) -> Result<Vec<EngineKind>> {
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
      let kind = EngineKind::from_name(part)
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

async fn pd_version(cfg: &GlobalCfg) -> Check {
  let url = format!("{}/pd/api/v1/version", cfg.pd);
  match http::get(&cfg.pd, "/pd/api/v1/version").await {
    Ok(response) => match response.ensure_success(&url) {
      Ok(response) => match sonic_rs::from_str::<Value>(&response.body) {
        Ok(value) => match text_of(value.get("version")) {
          Some(version) => Check::default().row("pd", "ok", &format!("version {version}")),
          None => {
            let message = "PD version response is missing `version`";
            Check::default()
              .row("pd", "error", message)
              .fail(Error::HttpProtocol(String::from(message)))
          }
        },
        Err(error) => Check::default()
          .row("pd", "error", &error.to_string())
          .fail(Error::Json(error)),
      },
      Err(error) => Check::default()
        .row("pd", "error", &error.to_string())
        .fail(error),
    },
    Err(error) => Check::default()
      .row("pd", "error", &error.to_string())
      .fail(error),
  }
}

/// Verifies the control plane and the requested engine keyspaces.
///
/// An empty `requested_li` discovers every known engine keyspace from PD.
async fn keyspace_report(cfg: &GlobalCfg, requested_li: &[EngineKind]) -> (Check, Vec<EngineKind>) {
  let layout = match KeyspaceLayout::new(&cfg.keyspace_prefix) {
    Ok(layout) => layout,
    Err(error) => {
      return (
        Check::default()
          .row("keyspace", "error", &error.to_string())
          .fail(Error::Invalid(error.to_string())),
        Vec::new(),
      );
    }
  };
  if requested_li.is_empty() {
    discover_report(cfg, &layout).await
  } else {
    (
      explicit_report(cfg, &layout, requested_li).await,
      requested_li.to_vec(),
    )
  }
}

/// Verifies the given engine set without consulting the cluster listing.
async fn explicit_report(
  cfg: &GlobalCfg,
  layout: &KeyspaceLayout,
  engine_li: &[EngineKind],
) -> Check {
  let sys_name = layout.sys_name();
  let mut check = load_keyspace(cfg, sys_name.as_str(), "sys").await;
  for kind in engine_li {
    let name = layout.engine_name(*kind);
    check.absorb(load_keyspace(cfg, name.as_str(), kind.as_str()).await);
  }
  check
}

/// Discovers known engine keyspaces from the PD cluster listing.
async fn discover_report(cfg: &GlobalCfg, layout: &KeyspaceLayout) -> (Check, Vec<EngineKind>) {
  let info_li = match ks::list(&cfg.pd).await {
    Ok(info_li) => info_li,
    Err(error) => {
      return (
        Check::default()
          .row("keyspace", "error", &error.to_string())
          .fail(error),
        Vec::new(),
      );
    }
  };
  let prefix = layout.prefix();
  let sys_name = layout.sys_name();
  let mut sys_info = None;
  let mut engine_pair_li = Vec::new();
  for info in &info_li {
    if info.name == sys_name.as_str() {
      sys_info = Some(info);
    } else if let Some(kind) = engine_of_name(prefix, &info.name) {
      engine_pair_li.push((kind, info));
    }
  }
  let mut check = match sys_info {
    Some(info) => keyspace_row(info, "sys"),
    None => {
      let message = format!("keyspace `{}` is missing", sys_name.as_str());
      Check::default()
        .row("keyspace sys", "missing", &message)
        .fail(Error::UnhealthyCluster(message))
    }
  };
  if engine_pair_li.is_empty() {
    let message = format!("no engine keyspace under `{prefix}_`");
    check = check
      .row("keyspace", "missing", &message)
      .fail(Error::UnhealthyCluster(message));
  }
  let mut engine_li = Vec::with_capacity(engine_pair_li.len());
  for (kind, info) in engine_pair_li {
    check.absorb(keyspace_row(info, kind.as_str()));
    engine_li.push(kind);
  }
  (check, engine_li)
}

/// Loads one named keyspace and checks its lifecycle state.
async fn load_keyspace(cfg: &GlobalCfg, name: &str, label: &str) -> Check {
  match ks::load(&cfg.pd, name).await {
    Ok(Some(info)) => keyspace_row(&info, label),
    Ok(None) => {
      let message = format!("keyspace `{name}` is missing");
      Check::default()
        .row(&format!("keyspace {label}"), "missing", name)
        .fail(Error::UnhealthyCluster(message))
    }
    Err(error) => Check::default()
      .row(&format!("keyspace {label}"), "error", &error.to_string())
      .fail(error),
  }
}

/// Builds one keyspace row, failing unless the keyspace is enabled.
fn keyspace_row(info: &ks::KeyspaceInfo, label: &str) -> Check {
  let healthy = info.is_enabled();
  let check = Check::default().row(
    &format!("keyspace {label}"),
    if healthy { "ok" } else { "error" },
    &format!("{} id={} state={}", info.name, info.id, info.state),
  );
  if healthy {
    check
  } else {
    check.fail(Error::UnhealthyCluster(format!(
      "keyspace `{}` is not ENABLED",
      info.name
    )))
  }
}

/// Maps `<prefix>_<suffix>` to the engine it names, ignoring other keyspaces.
fn engine_of_name(prefix: &str, name: &str) -> Option<EngineKind> {
  let suffix = name.strip_prefix(prefix)?.strip_prefix('_')?;
  EngineKind::ALL
    .into_iter()
    .find(|kind| kind.keyspace_suffix() == suffix)
}

async fn region_count(cfg: &GlobalCfg) -> Check {
  let path = "/pd/api/v1/regions/count";
  let url = format!("{}{path}", cfg.pd);
  match http::get(&cfg.pd, path).await {
    Ok(response) => match response.ensure_success(&url) {
      Ok(response) => match sonic_rs::from_str::<Value>(&response.body) {
        Ok(value) => match value.get("count").and_then(|item| item.as_u64()) {
          Some(count) => Check::default().row("region", "ok", &format!("{count} regions")),
          None => Check::default()
            .row("region", "error", "PD region count is missing")
            .fail(Error::UnhealthyCluster(String::from(
              "PD region count is missing",
            ))),
        },
        Err(error) => Check::default()
          .row("region", "error", &error.to_string())
          .fail(Error::Json(error)),
      },
      Err(error) => Check::default()
        .row("region", "error", &error.to_string())
        .fail(error),
    },
    Err(error) => Check::default()
      .row("region", "error", &error.to_string())
      .fail(error),
  }
}

async fn store_report(cfg: &GlobalCfg) -> Check {
  let path = "/pd/api/v1/stores";
  let url = format!("{}{path}", cfg.pd);
  let mut check = Check::default();
  let response = match http::get(&cfg.pd, path).await {
    Ok(response) => match response.ensure_success(&url) {
      Ok(response) => response,
      Err(error) => {
        return check.row("store", "error", &error.to_string()).fail(error);
      }
    },
    Err(error) => {
      return check.row("store", "error", &error.to_string()).fail(error);
    }
  };
  let value: Value = match sonic_rs::from_str(&response.body) {
    Ok(value) => value,
    Err(error) => {
      return check
        .row("store", "error", &error.to_string())
        .fail(Error::Json(error));
    }
  };
  let Some(array) = value.get("stores").and_then(|item| item.as_array()) else {
    return check
      .row("store", "error", "PD store list has no array")
      .fail(Error::UnhealthyCluster(String::from(
        "PD store list has no array",
      )));
  };
  for item in array {
    let Some(store) = item.get("store") else {
      let message = "PD store entry is missing `store`";
      return check
        .row("store", "error", message)
        .fail(Error::HttpProtocol(String::from(message)));
    };
    let Some(status) = item.get("status") else {
      let message = "PD store entry is missing `status`";
      return check
        .row("store", "error", message)
        .fail(Error::HttpProtocol(String::from(message)));
    };
    let Some(id) = store.get("id").and_then(|value| value.as_u64()) else {
      let message = "PD store entry is missing `id`";
      return check
        .row("store", "error", message)
        .fail(Error::HttpProtocol(String::from(message)));
    };
    let Some(state) = text_of(store.get("state_name"))
      .or_else(|| text_of(store.get("state")))
      .or_else(|| {
        store
          .get("state")
          .and_then(|value| value.as_u64())
          .and_then(store_state)
      })
    else {
      let message = "PD store entry is missing `state`";
      return check
        .row("store", "error", message)
        .fail(Error::HttpProtocol(String::from(message)));
    };
    let slow_score =
      score_of(status.get("slow_score")).or_else(|| score_of(store.get("slow_score")));
    let Some(region_cnt) = status
      .get("region_count")
      .and_then(|value| value.as_u64())
      .or_else(|| store.get("region_count").and_then(|value| value.as_u64()))
    else {
      let message = "PD store entry is missing `region_count`";
      return check
        .row("store", "error", message)
        .fail(Error::HttpProtocol(String::from(message)));
    };
    let slow = slow_score.map_or_else(|| String::from("n/a"), |value| value.to_string());
    let healthy = state.eq_ignore_ascii_case("up");
    let slow_bad = slow_score.is_some_and(|score| score > 1.0);
    let bad = !healthy || slow_bad;
    if bad && check.failure.is_none() {
      check.failure = Some(Error::UnhealthyCluster(format!(
        "unhealthy store: store {id} state={state} regions={region_cnt} slow_score={slow}"
      )));
    }
    check = check.row(
      &format!("store {id}"),
      if bad { "error" } else { "ok" },
      &format!("state={state} regions={region_cnt} slow_score={slow}"),
    );
  }
  check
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

fn text_of(value: Option<&Value>) -> Option<String> {
  value.and_then(|item| item.as_str()).map(String::from)
}

fn score_of(value: Option<&Value>) -> Option<f64> {
  value.and_then(|item| {
    item
      .as_f64()
      .or_else(|| item.as_u64().map(|raw| raw as f64))
  })
}

fn store_state(value: u64) -> Option<String> {
  match value {
    0 => Some(String::from("up")),
    1 => Some(String::from("offline")),
    2 => Some(String::from("tombstone")),
    _ => None,
  }
}

fn row(check: &str, status: &str, detail: &str) -> Row {
  vec![
    Some(String::from(check)),
    Some(String::from(status)),
    Some(String::from(detail)),
  ]
}
