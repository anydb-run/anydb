//! One-shot cluster diagnostics.

use std::{io::Write, time::Duration};

use anydb_base::{EngineKind, KeyspaceLayout};
use anydb_pg_net::{Endpoint, StreamCfg, dial};
use hio::time::timeout;
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value};

use super::write_set;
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
pub async fn run<W: Write>(cfg: &GlobalCfg, target: &Target, out: &mut W) -> Result<()> {
  // Independent PD and PostgreSQL probes run concurrently; a dropped PD
  // packet no longer stalls the whole diagnosis for minutes.
  let (pd_group, store_pg) = hio::join(
    hio::join(
      hio::join(pd_version(cfg), keyspace_report(cfg)),
      region_count(cfg),
    ),
    hio::join(store_report(cfg), pg_probe(target, cfg)),
  )
  .await;
  let ((pd, keyspace), region) = pd_group;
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

async fn keyspace_report(cfg: &GlobalCfg) -> Check {
  let layout = match KeyspaceLayout::new(&cfg.keyspace_prefix) {
    Ok(layout) => layout,
    Err(error) => {
      return Check::default()
        .row("keyspace", "error", &error.to_string())
        .fail(Error::Invalid(error.to_string()));
    }
  };
  let mut check = Check::default();
  for (slot, name) in [
    ("sys", layout.sys_name()),
    ("pg", layout.engine_name(EngineKind::Pg)),
  ] {
    match ks::load(&cfg.pd, &name).await {
      Ok(Some(info)) => {
        let healthy = info.is_enabled();
        check = check.row(
          &format!("keyspace {slot}"),
          if healthy { "ok" } else { "error" },
          &format!("{} id={} state={}", info.name, info.id, info.state),
        );
        if !healthy {
          check = check.fail(Error::UnhealthyCluster(format!(
            "keyspace `{}` is not ENABLED",
            info.name
          )));
        }
      }
      Ok(None) => {
        check = check
          .row(&format!("keyspace {slot}"), "missing", &name)
          .fail(Error::UnhealthyCluster(format!(
            "keyspace `{name}` is missing"
          )));
      }
      Err(error) => {
        check = check
          .row(&format!("keyspace {slot}"), "error", &error.to_string())
          .fail(error);
      }
    }
  }
  check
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
