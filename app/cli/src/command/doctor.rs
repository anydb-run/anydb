//! One-shot cluster diagnostics.

use std::{io::Write, result::Result as StdResult};

use anydb_pg_net::{Endpoint, StreamCfg, dial};
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value};

use super::write_set;
use crate::{
  cfg::{GlobalCfg, Target},
  error::{Error, Result},
  format::ResultSet,
  http, keyspace as ks,
};

type Row = Vec<Option<String>>;

/// Runs the doctor subcommand.
pub async fn run(cfg: &GlobalCfg, target: &Target, out: &mut dyn Write) -> Result<()> {
  let mut row_li = Vec::new();
  let mut failure: Option<Error> = None;

  match pd_version(cfg).await {
    Ok(version) => row_li.push(row("pd", "ok", &format!("version {version}"))),
    Err(error) => {
      row_li.push(row("pd", "error", &error.to_string()));
      failure = Some(error);
    }
  }

  match ks::load(&cfg.pd, &cfg.keyspace_prefix).await {
    Ok(Some(info)) => {
      let status = if info.is_enabled() { "ok" } else { "error" };
      row_li.push(row(
        "keyspace",
        status,
        &format!("{} id={} state={}", info.name, info.id, info.state),
      ));
      if !info.is_enabled() && failure.is_none() {
        failure = Some(Error::Invalid(format!(
          "keyspace `{}` is not ENABLED",
          info.name
        )));
      }
    }
    Ok(None) => {
      row_li.push(row("keyspace", "missing", &cfg.keyspace_prefix));
      if failure.is_none() {
        failure = Some(Error::Invalid(format!(
          "keyspace `{}` does not exist",
          cfg.keyspace_prefix
        )));
      }
    }
    Err(error) => {
      row_li.push(row("keyspace", "error", &error.to_string()));
      if failure.is_none() {
        failure = Some(error);
      }
    }
  }

  match region_count(cfg).await {
    Ok(count) => row_li.push(row("region", "ok", &format!("{count} regions"))),
    Err(error) => {
      row_li.push(row("region", "error", &error.to_string()));
      mark(&mut failure, error);
    }
  }

  match store_report(cfg).await {
    Ok(report) => {
      row_li.extend(report.row_li);
      if let Some(detail) = report.bad_li.into_iter().next() {
        mark(
          &mut failure,
          Error::Invalid(format!("unhealthy store: {detail}")),
        );
      }
    }
    Err(error) => {
      row_li.push(row("store", "error", &error.to_string()));
      mark(&mut failure, error);
    }
  }

  match pg_probe(target).await {
    Ok(true) => row_li.push(row("postgres", "ok", "plain reachable, TLS accepted")),
    Ok(false) if cfg.sslmode.requires_tls() => {
      row_li.push(row("postgres", "error", "plain reachable, TLS declined"));
      mark(&mut failure, Error::TlsDeclined);
    }
    Ok(false) => row_li.push(row("postgres", "ok", "plain reachable, TLS declined")),
    Err(error) => {
      row_li.push(row("postgres", "error", &error));
      mark(&mut failure, Error::Invalid(error));
    }
  }

  let set = ResultSet::from_text(&["check", "status", "detail"], row_li);
  write_set(out, cfg.format, &set)?;
  match failure {
    Some(error) => Err(error),
    None => Ok(()),
  }
}

async fn pd_version(cfg: &GlobalCfg) -> Result<String> {
  let url = format!("{}/pd/api/v1/version", cfg.pd);
  let response = http::get(&cfg.pd, "/pd/api/v1/version")
    .await?
    .ensure_success(&url)?;
  let value: Value = sonic_rs::from_str(&response.body)?;
  Ok(text_of(value.get("version")).unwrap_or_else(|| String::from("unknown")))
}

async fn region_count(cfg: &GlobalCfg) -> Result<u64> {
  let path = "/pd/api/v1/regions?limit=1";
  let url = format!("{}{path}", cfg.pd);
  let response = http::get(&cfg.pd, path).await?.ensure_success(&url)?;
  let value: Value = sonic_rs::from_str(&response.body)?;
  value
    .get("count")
    .and_then(|item| item.as_u64())
    .ok_or_else(|| Error::Invalid(String::from("PD region count is missing")))
}

/// One store listing plus every unhealthy entry found in it.
struct StoreReport {
  /// Printable rows, one per store.
  row_li: Vec<Row>,
  /// Descriptions of stores that are offline, tombstones or overloaded.
  bad_li: Vec<String>,
}

async fn store_report(cfg: &GlobalCfg) -> Result<StoreReport> {
  let path = "/pd/api/v1/stores";
  let url = format!("{}{path}", cfg.pd);
  let response = http::get(&cfg.pd, path).await?.ensure_success(&url)?;
  let value: Value = sonic_rs::from_str(&response.body)?;
  let array = value
    .get("stores")
    .and_then(|item| item.as_array())
    .ok_or_else(|| Error::Invalid(String::from("PD store list has no array")))?;
  let mut row_li = Vec::with_capacity(array.len());
  let mut bad_li = Vec::new();
  for item in array {
    let store = item.get("store").unwrap_or(item);
    let status = item.get("status").unwrap_or(item);
    let id = store
      .get("id")
      .and_then(|value| value.as_u64())
      .unwrap_or(0);
    let state = text_of(store.get("state_name"))
      .or_else(|| text_of(store.get("state")))
      .or_else(|| {
        store
          .get("state")
          .and_then(|value| value.as_u64())
          .map(store_state)
      })
      .unwrap_or_else(|| String::from("unknown"));
    let slow_score =
      score_of(status.get("slow_score")).or_else(|| score_of(store.get("slow_score")));
    let region_cnt = status
      .get("region_count")
      .and_then(|value| value.as_u64())
      .or_else(|| store.get("region_count").and_then(|value| value.as_u64()))
      .unwrap_or(0);
    let slow = slow_score.map_or_else(|| String::from("n/a"), |value| value.to_string());
    let healthy = state.eq_ignore_ascii_case("up");
    let slow_bad = slow_score.is_some_and(|score| score > 1.0);
    let bad = !healthy || slow_bad;
    if bad {
      bad_li.push(format!(
        "store {id} state={state} regions={region_cnt} slow_score={slow}"
      ));
    }
    row_li.push(row(
      &format!("store {id}"),
      if bad { "error" } else { "ok" },
      &format!("state={state} regions={region_cnt} slow_score={slow}"),
    ));
  }
  Ok(StoreReport { row_li, bad_li })
}

async fn pg_probe(target: &Target) -> StdResult<bool, String> {
  let mut stream = dial(
    Endpoint::Tcp {
      host: &target.host,
      port: target.port,
    },
    StreamCfg::default(),
  )
  .await
  .map_err(|error| error.to_string())?;
  stream
    .request_ssl()
    .await
    .map_err(|error| error.to_string())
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

fn store_state(value: u64) -> String {
  match value {
    0 => String::from("up"),
    1 => String::from("offline"),
    2 => String::from("tombstone"),
    _ => String::from("unknown"),
  }
}

fn mark(failure: &mut Option<Error>, error: Error) {
  if failure.is_none() {
    *failure = Some(error);
  }
}

fn row(check: &str, status: &str, detail: &str) -> Row {
  vec![
    Some(String::from(check)),
    Some(String::from(status)),
    Some(String::from(detail)),
  ]
}
