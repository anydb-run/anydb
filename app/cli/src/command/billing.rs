//! `anydb billing` subcommand.

use std::{fs, io::Write};

use clap_args::clap::ArgMatches;

use super::{connect, number, query_and_write, subcommand, text};
use crate::{
  cfg::{GlobalCfg, OutputFormat, Target},
  error::{Error, Result},
  format::write_result,
  wire::PgClient,
};

/// Default row limit of the bucket views.
const DEFAULT_LIMIT: u64 = 100;

/// Runs one billing subcommand.
pub async fn run(
  sub: &ArgMatches,
  cfg: &GlobalCfg,
  target: &Target,
  out: &mut dyn Write,
) -> Result<()> {
  let (kind, matches) = subcommand(sub)?;
  let mut client = connect(cfg, target).await?;
  let result = billing_cmd(kind, matches, cfg, &mut client, out).await;
  client.close().await;
  result
}

async fn billing_cmd(
  kind: &str,
  matches: &ArgMatches,
  cfg: &GlobalCfg,
  client: &mut PgClient,
  out: &mut dyn Write,
) -> Result<()> {
  match kind {
    "current" => {
      let sql = view_sql("pg_billing_current", order_current(), matches)?;
      query_and_write(client, cfg, &sql, out).await
    }
    "hourly" => {
      let sql = view_sql(
        "pg_billing_usage_hourly",
        &order_bucket("bucket_start"),
        matches,
      )?;
      query_and_write(client, cfg, &sql, out).await
    }
    "daily" => {
      let sql = view_sql(
        "pg_billing_usage_daily",
        &order_bucket("bucket_date"),
        matches,
      )?;
      query_and_write(client, cfg, &sql, out).await
    }
    "export" => export(client, cfg, matches, out).await,
    other => Err(Error::Invalid(format!(
      "unknown billing subcommand `{other}`"
    ))),
  }
}

async fn export(
  client: &mut PgClient,
  cfg: &GlobalCfg,
  matches: &ArgMatches,
  out: &mut dyn Write,
) -> Result<()> {
  let kind = text(matches, "kind").unwrap_or_else(|| String::from("current"));
  let sql = match kind.as_str() {
    "current" => view_sql("pg_billing_current", order_current(), matches)?,
    "hourly" => view_sql(
      "pg_billing_usage_hourly",
      &order_bucket("bucket_start"),
      matches,
    )?,
    "daily" => view_sql(
      "pg_billing_usage_daily",
      &order_bucket("bucket_date"),
      matches,
    )?,
    other => {
      return Err(Error::Invalid(format!(
        "unknown billing export kind `{other}`"
      )));
    }
  };
  let set = client.query(&sql).await?;
  let format = if cfg.format == OutputFormat::Table {
    OutputFormat::Csv
  } else {
    cfg.format
  };
  match text(matches, "out") {
    Some(path) => {
      let mut buffer = Vec::new();
      write_result(&mut buffer, &set, format)?;
      fs::write(&path, buffer)?;
      writeln!(out, "exported {kind} to {path}")?;
    }
    None => write_result(out, &set, format)?,
  }
  Ok(())
}

fn view_sql(view: &str, order: &str, matches: &ArgMatches) -> Result<String> {
  let filter = tenant_filter(matches)?;
  let limit = number(matches, "limit")?.unwrap_or(DEFAULT_LIMIT);
  Ok(format!(
    "SELECT * FROM {view}{filter} ORDER BY {order} LIMIT {limit}"
  ))
}

fn order_current() -> &'static str {
  "tenant_id, db_id"
}

fn order_bucket(column: &str) -> String {
  format!("{column} DESC")
}

fn tenant_filter(matches: &ArgMatches) -> Result<String> {
  match number(matches, "tenant-id")? {
    Some(value) => Ok(format!(" WHERE tenant_id = {value}")),
    None => Ok(String::new()),
  }
}
