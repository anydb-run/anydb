//! `anydb usage` subcommand.

use std::io::Write;

use clap_args::clap::ArgMatches;

use super::{connect, number, query_and_write, subcommand};
use crate::{
  cfg::{GlobalCfg, Target},
  error::{Error, Result},
  wire::PgClient,
};

/// Runs one usage subcommand.
pub async fn run(
  sub: &ArgMatches,
  cfg: &GlobalCfg,
  target: &Target,
  out: &mut dyn Write,
) -> Result<()> {
  let (kind, matches) = subcommand(sub)?;
  let mut client = connect(cfg, target).await?;
  let result = usage_cmd(kind, matches, cfg, &mut client, out).await;
  client.close().await;
  result
}

async fn usage_cmd(
  kind: &str,
  matches: &ArgMatches,
  cfg: &GlobalCfg,
  client: &mut PgClient,
  out: &mut dyn Write,
) -> Result<()> {
  let filter = tenant_filter(matches)?;
  let sql = match kind {
    "tenant" => {
      format!("SELECT * FROM pg_stat_tenant_usage{filter} ORDER BY storage_byte_sec DESC")
    }
    "database" => {
      format!("SELECT * FROM pg_stat_database_usage{filter} ORDER BY storage_byte_sec DESC")
    }
    other => {
      return Err(Error::Invalid(format!(
        "unknown usage subcommand `{other}`"
      )));
    }
  };
  query_and_write(client, cfg, &sql, out).await
}

fn tenant_filter(matches: &ArgMatches) -> Result<String> {
  match number(matches, "tenant-id")? {
    Some(value) => Ok(format!(" WHERE tenant_id = {value}")),
    None => Ok(String::new()),
  }
}
