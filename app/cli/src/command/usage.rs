//! `anydb usage` subcommand.

use std::io::Write;

use clap_args::clap::ArgMatches;

use super::{connect, number, org_filter, query_and_write, subcommand};
use crate::{
  cfg::{GlobalCfg, Target},
  error::{Error, Result},
  wire::PgClient,
};

/// Runs one usage subcommand.
pub async fn run<W: Write>(
  sub: &ArgMatches,
  cfg: &GlobalCfg,
  target: &Target,
  out: &mut W,
) -> Result<()> {
  let (kind, matches) = subcommand(sub)?;
  let mut client = connect(cfg, target).await?;
  let result = usage_cmd(kind, matches, cfg, &mut client, out).await;
  client.close().await;
  result
}

async fn usage_cmd<W: Write>(
  kind: &str,
  matches: &ArgMatches,
  cfg: &GlobalCfg,
  client: &mut PgClient,
  out: &mut W,
) -> Result<()> {
  let filter = org_filter(matches)?;
  let sql = match kind {
    "org" => {
      format!("SELECT * FROM pg_stat_org_usage{filter} ORDER BY storage_byte DESC")
    }
    "database" => {
      format!("SELECT * FROM pg_stat_database_usage{filter} ORDER BY storage_byte DESC")
    }
    "user" => {
      let user_filter = match user_filter_id(matches)? {
        Some(user_id) => {
          if filter.is_empty() {
            format!(" WHERE user_id = {user_id}")
          } else {
            format!("{filter} AND user_id = {user_id}")
          }
        }
        None => filter,
      };
      format!("SELECT * FROM pg_stat_user_usage{user_filter} ORDER BY total_bytes DESC")
    }
    other => {
      return Err(Error::Invalid(format!(
        "unknown usage subcommand `{other}`"
      )));
    }
  };
  query_and_write(client, cfg, &sql, out).await
}

fn user_filter_id(matches: &ArgMatches) -> Result<Option<u64>> {
  if let Some(user_id) = number(matches, "user-id")? {
    return Ok(Some(user_id));
  }
  Ok(
    matches
      .get_one::<String>("user")
      .and_then(|raw| raw.parse::<u64>().ok()),
  )
}
