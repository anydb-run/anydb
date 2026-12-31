//! Subcommand dispatch and helpers shared by the operations commands.

use std::io::Write;

use clap_args::clap::ArgMatches;

use crate::{
  cfg::{GlobalCfg, OutputFormat, Target},
  error::{Error, Result},
  format::{ResultSet, write_result},
  wire::{ClientCfg, PgClient},
};

pub mod admin;
pub mod admin_http;
pub mod admin_uds_proto;
pub mod backup;
pub mod billing;
pub mod bootstrap;
pub mod cache_cmd;
pub mod doctor;
pub mod pool_cmd;
pub mod repl;
pub mod shell;
pub mod token_cmd;
pub mod usage;
pub mod witness_cmd;
pub mod worker_cmd;
pub mod worker_secret_cmd;

/// Dispatches one parsed subcommand.
pub async fn dispatch<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let Some((name, sub)) = matches.subcommand() else {
    return Err(Error::Invalid(String::from("missing subcommand")));
  };
  let target = Target::from_cfg(cfg);
  match name {
    "shell" => shell::run(sub, cfg, &target, out).await,
    "org" => admin::run_org(sub, cfg, &target, out).await,
    "database" => admin::run_database(sub, cfg, &target, out).await,
    "role" => admin::run_role(sub, cfg, &target, out).await,
    "repl" => repl::run(sub, cfg, &target, out).await,
    "usage" => usage::run(sub, cfg, &target, out).await,
    "billing" => billing::run(sub, cfg, &target, out).await,
    "doctor" => doctor::run(sub, cfg, &target, out).await,
    "worker" => worker_cmd::run(sub, cfg, out).await,
    "pool" => pool_cmd::run(sub, cfg, out).await,
    "cache" => cache_cmd::run(sub, cfg, out).await,
    "witness" => witness_cmd::run(sub, cfg, out).await,
    "token" => token_cmd::run(sub, cfg, out).await,
    "backup" => backup::run(sub, cfg, out),
    "init" => bootstrap::run_init(sub, cfg, out),
    "recover-root" => bootstrap::run_recover_root(sub, cfg, out),
    other => Err(Error::Invalid(format!("unknown subcommand `{other}`"))),
  }
}

/// Dials and authenticates one PostgreSQL connection.
pub(crate) async fn connect(cfg: &GlobalCfg, target: &Target) -> Result<PgClient> {
  PgClient::connect(&ClientCfg::from_target(target, cfg)).await
}

/// Runs one statement and writes the result in the configured layout.
pub(crate) async fn query_and_write<W: Write>(
  client: &mut PgClient,
  cfg: &GlobalCfg,
  sql: &str,
  out: &mut W,
) -> Result<()> {
  let set = client.query(sql).await?;
  write_set(out, cfg.format, &set)
}

/// Runs several statements and writes the final completion tag.
pub(crate) async fn execute_many_and_write<W: Write>(
  client: &mut PgClient,
  cfg: &GlobalCfg,
  sql_li: &[String],
  out: &mut W,
) -> Result<()> {
  let tag = client.execute_many(sql_li).await?;
  let set = ResultSet {
    empty_query: tag.is_none(),
    tag,
    ..ResultSet::default()
  };
  write_set(out, cfg.format, &set)
}

/// Writes a result set in the configured layout.
pub(crate) fn write_set<W: Write>(
  out: &mut W,
  format: OutputFormat,
  set: &ResultSet,
) -> Result<()> {
  write_result(out, set, format)
}

/// Reads a required positional string.
pub(crate) fn required_text<'a>(matches: &'a ArgMatches, id: &str) -> Result<&'a str> {
  matches
    .get_one::<String>(id)
    .map(String::as_str)
    .ok_or_else(|| Error::Invalid(format!("missing `{id}`")))
}

/// Reads an optional string argument.
pub(crate) fn text(matches: &ArgMatches, id: &str) -> Option<String> {
  matches.get_one::<String>(id).cloned()
}

/// Reads every value of an appendable string argument.
pub(crate) fn text_li(matches: &ArgMatches, id: &str) -> Vec<String> {
  matches
    .get_many::<String>(id)
    .map(|value_li| value_li.cloned().collect())
    .unwrap_or_default()
}

/// Reads a required unsigned integer argument.
pub(crate) fn number(matches: &ArgMatches, id: &str) -> Result<Option<u64>> {
  let Some(value) = matches.get_one::<String>(id) else {
    return Ok(None);
  };
  let number = value
    .parse::<u64>()
    .map_err(|_| Error::Invalid(format!("invalid `{id}` value `{value}`")))?;
  Ok(Some(number))
}

/// Reads a required unsigned integer that must fit a catalog `u32`.
pub(crate) fn u32_number(matches: &ArgMatches, id: &str) -> Result<Option<u64>> {
  let number = number(matches, id)?;
  match number {
    Some(value) if value > u64::from(u32::MAX) => Err(Error::Invalid(format!(
      "`{id}` value `{value}` exceeds the u32 catalog range"
    ))),
    other => Ok(other),
  }
}

/// Reads a signed integer argument.
pub(crate) fn signed_number(matches: &ArgMatches, id: &str) -> Result<Option<i64>> {
  let Some(value) = matches.get_one::<String>(id) else {
    return Ok(None);
  };
  let number = value
    .parse::<i64>()
    .map_err(|_| Error::Invalid(format!("invalid `{id}` value `{value}`")))?;
  Ok(Some(number))
}

/// Reads whether a flag is present.
pub(crate) fn flag(matches: &ArgMatches, id: &str) -> bool {
  matches.get_flag(id)
}

/// Builds the shared `WHERE org_id = ...` filter used by billing and usage.
pub(crate) fn org_filter(matches: &ArgMatches) -> Result<String> {
  match number(matches, "org-id")? {
    Some(value) => Ok(format!(" WHERE org_id = {value}")),
    None => Ok(String::new()),
  }
}

/// Reads and validates one subcommand name.
pub(crate) fn subcommand(matches: &ArgMatches) -> Result<(&str, &ArgMatches)> {
  matches
    .subcommand()
    .ok_or_else(|| Error::Invalid(String::from("missing subcommand")))
}
