//! `anydb keyspace` subcommand.

use std::io::Write;

use clap_args::clap::ArgMatches;

use super::{flag, required_text, subcommand, write_set};
use crate::{
  cfg::GlobalCfg,
  error::{Error, Result},
  format::ResultSet,
  keyspace as ks,
};

/// Runs one keyspace subcommand.
pub async fn run<W: Write>(sub: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let (name, matches) = subcommand(sub)?;
  match name {
    "list" => {
      let info_li = ks::list(&cfg.pd).await?;
      write_set(out, cfg.format, &ks::list_result(&info_li))
    }
    "load" => {
      let name = required_text(matches, "name")?;
      let info = load_or_create(cfg, name, flag(matches, "auto-create")).await?;
      write_set(out, cfg.format, &ks::info_result(&info))
    }
    "create" => {
      let name = required_text(matches, "name")?;
      ks::create(&cfg.pd, name).await?;
      let info = ks::load(&cfg.pd, name).await?;
      match info {
        Some(info) => write_set(out, cfg.format, &ks::info_result(&info)),
        None => write_set(
          out,
          cfg.format,
          &ResultSet::text("status", vec![String::from("CREATED")]),
        ),
      }
    }
    "state" => {
      let name = required_text(matches, "name")?;
      let info = ks::load(&cfg.pd, name)
        .await?
        .ok_or_else(|| Error::KeyspaceState(format!("keyspace `{name}` does not exist")))?;
      write_set(out, cfg.format, &ks::info_result(&info))?;
      if info.is_enabled() {
        Ok(())
      } else {
        Err(Error::KeyspaceState(format!(
          "keyspace `{name}` is {}, not ENABLED",
          info.state
        )))
      }
    }
    other => Err(Error::Invalid(format!(
      "unknown keyspace subcommand `{other}`"
    ))),
  }
}

async fn load_or_create(
  cfg: &GlobalCfg,
  name: &str,
  auto_create: bool,
) -> Result<ks::KeyspaceInfo> {
  if let Some(info) = ks::load(&cfg.pd, name).await? {
    return Ok(info);
  }
  if !auto_create {
    return Err(Error::Invalid(format!(
      "keyspace `{name}` does not exist; pass --auto-create"
    )));
  }
  ks::create(&cfg.pd, name).await?;
  ks::load(&cfg.pd, name)
    .await?
    .ok_or_else(|| Error::KeyspaceState(format!("keyspace `{name}` missing after creation")))
}
