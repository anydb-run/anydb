//! Command-line grammar and scalar argument parsing helpers.

use core::str::FromStr;
use std::{net::SocketAddr, path::PathBuf};

use clap_args::clap::{Arg, ArgAction, ArgMatches, Command};
use hio_conn::TlsMode;

use super::{PROJECT, VERSION};
use crate::{
  error::{Error, Result},
  role::NodeRole,
};

/// Parses the process arguments, returning `None` after help or version.
pub fn parse_arg() -> Option<ArgMatches> {
  clap_args::parse(PROJECT, VERSION, configure_cmd)
}

/// Builds the complete daemon command tree.
pub fn configure_cmd(cmd: Command) -> Command {
  cmd
    .about("anydb per-core shared-nothing server daemon")
    .args(daemon_arg_li())
    .args(engine_arg_li())
}

/// Builds the daemon-wide argument list.
fn daemon_arg_li() -> Vec<Arg> {
  vec![
    Arg::new("conf-dir")
      .long("conf-dir")
      .alias("config-dir")
      .num_args(1)
      .help("directory containing node.nt and optional role .nt configs"),
    Arg::new("keyspace-prefix")
      .long("keyspace-prefix")
      .num_args(1)
      .help("logical isolation prefix shared by every engine"),
    text_arg("data-dir", "local storage directory path"),
    text_arg(
      "peer-endpoint-li",
      "comma separated cluster peer node endpoints",
    ),
    text_arg("node-id", "globally unique compute-node identifier"),
    text_arg("cluster-id", "globally unique consensus cluster identifier"),
    text_arg("worker-core-cnt", "number of SQL worker cores"),
    text_arg("pin-cpu-li", "comma separated CPU ids"),
    text_arg(
      "default-org-timeout",
      "creation-time org timeout template in milliseconds (0 = unlimited)",
    ),
    text_arg("tls-mode", "disabled, allow or require"),
    text_arg("tls-cert", "server certificate path"),
    text_arg("tls-key", "server private key path"),
    text_arg("admin-listen", "admin HTTP listener address"),
    text_arg("uds-dir", "directory of the local PostgreSQL socket"),
    text_arg(
      "admin-uds",
      "local 0600 unix socket path for init and recover-root",
    ),
    text_arg(
      "node-key",
      "node private key file path for recover-root signature verification",
    ),
    text_arg("shutdown-grace-ms", "drain grace period in milliseconds"),
    text_arg("autoid-max-entry", "resident auto-increment windows"),
    text_arg("autoid-min-step", "first auto-increment step"),
    text_arg("autoid-max-step", "largest 64-bit auto-increment step"),
    text_arg("autoid-max-step-i32", "largest 32-bit auto-increment step"),
    text_arg("autoid-ttl-ms", "auto-increment window lifetime"),
    text_arg(
      "roles",
      "comma separated active node roles (sql,kv,obj,s3,consensus,worker,cron,compact,dns,mail)",
    ),
    text_arg(
      "init-raw-cluster",
      "initialize blank Linux devices for --roles obj only (32 hexadecimal cluster digits)",
    )
    .requires("init-raw-device")
    .requires("roles"),
    text_arg(
      "init-raw-device",
      "approved major:minor:bytes, repeat once per device in nvme_li order",
    )
    .action(ArgAction::Append)
    .requires("init-raw-cluster"),
    Arg::new("replace-meta-replica")
      .long("replace-meta-replica")
      .action(ArgAction::SetTrue)
      .requires("old-uuid")
      .requires("new-drive")
      .requires("confirm-replace-replica")
      .help("run offline two-phase metadata replica disk replacement and exit"),
    text_arg(
      "old-uuid",
      "32 hexadecimal digits identifying the failed metadata replica volume UUID",
    )
    .requires("replace-meta-replica"),
    text_arg(
      "new-drive",
      "directory path of the replacement drive for --replace-meta-replica",
    )
    .requires("replace-meta-replica"),
    Arg::new("confirm-replace-replica")
      .long("confirm-replace-replica")
      .action(ArgAction::SetTrue)
      .requires("replace-meta-replica")
      .help("confirm offline metadata replica replacement"),
    Arg::new("repair-raw-offline")
      .long("repair-raw-offline")
      .action(ArgAction::SetTrue)
      .requires("confirm-offline-repair")
      .requires("roles")
      .conflicts_with_all([
        "init-raw-cluster",
        "init-raw-device",
        "replace-meta-replica",
        "old-uuid",
        "new-drive",
        "confirm-replace-replica",
      ])
      .help("run offline raw volume superblock and WAL repair and exit"),
    Arg::new("confirm-offline-repair")
      .long("confirm-offline-repair")
      .action(ArgAction::SetTrue)
      .requires("repair-raw-offline")
      .help("confirm offline raw volume repair"),
    text_arg("peer-listen", "internal QUIC peer RPC listener address"),
    text_arg("s3-listen", "HTTP S3 gateway listener address"),
    text_arg("s3-enabled", "enable the S3 HTTP gateway (true or false)"),
    text_arg(
      "worker-http-listen",
      "HTTP worker fetch data-plane listener address",
    ),
    text_arg("dns-enabled", "enable the DNS server (true or false)"),
    text_arg(
      "mail-enabled",
      "enable the mail SMTP server (true or false)",
    ),
    text_arg("kv-peer-li", "comma separated remote KV RPC peer endpoints"),
    text_arg(
      "obj-peer-li",
      "comma separated remote Obj RPC peer endpoints",
    ),
  ]
}

/// Builds the per-engine `--<engine>-{enabled,plain-listen,tls-listen}` flags.
fn engine_arg_li() -> Vec<Arg> {
  vec![
    text_arg(
      "pg-enabled",
      "enable the pg protocol listener (true or false)",
    ),
    text_arg("pg-plain-listen", "plaintext pg listener address"),
    text_arg("pg-tls-listen", "dedicated TLS pg listener address"),
    text_arg(
      "mariadb-enabled",
      "enable the mariadb protocol listener (true or false)",
    ),
    text_arg("mariadb-plain-listen", "plaintext mariadb listener address"),
    text_arg(
      "mariadb-tls-listen",
      "dedicated TLS mariadb listener address",
    ),
    text_arg(
      "oracle-enabled",
      "enable the oracle protocol listener (true or false)",
    ),
    text_arg("oracle-plain-listen", "plaintext oracle listener address"),
    text_arg("oracle-tls-listen", "dedicated TLS oracle listener address"),
    text_arg(
      "valkey-enabled",
      "enable the valkey protocol listener (true or false)",
    ),
    text_arg("valkey-plain-listen", "plaintext valkey listener address"),
    text_arg("valkey-tls-listen", "dedicated TLS valkey listener address"),
  ]
}

/// Builds one value-taking argument.
fn text_arg(name: &'static str, help: &'static str) -> Arg {
  Arg::new(name).long(name).num_args(1).help(help)
}

/// Reads one text argument.
pub(super) fn text(matches: &ArgMatches, name: &str) -> Option<String> {
  matches.get_one::<String>(name).cloned()
}

/// Parses a CLI value or falls back to the file value.
pub(super) fn parse_or<T>(matches: &ArgMatches, cli: &str, file: Option<T>) -> Result<Option<T>>
where
  T: FromStr + Copy,
{
  match text(matches, cli) {
    Some(raw) => raw
      .parse()
      .map(Some)
      .map_err(|_| Error::Invalid(format!("invalid value `{raw}` for {cli}"))),
    None => Ok(file),
  }
}

/// Parses one textual boolean argument without allocating a folded copy.
pub(super) fn parse_bool(raw: &str, name: &str) -> Result<bool> {
  let value = raw.trim();
  if value.eq_ignore_ascii_case("true")
    || value.eq_ignore_ascii_case("on")
    || value.eq_ignore_ascii_case("yes")
    || value == "1"
  {
    Ok(true)
  } else if value.eq_ignore_ascii_case("false")
    || value.eq_ignore_ascii_case("off")
    || value.eq_ignore_ascii_case("no")
    || value == "0"
  {
    Ok(false)
  } else {
    Err(Error::Invalid(format!(
      "invalid boolean `{raw}` for {name}"
    )))
  }
}

/// Parses one unsigned integer argument.
pub(super) fn parse_u64(raw: &str, name: &str) -> Result<u64> {
  raw
    .parse()
    .map_err(|_| Error::Invalid(format!("invalid value `{raw}` for {name}")))
}

/// Parses a comma separated CPU list.
pub(super) fn parse_cpu_li(raw: &str) -> Result<Vec<u16>> {
  anydb_runtime_meta::parse_pin_cpu_li(raw).map_err(super::rt_to_invalid)
}

/// Parses a listener address.
pub(super) fn parse_addr(raw: String, name: &str) -> Result<SocketAddr> {
  raw
    .parse()
    .map_err(|_| Error::Invalid(format!("invalid {name} address `{raw}`")))
}

/// Parses the transport security mode.
pub(super) fn parse_tls_mode(raw: &str) -> Result<TlsMode> {
  anydb_runtime_meta::parse_tls_mode(raw).map_err(super::rt_to_invalid)
}

/// Splits a comma separated list, trimming empty entries without collecting.
pub(super) fn split_csv(raw: &str) -> impl Iterator<Item = &str> {
  raw
    .split(',')
    .map(str::trim)
    .filter(|item| !item.is_empty())
}

/// Explicit CLI request for offline two-phase metadata replica disk replacement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplaceMetaReplicaReq {
  /// Non-zero 16-byte volume UUID of the failed/missing replica slot to replace.
  pub old_uuid: [u8; 16],
  /// Directory path of the replacement drive volume.
  pub new_drive: PathBuf,
}

/// Parses `--replace-meta-replica` CLI flags, returning `Ok(None)` when absent.
///
/// # Errors
///
/// Returns [`Error::Invalid`] when flags are incomplete, unconfirmed, or malformed.
pub fn parse_replace_meta_replica(matches: &ArgMatches) -> Result<Option<ReplaceMetaReplicaReq>> {
  let enabled = matches.get_flag("replace-meta-replica");
  let old_raw = matches.get_one::<String>("old-uuid");
  let new_raw = matches.get_one::<String>("new-drive");
  let confirmed = matches.get_flag("confirm-replace-replica");
  if !enabled && old_raw.is_none() && new_raw.is_none() && !confirmed {
    return Ok(None);
  }
  if !enabled || !confirmed {
    return Err(Error::Invalid(String::from(
      "--replace-meta-replica requires --old-uuid, --new-drive, and --confirm-replace-replica",
    )));
  }
  let (Some(old_raw), Some(new_raw)) = (old_raw, new_raw) else {
    return Err(Error::Invalid(String::from(
      "--replace-meta-replica requires --old-uuid, --new-drive, and --confirm-replace-replica",
    )));
  };
  let old_uuid = u128::from_str_radix(old_raw, 16)
    .ok()
    .filter(|id| *id != 0 && old_raw.len() == 32 && old_raw.bytes().all(|c| c.is_ascii_hexdigit()))
    .ok_or_else(|| {
      Error::Invalid(String::from(
        "--old-uuid requires a nonzero 32-digit hexadecimal volume UUID",
      ))
    })?
    .to_be_bytes();
  if new_raw.trim().is_empty() {
    return Err(Error::Invalid(String::from(
      "--new-drive must be a non-empty directory path",
    )));
  }
  Ok(Some(ReplaceMetaReplicaReq {
    old_uuid,
    new_drive: PathBuf::from(new_raw),
  }))
}

/// Parses `--repair-raw-offline` CLI flags, returning `Ok(false)` when absent.
///
/// # Errors
///
/// Returns [`Error::Invalid`] when flags are unconfirmed, missing `--roles obj`,
/// or combined with incompatible initialization or replica-replacement flags.
pub fn parse_repair_raw_offline(matches: &ArgMatches) -> Result<bool> {
  let enabled = matches.get_flag("repair-raw-offline");
  let confirmed = matches.get_flag("confirm-offline-repair");
  if !enabled && !confirmed {
    return Ok(false);
  }
  if !enabled || !confirmed {
    return Err(Error::Invalid(String::from(
      "--repair-raw-offline requires --confirm-offline-repair",
    )));
  }
  if matches.get_one::<String>("init-raw-cluster").is_some()
    || matches.get_many::<String>("init-raw-device").is_some()
    || matches.get_flag("replace-meta-replica")
    || matches.get_one::<String>("old-uuid").is_some()
    || matches.get_one::<String>("new-drive").is_some()
    || matches.get_flag("confirm-replace-replica")
  {
    return Err(Error::Invalid(String::from(
      "--repair-raw-offline cannot be combined with --init-raw-cluster, --init-raw-device, or --replace-meta-replica",
    )));
  }
  let Some(roles_raw) = matches.get_one::<String>("roles") else {
    return Err(Error::Invalid(String::from(
      "--repair-raw-offline requires explicit --roles obj",
    )));
  };
  let roles = split_csv(roles_raw)
    .map(NodeRole::parse)
    .collect::<Result<Vec<_>>>()?;
  if roles != [NodeRole::Obj] {
    return Err(Error::Invalid(String::from(
      "--repair-raw-offline requires explicit --roles obj with no other roles",
    )));
  }
  Ok(true)
}
