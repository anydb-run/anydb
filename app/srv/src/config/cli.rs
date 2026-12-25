//! Command-line grammar and scalar argument parsing helpers.

use core::str::FromStr;
use std::net::SocketAddr;

use clap_args::clap::{Arg, ArgMatches, Command};
use hio_conn::TlsMode;

use super::{PROJECT, VERSION};
use crate::error::{Error, Result};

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
    Arg::new("config")
      .long("config")
      .short('c')
      .num_args(1)
      .help("load a .nt configuration file"),
    Arg::new("config-dir")
      .long("config-dir")
      .num_args(1)
      .help("directory containing dns.nt, mail.nt, and service configs"),
    Arg::new("keyspace-prefix")
      .long("keyspace-prefix")
      .num_args(1)
      .help("API v2 keyspace prefix shared by every engine"),
    text_arg(
      "auto-create-keyspace",
      "register missing keyspaces on startup (true or false)",
    ),
    text_arg("data-dir", "local storage directory path"),
    text_arg(
      "peer-endpoint-li",
      "comma separated cluster peer node endpoints",
    ),
    text_arg("node-id", "globally unique compute-node identifier"),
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
      "resource-group-external",
      "QoS resource group of user traffic",
    ),
    text_arg(
      "resource-group-internal",
      "QoS resource group of internal maintenance traffic",
    ),
    text_arg(
      "roles",
      "comma separated active node roles (sql,kv,obj,s3,consensus,worker,cron,compact,dns,mail)",
    ),
    text_arg("peer-listen", "internal QUIC peer RPC listener address"),
    text_arg("s3-listen", "HTTP S3 gateway listener address"),
    text_arg("s3-enabled", "enable the S3 HTTP gateway (true or false)"),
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
  split_csv(raw)
    .map(|item| {
      item
        .parse()
        .map_err(|_| Error::Invalid(format!("invalid CPU id `{item}`")))
    })
    .collect()
}

/// Parses a listener address.
pub(super) fn parse_addr(raw: String, name: &str) -> Result<SocketAddr> {
  raw
    .parse()
    .map_err(|_| Error::Invalid(format!("invalid {name} address `{raw}`")))
}

/// Parses the transport security mode.
pub(super) fn parse_tls_mode(raw: &str) -> Result<TlsMode> {
  match raw {
    "disabled" => Ok(TlsMode::Disabled),
    "allow" => Ok(TlsMode::Allow),
    "require" => Ok(TlsMode::Require),
    other => Err(Error::Invalid(format!("unknown tls mode `{other}`"))),
  }
}

/// Splits a comma separated list, trimming empty entries without collecting.
pub(super) fn split_csv(raw: &str) -> impl Iterator<Item = &str> {
  raw
    .split(',')
    .map(str::trim)
    .filter(|item| !item.is_empty())
}
