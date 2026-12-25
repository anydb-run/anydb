//! Protocol engine listener resolution and validation.

use std::net::SocketAddr;

use anydb_runtime::AnyDbConfig;
use anydb_spi_type::EngineId;
use clap_args::clap::ArgMatches;
use hio_conn::TlsMode;

use super::{
  ConfDirServicesCfg, EngineCfg, EngineFileCfg, FileCfg, ValkeyFileCfg,
  cli::{parse_addr, parse_bool, text},
};
use crate::{
  error::{Error, Result},
  role::NodeRoleCfg,
};

/// Returns the listener configuration of `kind`.
#[must_use]
pub fn engine_cfg_of(engine_li: &[EngineCfg], kind: EngineId) -> Option<&EngineCfg> {
  engine_li.iter().find(|cfg| cfg.kind == kind)
}

fn default_engine_enabled(kind: EngineId) -> bool {
  if kind == EngineId::PG {
    return cfg!(feature = "role-sql");
  }
  // MariaDB, Oracle, and Valkey do not have compiled wire listeners yet.
  false
}

/// Resolves every protocol engine listener with CLI > file section > default.
///
/// Every listener is resolved from its engine-scoped flag and section only, so
/// a `.nt` file can never override the command line through a legacy alias.
pub(super) fn build_engine_li(matches: &ArgMatches, file: &FileCfg) -> Result<Vec<EngineCfg>> {
  let mut engine_li = Vec::with_capacity(EngineId::CORE.len());
  for kind in EngineId::CORE {
    let section = engine_section(file, kind);
    let arg = engine_arg_name(kind);
    let enabled = match text(matches, arg.enabled) {
      Some(raw) => parse_bool(&raw, arg.enabled)?,
      // Only PG (`role-sql`) has a ready wire server; unimplemented engines default off.
      None => section
        .and_then(|cfg| cfg.enabled)
        .unwrap_or_else(|| default_engine_enabled(kind)),
    };
    let default_port = kind.default_port().unwrap_or(0);
    let plain_raw = text(matches, arg.plain_listen)
      .or_else(|| section.and_then(|cfg| cfg.plain_listen).map(str::to_owned))
      .unwrap_or_else(|| format!("127.0.0.1:{default_port}"));
    let plain_listen = parse_addr(plain_raw, arg.plain_listen)?;
    let tls_raw = text(matches, arg.tls_listen)
      .or_else(|| section.and_then(|cfg| cfg.tls_listen).map(str::to_owned));
    let tls_listen = match tls_raw {
      Some(raw) => Some(parse_addr(raw, arg.tls_listen)?),
      None => None,
    };
    engine_li.push(EngineCfg {
      kind,
      enabled,
      plain_listen,
      tls_listen,
    });
  }
  Ok(engine_li)
}

/// Engine-scoped command-line argument names of one protocol engine.
struct EngineArg {
  /// `--<engine>-enabled`.
  enabled: &'static str,
  /// `--<engine>-plain-listen`.
  plain_listen: &'static str,
  /// `--<engine>-tls-listen`.
  tls_listen: &'static str,
}

/// Returns the engine-scoped argument names without building them at runtime.
fn engine_arg_name(kind: EngineId) -> EngineArg {
  match kind {
    EngineId::PG => EngineArg {
      enabled: "pg-enabled",
      plain_listen: "pg-plain-listen",
      tls_listen: "pg-tls-listen",
    },
    EngineId::MARIADB => EngineArg {
      enabled: "mariadb-enabled",
      plain_listen: "mariadb-plain-listen",
      tls_listen: "mariadb-tls-listen",
    },
    EngineId::ORACLE => EngineArg {
      enabled: "oracle-enabled",
      plain_listen: "oracle-plain-listen",
      tls_listen: "oracle-tls-listen",
    },
    _ => EngineArg {
      enabled: "valkey-enabled",
      plain_listen: "valkey-plain-listen",
      tls_listen: "valkey-tls-listen",
    },
  }
}

/// Rejects TLS listeners without material and duplicate listener ports.
pub(super) fn validate_listener_li(
  engine_li: &[EngineCfg],
  admin_listen: SocketAddr,
  engine: &AnyDbConfig,
  node: &NodeRoleCfg,
  dir_services: &ConfDirServicesCfg,
) -> Result<()> {
  if engine.tls_mode == TlsMode::Require && (engine.tls_cert.is_none() || engine.tls_key.is_none())
  {
    return Err(Error::Invalid(String::from(
      "tls_mode require needs tls_cert and tls_key",
    )));
  }
  for cfg in engine_li.iter().filter(|cfg| cfg.enabled) {
    let over_tls = match cfg.kind {
      EngineId::PG => dir_services.pg_tls.as_ref(),
      EngineId::MARIADB => dir_services.mariadb_tls.as_ref(),
      EngineId::ORACLE => dir_services.oracle_tls.as_ref(),
      EngineId::VALKEY => dir_services.valkey_tls.as_ref(),
      _ => None,
    };
    let (mode, has_cert, has_key) = match over_tls {
      Some(tls) => (tls.mode, tls.cert.is_some(), tls.key.is_some()),
      None => (
        engine.tls_mode,
        engine.tls_cert.is_some(),
        engine.tls_key.is_some(),
      ),
    };
    if cfg.tls_listen.is_some() {
      if !has_cert || !has_key {
        return Err(Error::Invalid(String::from(
          "tls_listen requires tls_cert and tls_key",
        )));
      }
      if mode == TlsMode::Disabled {
        return Err(Error::Invalid(String::from(
          "tls_listen requires tls_mode allow or require",
        )));
      }
    }
  }
  let mut port_li: Vec<(u16, &'static str)> = Vec::with_capacity(engine_li.len() * 2 + 1);
  for cfg in engine_li.iter().filter(|cfg| cfg.enabled) {
    for (name, addr) in [("plain", Some(cfg.plain_listen)), ("tls", cfg.tls_listen)] {
      let Some(addr) = addr else {
        continue;
      };
      if addr.port() == 0 {
        continue;
      }
      if port_li.iter().any(|(port, _)| *port == addr.port()) {
        return Err(Error::Invalid(format!(
          "{} {} listener port {} conflicts with another listener",
          cfg.kind.as_str().unwrap_or("open"),
          name,
          addr.port()
        )));
      }
      port_li.push((addr.port(), name));
    }
  }
  if admin_listen.port() != 0 && port_li.iter().any(|(port, _)| *port == admin_listen.port()) {
    return Err(Error::Invalid(format!(
      "admin listener port {} conflicts with an engine listener",
      admin_listen.port()
    )));
  }
  for (label, addr_opt) in [
    ("peer", node.peer_listen),
    ("s3", node.s3_enabled.then_some(node.s3_listen).flatten()),
    (
      "s3-tls",
      dir_services
        .s3
        .as_ref()
        .and_then(|s3| s3.tls_listen)
        .filter(|_| node.s3_enabled),
    ),
  ] {
    if let Some(addr) = addr_opt
      && addr.port() != 0
    {
      if addr.port() == admin_listen.port() || port_li.iter().any(|(port, _)| *port == addr.port())
      {
        return Err(Error::Invalid(format!(
          "{label} listener port {} conflicts with another listener",
          addr.port()
        )));
      }
      port_li.push((addr.port(), label));
    }
  }
  Ok(())
}

/// Borrowed listener keys shared by every engine section.
#[derive(Clone, Copy)]
struct EngineSection<'a> {
  /// Whether the listener is enabled.
  enabled: Option<bool>,
  /// Plaintext listener address.
  plain_listen: Option<&'a str>,
  /// Dedicated TLS listener address.
  tls_listen: Option<&'a str>,
}

impl<'a> From<&'a EngineFileCfg> for EngineSection<'a> {
  fn from(cfg: &'a EngineFileCfg) -> Self {
    Self {
      enabled: cfg.enabled,
      plain_listen: cfg.plain_listen.as_deref(),
      tls_listen: cfg.tls_listen.as_deref(),
    }
  }
}

impl<'a> From<&'a ValkeyFileCfg> for EngineSection<'a> {
  fn from(cfg: &'a ValkeyFileCfg) -> Self {
    Self {
      enabled: cfg.enabled,
      plain_listen: cfg.plain_listen.as_deref(),
      tls_listen: cfg.tls_listen.as_deref(),
    }
  }
}

fn engine_section(file: &FileCfg, kind: EngineId) -> Option<EngineSection<'_>> {
  match kind {
    EngineId::PG => file.pg.as_ref().map(EngineSection::from),
    EngineId::MARIADB => file.mariadb.as_ref().map(EngineSection::from),
    EngineId::ORACLE => file.oracle.as_ref().map(EngineSection::from),
    EngineId::VALKEY => file.valkey.as_ref().map(EngineSection::from),
    _ => None,
  }
}
