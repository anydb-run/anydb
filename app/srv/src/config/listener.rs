//! Protocol engine, peer listener, and advertised endpoint resolution and validation.

#[path = "listener/probe.rs"]
mod probe;

use std::net::SocketAddr;

use anydb_runtime_meta::{ResolvedPeerMtlsCfg, infer_net_class};
use anydb_spi_type::{
  EngineId, NetClass, NodeEndpoint, NodeEndpointSet, PlaneMask, offset_peer_addr,
};
use clap_args::clap::ArgMatches;
use hio_conn::TlsMode;
use ihash::{HashSet, HashSetExt};
pub(crate) use probe::probe_section_enabled;
#[cfg(any(feature = "dns", feature = "mail_send"))]
pub(crate) use probe::split_section_enabled;
#[cfg(feature = "dns")]
use serde::Deserialize;

use super::{
  ConfDirServicesCfg, EngineCfg, EngineFileCfg, FileCfg,
  cli::{parse_addr, parse_bool, text},
  dir_types::DEFAULT_ENDPOINT_WEIGHT,
};
use crate::{
  AnyDbConfig,
  error::{Error, Result},
  role::{NodeRole, NodeRoleCfg},
};

/// Resolves `addr`'s [`NetClass`] against explicit `endpoints` (exact or `+ port_offset`),
/// falling back to IP block inference.
pub(crate) fn resolve_endpoint_net_class(
  addr: SocketAddr,
  endpoints: Option<&NodeEndpointSet>,
  port_offset: u16,
) -> NetClass {
  if let Some(set) = endpoints {
    if let Some(ep) = set.iter().find(|ep| ep.addr == addr) {
      return ep.net_class;
    }
    if port_offset > 0
      && let Some(ep) = set
        .iter()
        .find(|ep| offset_peer_addr(ep.addr, port_offset) == addr)
    {
      return ep.net_class;
    }
  }
  infer_net_class(addr.ip())
}

/// Rejects peer mTLS credentials and `NetClass::Public` endpoints/addresses when `quic-mtls` is disabled.
pub(crate) fn ensure_plain_peer_mtls_disabled(
  addrs: &[SocketAddr],
  port_offset: u16,
  peer_mtls: Option<&ResolvedPeerMtlsCfg>,
  endpoints: Option<&NodeEndpointSet>,
) -> Result<()> {
  #[cfg(not(feature = "quic-mtls"))]
  {
    if peer_mtls.is_some() {
      return Err(Error::Invalid(String::from(
        "peer mTLS configuration (peer_ca_cert, peer_cert, peer_key) requires the `quic-mtls` feature",
      )));
    }
    if endpoints.is_some_and(|set| set.iter().any(|ep| ep.net_class == NetClass::Public))
      || addrs
        .iter()
        .any(|&addr| resolve_endpoint_net_class(addr, endpoints, port_offset) == NetClass::Public)
    {
      return Err(Error::Invalid(String::from(
        "NetClass::Public peer link requires the `quic-mtls` feature and peer mTLS credentials",
      )));
    }
  }
  #[cfg(feature = "quic-mtls")]
  // reason: parameters are only checked when quic-mtls is disabled
  let _ = (addrs, port_offset, peer_mtls, endpoints);
  Ok(())
}

/// Returns the listener configuration of `kind`.
#[must_use]
pub fn engine_cfg_of(engine_li: &[EngineCfg], kind: EngineId) -> Option<&EngineCfg> {
  engine_li.iter().find(|cfg| cfg.kind == kind)
}

impl ConfDirServicesCfg {
  /// Returns the effective peer listener list, falling back to `fallback_peer`.
  #[must_use]
  pub fn effective_peer_listen_li(&self, fallback_peer: Option<SocketAddr>) -> Vec<SocketAddr> {
    if !self.peer_listen_li.is_empty() {
      return self.peer_listen_li.clone();
    }
    fallback_peer.map_or_else(Vec::new, |addr| vec![addr])
  }

  /// Resolves the advertised endpoint set, synthesising one endpoint per effective
  /// peer listener when `node.nt` declared none.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Invalid`] when an endpoint entry or the resulting set is rejected.
  pub fn effective_advertise_endpoints(
    &self,
    fallback_peer: Option<SocketAddr>,
  ) -> Result<Option<NodeEndpointSet>> {
    if let Some(set) = &self.advertise_endpoint_li {
      return Ok(Some(set.clone()));
    }
    let mut ep_li = Vec::new();
    for (idx, addr) in self
      .effective_peer_listen_li(fallback_peer)
      .into_iter()
      .enumerate()
    {
      let class = infer_net_class(addr.ip());
      let nic_group = u8::try_from(idx).map_err(|_| {
        Error::Invalid(format!(
          "advertised endpoint index {idx} exceeds u8 nic_group limit"
        ))
      })?;
      let ep = NodeEndpoint::new(
        addr,
        class,
        PlaneMask::ALL,
        nic_group,
        DEFAULT_ENDPOINT_WEIGHT,
      )
      .map_err(|err| Error::Invalid(format!("invalid advertised endpoint: {err}")))?;
      ep_li.push(ep);
    }
    if ep_li.is_empty() {
      return Ok(None);
    }
    NodeEndpointSet::new(ep_li)
      .map(Some)
      .map_err(|err| Error::Invalid(format!("invalid advertised endpoint set: {err}")))
  }
}

fn default_engine_enabled(kind: EngineId) -> bool {
  if kind == EngineId::PG {
    return cfg!(feature = "role-sql");
  }
  // Valkey is opt-in. Other unimplemented protocols stay disabled.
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
      // Only PG defaults to enabled.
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
  if engine.tls_mode == TlsMode::Require
    && (engine.shared.tls_cert.is_none() || engine.shared.tls_key.is_none())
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
        engine.shared.tls_cert.is_some(),
        engine.shared.tls_key.is_some(),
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
  if admin_listen.port() != 0 {
    port_li.push((admin_listen.port(), "admin"));
  }
  let mut seen_peer: HashSet<SocketAddr> = HashSet::new();
  for addr in &dir_services.peer_listen_li {
    if !seen_peer.insert(*addr) {
      return Err(Error::Invalid(format!(
        "duplicate peer_listen_li address `{addr}`"
      )));
    }
  }
  if let Some(set) = &dir_services.advertise_endpoint_li {
    set
      .validate()
      .map_err(|err| Error::Invalid(format!("invalid advertise_endpoint_li: {err}")))?;
  }
  ensure_plain_peer_mtls_disabled(
    &[],
    2,
    dir_services.peer_mtls.as_ref(),
    dir_services.advertise_endpoint_li.as_ref(),
  )?;
  if dir_services.advertise_endpoint_li.is_none() {
    for addr in node
      .peer_listen
      .into_iter()
      .chain(dir_services.peer_listen_li.iter().copied())
    {
      if addr.ip().is_unspecified() {
        return Err(Error::Invalid(format!(
          "unspecified peer listener `{addr}` requires explicit advertise_endpoint_li"
        )));
      }
    }
  }
  // Distinct peer listeners may share one port as long as no other service claims it.
  // Reserve base (`peer`), object RPC (`+1`), and witness RPC (`+2`) together.
  let mut peer_port_seen: HashSet<u16> = HashSet::new();
  let peer_addr_li = node
    .peer_listen
    .into_iter()
    .chain(dir_services.peer_listen_li.iter().copied());
  for addr in peer_addr_li {
    if addr.port() == 0 || !peer_port_seen.insert(addr.port()) {
      continue;
    }
    for (offset, label) in [
      (0_u16, "peer"),
      (1_u16, "peer-obj"),
      (2_u16, "peer-witness"),
    ] {
      let port = offset_peer_addr(addr, offset).port();
      claim_port(&mut port_li, port, label, label)?;
    }
  }
  for (label, addr_opt) in [
    ("s3", node.s3_enabled.then_some(node.s3_listen).flatten()),
    (
      "s3-tls",
      dir_services
        .s3
        .as_ref()
        .and_then(|s3| s3.tls_listen)
        .filter(|_| node.s3_enabled),
    ),
    (
      "worker-http",
      node
        .enabled_role_li
        .contains(&NodeRole::Worker)
        .then_some(node.worker_http_listen)
        .flatten(),
    ),
  ] {
    if let Some(addr) = addr_opt {
      claim_port(&mut port_li, addr.port(), label, label)?;
    }
  }
  #[cfg(feature = "dns")]
  if is_service_active(node.dns_enabled, &node.enabled_role_li, NodeRole::Dns)
    && let Some(dns_nt) = dir_services.dns_nt.as_deref()
  {
    validate_dns_listener_ports(dns_nt, &mut port_li)?;
  }
  #[cfg(feature = "mail_send")]
  if is_service_active(node.mail_enabled, &node.enabled_role_li, NodeRole::Mail)
    && let Some(mail_nt) = dir_services.mail_nt.as_deref()
  {
    validate_mail_listener_ports(mail_nt, &mut port_li)?;
  }
  Ok(())
}

fn claim_port(
  port_li: &mut Vec<(u16, &'static str)>,
  port: u16,
  label: &'static str,
  subject: &str,
) -> Result<()> {
  if port == 0 {
    return Ok(());
  }
  if let Some((_, existing)) = port_li.iter().find(|(used, _)| *used == port) {
    return Err(Error::Invalid(format!(
      "{subject} listener port {port} conflicts with {existing} listener"
    )));
  }
  port_li.push((port, label));
  Ok(())
}

#[cfg(any(feature = "dns", feature = "mail_send"))]
fn is_service_active(
  explicit_flag: Option<bool>,
  enabled_role_li: &[NodeRole],
  role: NodeRole,
) -> bool {
  match explicit_flag {
    Some(flag) => flag,
    None => enabled_role_li.contains(&role),
  }
}

#[cfg(feature = "dns")]
#[derive(Default, Deserialize)]
#[serde(default)]
struct DnsRawFields {
  listen_addr: Option<String>,
  listen_port: Option<u16>,
}

#[cfg(feature = "dns")]
fn validate_dns_listener_ports(dns_nt: &str, port_li: &mut Vec<(u16, &'static str)>) -> Result<()> {
  let (_, stripped) = split_section_enabled(dns_nt, "dns.nt")?;
  let raw_fields = serde_nt::from_str::<Option<DnsRawFields>>(&stripped)
    .map_err(|err| Error::Invalid(format!("dns.nt: invalid NestedText config: {err}")))?
    .unwrap_or_default();
  let dns_cfg = anydb_dns_server::parse_dns_config(&stripped)
    .map_err(|err| Error::Invalid(format!("dns.nt: {err}")))?;
  let listen_addr = parse_addr(dns_cfg.listen_addr, "dns.nt listen_addr")?;
  let mut dns_ports = Vec::with_capacity(2);
  if listen_addr.port() != 0 {
    dns_ports.push(listen_addr.port());
  }
  if let Some(port) = raw_fields.listen_port
    && port != 0
    && !dns_ports.contains(&port)
  {
    dns_ports.push(port);
  }
  for port in dns_ports {
    claim_port(port_li, port, "dns", "dns")?;
  }
  Ok(())
}

#[cfg(feature = "mail_send")]
fn validate_mail_listener_ports(
  mail_nt: &str,
  port_li: &mut Vec<(u16, &'static str)>,
) -> Result<()> {
  let (_, stripped) = split_section_enabled(mail_nt, "mail.nt")?;
  let mail_cfg = anydb_mail_server::parse_server_config(&stripped)
    .map_err(|err| Error::Invalid(format!("mail.nt: {err}")))?;
  let mut smtp_ports = mail_cfg.port_li;
  smtp_ports.sort_unstable();
  smtp_ports.dedup();
  for port in smtp_ports {
    claim_port(port_li, port, "mail-smtp", "mail")?;
  }
  if let Some(addr) = mail_cfg.forward_http_listen {
    claim_port(
      port_li,
      addr.port(),
      "mail-forward-http",
      "mail forward_http_listen",
    )?;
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

fn engine_section(file: &FileCfg, kind: EngineId) -> Option<EngineSection<'_>> {
  match kind {
    EngineId::PG => file.pg.as_ref().map(EngineSection::from),
    EngineId::MARIADB => file.mariadb.as_ref().map(EngineSection::from),
    EngineId::ORACLE => file.oracle.as_ref().map(EngineSection::from),
    EngineId::VALKEY => file.valkey.as_ref().map(EngineSection::from),
    _ => None,
  }
}
