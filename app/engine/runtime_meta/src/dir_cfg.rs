//! Shared multi-file `.nt` configuration directory schemas and helpers (`P07`).

mod modules;

use std::{
  collections::BTreeSet,
  net::{IpAddr, SocketAddr},
  path::{Path, PathBuf},
};

use anydb_spi_type::{NetClass, NodeEndpoint, NodeEndpointSet, PlaneMask};
use hio_conn::TlsMode;
use mapped_cidr::classify_ip;
pub use modules::{
  AutoIdFileCfg, COMPACT_STAGING_SUBDIR, CompactDirCfg, CompactModuleCfg, CronDirCfg,
  DEFAULT_COMPACT_BOTTOMMOST_LEVEL, DEFAULT_COMPACT_GC_GRACE_MS, DEFAULT_COMPACT_HEARTBEAT_MS,
  DEFAULT_COMPACT_LEASE_TIMEOUT_MS, DEFAULT_COMPACT_MAX_JOB_CNT, DEFAULT_COMPACT_POLL_MS,
  NvmeFileCfg, PgDirCfg, ProtocolDirCfg, S3DirCfg, S3StorageClassDirCfg, StorageFileCfg,
  UsageFileCfg, ValkeyDirCfg, WorkerDirCfg, compact_staging_dir,
};
use serde::Deserialize;

use crate::error::{Error, PeerEndpointErr, PeerMtlsErr, Result};

/// Default multi-file configuration directory.
pub const DEFAULT_CONF_DIR: &str = "/etc/anydb";
/// Environment variable overriding [`DEFAULT_CONF_DIR`] when `--conf-dir` is omitted.
pub const ENV_CONF_DIR: &str = "ANYDB_CONF_DIR";
/// Default upper bound on `K + M` parity width unless explicitly widened.
pub const DEFAULT_EC_MAX_WIDTH: u8 = 32;
/// Hard ceiling on `K + M` parity width representable in `u8`.
pub const HARD_EC_MAX_WIDTH: u8 = u8::MAX;
/// Default erasure stripe width in bytes when omitted from a pool definition.
pub const DEFAULT_POOL_STRIPE_BYTE: usize = 65_536;
/// Default pool placement weight when omitted from a pool definition.
pub const DEFAULT_POOL_WEIGHT: u64 = 100;
/// Default storage tier assigned to newly configured object pools.
pub const DEFAULT_POOL_TIER: &str = "standard";
/// Default scheduling weight assigned to newly configured node endpoints.
pub const DEFAULT_ENDPOINT_WEIGHT: u16 = 100;

/// Resolves `--conf-dir` using precedence `CLI > ANYDB_CONF_DIR > /etc/anydb`.
#[must_use]
pub fn resolve_conf_dir(cli: Option<&Path>, env_val: Option<&str>) -> PathBuf {
  if let Some(dir) = cli.filter(|p| !p.as_os_str().is_empty()) {
    return dir.to_path_buf();
  }
  if let Some(trimmed) = env_val.map(str::trim).filter(|s| !s.is_empty()) {
    return PathBuf::from(trimmed);
  }
  PathBuf::from(DEFAULT_CONF_DIR)
}

/// Resolves `--conf-dir` from string CLI/env values using `CLI > ANYDB_CONF_DIR > /etc/anydb`.
#[must_use]
pub fn resolve_conf_dir_from(cli: Option<&str>, env_val: Option<&str>) -> PathBuf {
  resolve_conf_dir(cli.map(Path::new), env_val)
}

/// Parses a comma-separated CPU ID list such as `"1,2,3"`.
///
/// # Errors
///
/// Returns [`Error::Config`] if any non-empty element is not a valid `u16` CPU ID.
pub fn parse_pin_cpu_li(raw: &str) -> Result<Vec<u16>> {
  raw
    .split(',')
    .map(str::trim)
    .filter(|item| !item.is_empty())
    .map(|item| {
      item
        .parse::<u16>()
        .map_err(|_| Error::config(format!("invalid CPU id `{item}`")))
    })
    .collect()
}

/// Parses one socket address (`ip:port` or `[v6]:port`), trimming surrounding whitespace.
///
/// # Errors
///
/// Returns [`Error::PeerEndpoint`] when `raw` is not a valid socket address.
pub fn parse_sock(raw: &str) -> Result<SocketAddr> {
  raw
    .trim()
    .parse()
    .map_err(|_| Error::peer_endpoint(PeerEndpointErr::InvalidSocketAddr(Box::from(raw))))
}

/// Infers the reachability class of `ip` from its address block.
#[must_use]
pub fn infer_net_class(ip: IpAddr) -> NetClass {
  if classify_ip(ip).is_private_reach() {
    NetClass::Private
  } else {
    NetClass::Public
  }
}

/// Parses an explicit `net_class` label case-insensitively.
///
/// # Errors
///
/// Returns [`Error::PeerEndpoint`] when `raw` is neither `private` nor `public`.
pub fn parse_net_class(raw: &str) -> Result<NetClass> {
  match raw.trim().to_ascii_lowercase().as_str() {
    "private" => Ok(NetClass::Private),
    "public" => Ok(NetClass::Public),
    _ => Err(Error::peer_endpoint(PeerEndpointErr::UnknownNetClass(
      Box::from(raw),
    ))),
  }
}

/// Parses one traffic plane label into its [`PlaneMask`] bit.
fn parse_plane(raw: &str) -> Result<PlaneMask> {
  match raw.trim().to_ascii_lowercase().as_str() {
    "all" => Ok(PlaneMask::ALL),
    "control" => Ok(PlaneMask::CONTROL),
    "data" => Ok(PlaneMask::DATA),
    "bulk" => Ok(PlaneMask::BULK),
    _ => Err(Error::peer_endpoint(PeerEndpointErr::UnknownPlane(
      Box::from(raw),
    ))),
  }
}

/// Parses a non-empty plane label list into the union of its masks.
///
/// # Errors
///
/// Returns [`Error::PeerEndpoint`] if `list` is empty or contains an unknown plane label.
pub fn parse_plane_mask(list: &[String]) -> Result<PlaneMask> {
  if list.is_empty() {
    return Err(Error::peer_endpoint(PeerEndpointErr::EndpointPlanesEmpty));
  }
  let mut mask = PlaneMask::EMPTY;
  for raw in list {
    mask = mask.union(parse_plane(raw)?);
  }
  Ok(mask)
}

/// Parses a transport security mode (`disabled`, `allow`, or `require`).
///
/// # Errors
///
/// Returns [`Error::Config`] for any unrecognized TLS mode string.
pub fn parse_tls_mode(raw: &str) -> Result<TlsMode> {
  match raw.trim() {
    "disabled" => Ok(TlsMode::Disabled),
    "allow" => Ok(TlsMode::Allow),
    "require" => Ok(TlsMode::Require),
    other => Err(Error::config(format!("unknown tls mode `{other}`"))),
  }
}

/// Parses and validates an erasure-coding specification formatted as `K+M`.
///
/// Accepts `1+0` (direct/single copy) and `K+M` with `K >= 1` up to `K + M <= 32`
/// by default, or `<= 255` when `allow_wide_ec` is explicitly enabled.
///
/// # Errors
///
/// Returns [`Error::Config`] on malformed syntax, `K == 0`, arithmetic overflow,
/// or width exceeding the active cap.
pub fn parse_ec_km(raw: &str, allow_wide_ec: bool) -> Result<(u8, u8)> {
  let trimmed = raw.trim();
  let (k_str, m_str) = trimmed
    .split_once('+')
    .ok_or_else(|| Error::config(format!("invalid ec `{raw}`: expected `K+M`")))?;
  if m_str.contains('+') {
    return Err(Error::config(format!(
      "invalid ec `{raw}`: expected single `+` separator"
    )));
  }
  let ec_k = k_str
    .trim()
    .parse::<u16>()
    .map_err(|_| Error::config(format!("invalid ec data shard count in `{raw}`")))?;
  let ec_m = m_str
    .trim()
    .parse::<u16>()
    .map_err(|_| Error::config(format!("invalid ec parity shard count in `{raw}`")))?;
  if ec_k == 0 {
    return Err(Error::config(format!(
      "invalid ec `{raw}`: data shard count K must be at least 1"
    )));
  }
  let total = ec_k
    .checked_add(ec_m)
    .ok_or_else(|| Error::config(format!("invalid ec `{raw}`: K+M overflow")))?;
  let hard_cap = u16::from(HARD_EC_MAX_WIDTH);
  if total > hard_cap {
    return Err(Error::config(format!(
      "invalid ec `{raw}`: K+M={total} exceeds hard limit {hard_cap}"
    )));
  }
  let default_cap = u16::from(DEFAULT_EC_MAX_WIDTH);
  if !allow_wide_ec && total > default_cap {
    return Err(Error::config(format!(
      "invalid ec `{raw}`: K+M={total} exceeds default limit {default_cap} without allow_wide_ec: true"
    )));
  }
  let k_u8 =
    u8::try_from(ec_k).map_err(|_| Error::config(format!("invalid ec `{raw}`: K exceeds u8")))?;
  let m_u8 =
    u8::try_from(ec_m).map_err(|_| Error::config(format!("invalid ec `{raw}`: M exceeds u8")))?;
  Ok((k_u8, m_u8))
}

/// Nested TLS block usable inside `node.nt` and per-module `.nt` files.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TlsSectionCfg {
  /// TLS requirement level (`disabled`, `allow`, `require`).
  pub mode: Option<String>,
  /// Path to the PEM certificate chain.
  pub cert: Option<String>,
  /// Path to the PEM private key.
  pub key: Option<String>,
  /// Path to the CA certificate bundle verifying inter-node mTLS peers.
  pub peer_ca_cert: Option<String>,
  /// Path to the node's own mTLS certificate chain for inter-node QUIC.
  pub peer_cert: Option<String>,
  /// Path to the node's own mTLS private key for inter-node QUIC.
  pub peer_key: Option<String>,
}

/// Resolved inter-node mTLS credential triplet for cross-DC / cross-AZ QUIC links.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResolvedPeerMtlsCfg {
  /// Effective CA certificate path validating remote cluster peers.
  pub peer_ca_cert: PathBuf,
  /// Effective local node mTLS certificate chain path.
  pub peer_cert: PathBuf,
  /// Effective local node mTLS private key path.
  pub peer_key: PathBuf,
}

fn clean_opt_path(raw: Option<&str>, field: &'static str, scope: &str) -> Result<Option<PathBuf>> {
  match raw {
    Some(val) => {
      let trimmed = val.trim();
      if trimmed.is_empty() {
        return Err(Error::peer_mtls(PeerMtlsErr::EmptyField {
          scope: Box::from(scope),
          field,
        }));
      }
      Ok(Some(PathBuf::from(trimmed)))
    }
    None => Ok(None),
  }
}

impl TlsSectionCfg {
  /// Resolves and validates the optional inter-node mTLS credential triplet
  /// (`peer_ca_cert`, `peer_cert`, `peer_key`).
  ///
  /// When `require_triplet` is `false` and all three fields are omitted, returns `Ok(None)`.
  /// Setting any partial subset, any blank path, or omitting the triplet when
  /// `require_triplet` is `true` returns [`Error::PeerMtls`].
  ///
  /// # Errors
  ///
  /// Returns [`Error::PeerMtls`] if peer mTLS credentials are partial, empty, or missing
  /// when required.
  pub fn resolve_peer_mtls_with(
    &self,
    require_triplet: bool,
    scope: &str,
  ) -> Result<Option<ResolvedPeerMtlsCfg>> {
    let ca = clean_opt_path(self.peer_ca_cert.as_deref(), "peer_ca_cert", scope)?;
    let cert = clean_opt_path(self.peer_cert.as_deref(), "peer_cert", scope)?;
    let key = clean_opt_path(self.peer_key.as_deref(), "peer_key", scope)?;
    match (ca, cert, key) {
      (None, None, None) => {
        if require_triplet {
          return Err(Error::peer_mtls(PeerMtlsErr::MissingTriplet {
            scope: Box::from(scope),
          }));
        }
        Ok(None)
      }
      (Some(peer_ca_cert), Some(peer_cert), Some(peer_key)) => Ok(Some(ResolvedPeerMtlsCfg {
        peer_ca_cert,
        peer_cert,
        peer_key,
      })),
      _ => Err(Error::peer_mtls(PeerMtlsErr::IncompleteTriplet {
        scope: Box::from(scope),
      })),
    }
  }

  /// Resolves the optional inter-node mTLS credential triplet when any field is configured.
  ///
  /// # Errors
  ///
  /// Returns [`Error::PeerMtls`] if only a subset of the triplet or an empty path is configured.
  pub fn resolve_peer_mtls(&self, scope: &str) -> Result<Option<ResolvedPeerMtlsCfg>> {
    self.resolve_peer_mtls_with(false, scope)
  }
}

/// Resolved TLS settings after inheriting `node.nt` defaults and per-module overrides.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResolvedTlsCfg {
  /// Effective TLS requirement level.
  pub mode: TlsMode,
  /// Effective PEM certificate path.
  pub cert: Option<PathBuf>,
  /// Effective PEM private key path.
  pub key: Option<PathBuf>,
}

impl ResolvedTlsCfg {
  /// Resolves an optional module TLS override on top of `base`, enforcing cert/key
  /// presence when TLS listeners or `require` mode are configured.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Config`] if `mode` is invalid, required TLS credentials are missing,
  /// or any inter-node mTLS triplet in `over` is partial or empty.
  pub fn resolve_with(
    base: &Self,
    over: Option<&TlsSectionCfg>,
    has_tls_listen: bool,
    scope: &str,
  ) -> Result<Self> {
    if let Some(section) = over {
      let _ = section.resolve_peer_mtls(scope)?;
    }
    let mode = match over.and_then(|s| s.mode.as_deref()) {
      Some(raw) => parse_tls_mode(raw)?,
      None => base.mode,
    };
    let cert = over
      .and_then(|s| s.cert.as_ref())
      .map(PathBuf::from)
      .or_else(|| base.cert.clone());
    let key = over
      .and_then(|s| s.key.as_ref())
      .map(PathBuf::from)
      .or_else(|| base.key.clone());

    if has_tls_listen && mode == TlsMode::Disabled {
      return Err(Error::config(format!(
        "{scope} tls_listen requires tls mode `allow` or `require`"
      )));
    }
    if (has_tls_listen || mode == TlsMode::Require) && (cert.is_none() || key.is_none()) {
      return Err(Error::config(format!(
        "{scope} TLS configuration requires both cert and key"
      )));
    }
    Ok(Self { mode, cert, key })
  }
}

/// One multi-plane peer endpoint declared in `node.nt`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EndpointDirCfg {
  /// Endpoint socket address (`ip:port` or `[v6]:port`).
  pub addr: String,
  /// Reachability class (`private` or `public`); inferred from `addr` when omitted.
  pub net_class: Option<String>,
  /// Traffic planes served (`control`, `data`, `bulk`, `all`); defaults to all planes.
  pub planes: Option<Vec<String>>,
  /// Physical NIC fault-domain group identifier.
  pub nic_group: Option<u8>,
  /// Relative scheduling weight, strictly positive.
  pub weight: Option<u16>,
}

impl EndpointDirCfg {
  /// Resolves this entry into a validated [`NodeEndpoint`].
  ///
  /// # Errors
  ///
  /// Returns [`Error::PeerEndpoint`] if `addr`, `net_class`, `planes`, or endpoint invariants fail.
  pub fn resolve(&self) -> Result<NodeEndpoint> {
    let addr = parse_sock(&self.addr)?;
    let net_class = match self.net_class.as_deref() {
      Some(raw) => parse_net_class(raw)?,
      None => infer_net_class(addr.ip()),
    };
    let plane = match self.planes.as_deref() {
      Some(list) => parse_plane_mask(list)?,
      None => PlaneMask::ALL,
    };
    let (nic_group, weight) = (
      self.nic_group.unwrap_or(0),
      self.weight.unwrap_or(DEFAULT_ENDPOINT_WEIGHT),
    );
    NodeEndpoint::new(addr, net_class, plane, nic_group, weight).map_err(|err| {
      Error::peer_endpoint(PeerEndpointErr::InvalidEndpoint {
        addr: Box::from(self.addr.as_str()),
        detail: Box::from(err.to_string()),
      })
    })
  }
}

/// Consensus and cluster-membership sub-section inside `node.nt`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ConsensusDirCfg {
  /// Globally unique non-zero consensus cluster identifier.
  pub cluster_id: Option<u64>,
  /// Seed endpoint list for cluster bootstrap or join.
  pub seed_li: Option<Vec<String>>,
  /// Witness endpoint list (`node_id@ip:port` or `ip:port`).
  pub witness_li: Option<Vec<String>>,
  /// Consensus peer list (`node_id@ip:port`).
  pub consensus_peer_li: Option<Vec<String>>,
  /// Whether this node starts as a non-voting consensus learner.
  pub learner: Option<bool>,
  /// Authority lease TTL in milliseconds.
  pub lease_ttl_ms: Option<u64>,
  /// Consensus heartbeat interval in milliseconds.
  pub heartbeat_ms: Option<u64>,
  /// Consensus election timeout in milliseconds.
  pub election_timeout_ms: Option<u64>,
  /// Initial shard count allocated during bootstrap.
  pub shard_count: Option<u32>,
  /// Explicit shard identifiers hosted at startup.
  pub init_shard_li: Option<Vec<u64>>,
}

/// Nested `.nt` keys of the `pgcrypto` plugin section.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PgCryptoFileCfg {
  /// Highest bcrypt cost accepted by `crypt` and `gen_salt`.
  pub max_bf_round: Option<u32>,
  /// Highest rounds accepted by the SHA and DES crypt families.
  pub max_sha_round: Option<u32>,
  /// Highest OpenPGP S2K iteration byte count accepted on derivation.
  pub max_s2k_iter: Option<u32>,
}

/// Nested `.nt` keys of the node-level plugin configuration section.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PluginFileCfg {
  /// Node-level `pgcrypto` compute budget.
  pub pgcrypto: Option<PgCryptoFileCfg>,
}

/// Required `node.nt` configuration shared by `anydbd` and `anydb-compactd`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct NodeDirCfg {
  /// Unique cluster node identifier (numeric for `anydbd`, non-empty text or integer for `anydb-compactd`).
  pub node_id: Option<String>,
  /// Worker core count.
  pub worker_core_cnt: Option<usize>,
  /// Comma-separated CPU core pins for worker threads (`"1,2,3"`).
  pub pin_cpu_li: Option<String>,
  /// Local data directory.
  pub data_dir: Option<String>,
  /// Logical isolation prefix shared by every engine.
  pub keyspace_prefix: Option<String>,
  /// Admin HTTP listener address.
  pub admin_listen: Option<String>,
  /// Local admin Unix socket path (`init` / `recover-root`).
  pub admin_uds: Option<String>,
  /// Node HMAC signing key path.
  pub node_key: Option<String>,
  /// Local protocol Unix socket directory.
  pub uds_dir: Option<String>,
  /// Inter-node consensus/replication listener address.
  pub peer_listen: Option<String>,
  /// Additional inter-node listener addresses (`ip:port` list).
  pub peer_listen_li: Option<Vec<String>>,
  /// Advertised multi-plane endpoints of this node.
  pub advertise_endpoint_li: Option<Vec<EndpointDirCfg>>,
  /// Comma-separated cluster peer endpoints.
  pub peer_endpoint_li: Option<String>,
  /// Nested shared TLS settings inherited by role `.nt` files unless overridden.
  pub tls: Option<TlsSectionCfg>,
  /// Top-level TLS mode alias in `node.nt`.
  pub tls_mode: Option<String>,
  /// Top-level TLS certificate alias in `node.nt`.
  pub tls_cert: Option<String>,
  /// Top-level TLS private key alias in `node.nt`.
  pub tls_key: Option<String>,
  /// Optional embedded consensus and shard bootstrap settings.
  pub consensus: Option<ConsensusDirCfg>,
  /// Storage runtime settings.
  pub storage: Option<StorageFileCfg>,
  /// Auto-increment cache tuning.
  pub autoid: Option<AutoIdFileCfg>,
  /// Usage flush intervals and retention windows.
  pub usage: Option<UsageFileCfg>,
  /// Graceful drain window in milliseconds.
  pub shutdown_grace_ms: Option<u64>,
  /// Explicit KV role enable override when no explicit `--roles` list is passed.
  pub kv_enabled: Option<bool>,
  /// Explicit consensus role enable override when no explicit `--roles` list is passed.
  pub consensus_enabled: Option<bool>,
  /// Peer KV endpoints for cross-node routing.
  pub kv_peer_li: Option<Vec<String>>,
  /// Peer object-store endpoints.
  pub obj_peer_li: Option<Vec<String>>,
  /// Node-level plugin configuration.
  pub plugin: Option<PluginFileCfg>,
}

/// Resolves one `node.nt` endpoint list field into a validated set.
fn resolve_endpoint_set(list: Option<&[EndpointDirCfg]>) -> Result<Option<NodeEndpointSet>> {
  let Some(list) = list else {
    return Ok(None);
  };
  if list.is_empty() {
    return Err(Error::peer_endpoint(
      PeerEndpointErr::AdvertiseEndpointLiEmpty,
    ));
  }
  let ep_li = list
    .iter()
    .map(EndpointDirCfg::resolve)
    .collect::<Result<Vec<_>>>()?;
  NodeEndpointSet::new(ep_li).map(Some).map_err(|err| {
    Error::peer_endpoint(PeerEndpointErr::InvalidEndpointSet(Box::from(
      err.to_string(),
    )))
  })
}

impl NodeDirCfg {
  /// Parses `node_id` as a `u32` when present, returning `None` if omitted.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Config`] if `node_id` is present but not a valid `u32`.
  pub fn parse_node_id_u32(&self) -> Result<Option<u32>> {
    self
      .node_id
      .as_deref()
      .map(|raw| {
        let trimmed = raw.trim();
        trimmed
          .parse::<u32>()
          .map_err(|_| Error::config(format!("node.nt invalid node_id `{raw}`")))
      })
      .transpose()
  }

  /// Resolves peer listeners and the advertised endpoint set of this node.
  ///
  /// # Errors
  ///
  /// Returns [`Error::PeerEndpoint`] when listener addresses or endpoint sets are empty,
  /// duplicated, malformed, or conflicting.
  pub fn resolve_peer_endpoints(
    &self,
  ) -> Result<(Option<String>, Vec<SocketAddr>, Option<NodeEndpointSet>)> {
    let extra_li = match self.peer_listen_li.as_deref() {
      Some([]) => {
        return Err(Error::peer_endpoint(PeerEndpointErr::PeerListenLiEmpty));
      }
      Some(raw_li) => raw_li
        .iter()
        .map(|raw| parse_sock(raw))
        .collect::<Result<Vec<_>>>()?,
      None => Vec::new(),
    };
    if extra_li
      .iter()
      .enumerate()
      .any(|(i, a)| extra_li[..i].contains(a))
    {
      return Err(Error::peer_endpoint(PeerEndpointErr::PeerListenLiDuplicate));
    }
    let mut listen_li: Vec<SocketAddr> = Vec::with_capacity(extra_li.len() + 1);
    if let Some(raw) = self.peer_listen.as_deref() {
      listen_li.push(parse_sock(raw)?);
    }
    for addr in extra_li {
      if !listen_li.contains(&addr) {
        listen_li.push(addr);
      }
    }
    let primary = self
      .peer_listen
      .as_deref()
      .map(|raw| raw.trim().to_owned())
      .or_else(|| listen_li.first().map(ToString::to_string));
    let endpoint_set = resolve_endpoint_set(self.advertise_endpoint_li.as_deref())?;
    Ok((primary, listen_li, endpoint_set))
  }

  /// Resolves optional inter-node mTLS credentials from `node.nt`'s `tls` block.
  ///
  /// Partial or blank `peer_ca_cert` / `peer_cert` / `peer_key` configurations are always
  /// rejected. When `require_for_public` is `true` and any advertised endpoint has
  /// [`NetClass::Public`], all three peer mTLS fields are mandatory.
  ///
  /// # Errors
  ///
  /// Returns [`Error::PeerEndpoint`] or [`Error::PeerMtls`] if peer endpoints are
  /// invalid, peer mTLS credentials are partial or blank, or a public-endpoint
  /// node omits required peer mTLS credentials.
  pub fn resolve_peer_mtls(&self, require_for_public: bool) -> Result<Option<ResolvedPeerMtlsCfg>> {
    let (_, _, ep_set) = self.resolve_peer_endpoints()?;
    let has_public = ep_set
      .as_ref()
      .is_some_and(|set| set.iter().any(|ep| ep.net_class == NetClass::Public));
    let require_triplet = require_for_public && has_public;
    match self.tls.as_ref() {
      Some(tls) => tls.resolve_peer_mtls_with(require_triplet, "node.nt tls"),
      None if require_triplet => Err(Error::peer_mtls(PeerMtlsErr::PublicEndpointsRequireMtls)),
      None => Ok(None),
    }
  }
}

/// One erasure-coded object storage pool inside `obj.nt`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PoolDirCfg {
  /// Pool identifier name.
  pub name: String,
  /// Erasure-coding specification `K+M` (e.g. `"1+0"`, `"1+2"`, `"4+2"`).
  pub ec: String,
  /// Allows wide erasure coding (`K + M > 32`, up to `255`).
  pub allow_wide_ec: Option<bool>,
  /// Stripe unit size in bytes.
  pub stripe_byte: Option<usize>,
  /// Relative placement weight.
  pub weight: Option<u64>,
  /// Storage tier label (defaults to `"standard"`).
  pub tier: Option<String>,
}

/// Resolved erasure-coded pool specification validated at startup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolCfg {
  /// Pool identifier name.
  pub name: String,
  /// Data shard count (`K`).
  pub ec_k: u8,
  /// Parity shard count (`M`).
  pub ec_m: u8,
  /// Stripe unit size in bytes.
  pub stripe_byte: usize,
  /// Placement weight.
  pub weight: u64,
  /// Storage tier label.
  pub tier: String,
}

/// Optional `obj.nt` configuration for physical NVMe drives and initial EC pools.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ObjDirCfg {
  /// Explicit toggle; defaults to `true` when `obj.nt` is present.
  pub enabled: Option<bool>,
  /// Local physical NVMe paths/devices.
  pub nvme_li: Option<Vec<NvmeFileCfg>>,
  /// Initial object storage pools.
  pub pool_li: Option<Vec<PoolDirCfg>>,
  /// Additional remote object endpoints.
  pub obj_peer_li: Option<Vec<String>>,
}

impl ObjDirCfg {
  /// Resolves the configured pools, NVMe disks, and remote object peers.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Config`] when a pool definition has a blank or duplicate
  /// name, a zero `stripe_byte` or `weight`, a blank `tier`, or an erasure width
  /// over its active cap; or when an NVMe entry has a blank path, sets only one
  /// of `ec_k`/`ec_m`, or requests a width its pools did not widen.
  pub fn resolve(&self) -> Result<(Vec<PoolCfg>, Vec<NvmeFileCfg>, Vec<String>)> {
    let pools = self.resolve_pool_li()?;
    let disks = self.resolve_nvme_li(&pools)?;
    let peers = self.obj_peer_li.clone().unwrap_or_default();
    Ok((pools, disks, peers))
  }

  /// Resolves and validates every `pool_li` entry in declaration order.
  fn resolve_pool_li(&self) -> Result<Vec<PoolCfg>> {
    let Some(list) = self.pool_li.as_ref() else {
      return Ok(Vec::new());
    };
    let mut seen_name_li: BTreeSet<&str> = BTreeSet::new();
    let mut pools = Vec::with_capacity(list.len());
    for pool in list {
      let name = pool.name.trim();
      if name.is_empty() {
        return Err(Error::config(
          "obj.nt pool_li entry requires a non-empty name",
        ));
      }
      if !seen_name_li.insert(name) {
        return Err(Error::config(format!(
          "obj.nt pool_li contains duplicate pool name `{name}`"
        )));
      }
      let (ec_k, ec_m) = parse_ec_km(&pool.ec, pool.allow_wide_ec.unwrap_or(false))?;
      let stripe_byte = pool.stripe_byte.unwrap_or(DEFAULT_POOL_STRIPE_BYTE);
      if stripe_byte == 0 {
        return Err(Error::config(format!(
          "obj.nt pool `{name}` stripe_byte must be greater than zero"
        )));
      }
      let weight = pool.weight.unwrap_or(DEFAULT_POOL_WEIGHT);
      if weight == 0 {
        return Err(Error::config(format!(
          "obj.nt pool `{name}` weight must be greater than zero"
        )));
      }
      let tier = match pool.tier.as_deref() {
        Some(raw) => {
          let trimmed = raw.trim();
          if trimmed.is_empty() {
            return Err(Error::config(format!(
              "obj.nt pool `{name}` tier must not be empty"
            )));
          }
          trimmed.to_owned()
        }
        None => String::from(DEFAULT_POOL_TIER),
      };
      pools.push(PoolCfg {
        name: name.to_owned(),
        ec_k,
        ec_m,
        stripe_byte,
        weight,
        tier,
      });
    }
    Ok(pools)
  }

  /// Resolves and validates every `nvme_li` entry against the resolved pools.
  fn resolve_nvme_li(&self, pools: &[PoolCfg]) -> Result<Vec<NvmeFileCfg>> {
    let Some(list) = self.nvme_li.as_ref() else {
      return Ok(Vec::new());
    };
    let mut disks = Vec::with_capacity(list.len());
    for disk in list {
      if disk.path.trim().is_empty() {
        return Err(Error::config(
          "obj.nt nvme_li entry requires a non-empty path",
        ));
      }
      match (disk.ec_k, disk.ec_m) {
        (Some(k), Some(m)) => {
          // A disk may exceed the default width only when an explicit pool
          // already widened the same `K+M` geometry.
          let allow_wide_ec = pools.iter().any(|pool| {
            pool.ec_k == k
              && pool.ec_m == m
              && usize::from(k) + usize::from(m) > usize::from(DEFAULT_EC_MAX_WIDTH)
          });
          let spec = format!("{k}+{m}");
          let _ = parse_ec_km(&spec, allow_wide_ec)?;
        }
        (Some(_), None) | (None, Some(_)) => {
          return Err(Error::config(
            "obj.nt nvme_li entry must specify both ec_k and ec_m, or omit both",
          ));
        }
        // Both omitted: the caller inherits `pool_li[0]` after resolution.
        (None, None) => {}
      }
      disks.push(disk.clone());
    }
    Ok(disks)
  }
}
