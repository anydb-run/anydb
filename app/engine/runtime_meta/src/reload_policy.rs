//! Shared SIGHUP whitelist reload policy and immutable structural field guard (`P07`).

use core::fmt;

use thiserror::Error;

use crate::dir_cfg::{
  CompactDirCfg, ConsensusDirCfg, CronDirCfg, DEFAULT_POOL_STRIPE_BYTE, DEFAULT_POOL_TIER,
  DEFAULT_POOL_WEIGHT, NodeDirCfg, NvmeFileCfg, ObjDirCfg, PgDirCfg, PoolDirCfg, ProtocolDirCfg,
  S3DirCfg, ValkeyDirCfg, WorkerDirCfg, parse_pin_cpu_li,
};

/// Structural configuration field that cannot be modified across a SIGHUP reload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImmutableField {
  /// Node identity (`node.nt node_id`).
  NodeId,
  /// Logical keyspace isolation prefix (`node.nt keyspace_prefix`).
  KeyspacePrefix,
  /// Local storage data directory (`node.nt data_dir` / `storage.data_dir`).
  DataDir,
  /// Local admin Unix socket path (`node.nt admin_uds`).
  AdminUds,
  /// Node HMAC signing key path (`node.nt node_key`).
  NodeKey,
  /// Local Unix socket directory (`node.nt uds_dir`).
  UdsDir,
  /// Primary peer listener address (`node.nt peer_listen`).
  PeerListen,
  /// Multi-channel peer listener list (`node.nt peer_listen_li`).
  PeerListenLi,
  /// Advertised multi-plane endpoint set (`node.nt advertise_endpoint_li`).
  AdvertiseEndpointLi,
  /// Worker core count (`node.nt worker_core_cnt`).
  WorkerCoreCnt,
  /// Pinned worker CPU list (`node.nt pin_cpu_li`).
  PinCpuLi,
  /// KV role enable toggle (`node.nt kv_enabled`).
  KvEnabled,
  /// Consensus role enable toggle (`node.nt consensus_enabled`).
  ConsensusEnabled,
  /// Consensus cluster identifier (`node.nt consensus.cluster_id`).
  ConsensusClusterId,
  /// Consensus shard count (`node.nt consensus.shard_count`).
  ConsensusShardCount,
  /// Consensus bootstrap shard list (`node.nt consensus.init_shard_li`).
  ConsensusInitShardLi,
  /// Consensus peer membership list (`node.nt consensus.consensus_peer_li`).
  ConsensusPeerLi,
  /// Consensus witness membership list (`node.nt consensus.witness_li`).
  ConsensusWitnessLi,
  /// Consensus learner flag (`node.nt consensus.learner`).
  ConsensusLearner,
  /// Consensus election timeout (`node.nt consensus.election_timeout_ms`).
  ConsensusElectionTimeoutMs,
  /// Physical NVMe device list (`obj.nt nvme_li`).
  ObjNvmeLi,
  /// Erasure-coded pool list (`obj.nt pool_li`).
  ObjPoolLi,
  /// Erasure-coding `K+M` geometry (`obj.nt pool_li.ec`).
  ObjPoolEc,
  /// Erasure stripe width (`obj.nt pool_li.stripe_byte`).
  ObjPoolStripeByte,
  /// Storage tier label (`obj.nt pool_li.tier`).
  ObjPoolTier,
  /// Compiled role enable toggle (`<role>.enabled` or file presence).
  RoleToggle(&'static str),
  /// Protocol listener address binding (`<module>.{listen,plain_listen,tls_listen,uds_dir}`).
  ModuleListener(&'static str),
  /// Compaction scratch directory (`compact.nt work_dir`).
  CompactWorkDir,
  /// S3 storage class pool/EC bindings (`s3.nt storage_class_li`).
  S3StorageClassLi,
}

impl fmt::Display for ImmutableField {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::NodeId => f.write_str("node_id"),
      Self::KeyspacePrefix => f.write_str("keyspace_prefix"),
      Self::DataDir => f.write_str("data_dir"),
      Self::AdminUds => f.write_str("admin_uds"),
      Self::NodeKey => f.write_str("node_key"),
      Self::UdsDir => f.write_str("uds_dir"),
      Self::PeerListen => f.write_str("peer_listen"),
      Self::PeerListenLi => f.write_str("peer_listen_li"),
      Self::AdvertiseEndpointLi => f.write_str("advertise_endpoint_li"),
      Self::WorkerCoreCnt => f.write_str("worker_core_cnt"),
      Self::PinCpuLi => f.write_str("pin_cpu_li"),
      Self::KvEnabled => f.write_str("kv_enabled"),
      Self::ConsensusEnabled => f.write_str("consensus_enabled"),
      Self::ConsensusClusterId => f.write_str("consensus.cluster_id"),
      Self::ConsensusShardCount => f.write_str("consensus.shard_count"),
      Self::ConsensusInitShardLi => f.write_str("consensus.init_shard_li"),
      Self::ConsensusPeerLi => f.write_str("consensus.consensus_peer_li"),
      Self::ConsensusWitnessLi => f.write_str("consensus.witness_li"),
      Self::ConsensusLearner => f.write_str("consensus.learner"),
      Self::ConsensusElectionTimeoutMs => f.write_str("consensus.election_timeout_ms"),
      Self::ObjNvmeLi => f.write_str("obj.nvme_li"),
      Self::ObjPoolLi => f.write_str("obj.pool_li"),
      Self::ObjPoolEc => f.write_str("obj.pool_li.ec"),
      Self::ObjPoolStripeByte => f.write_str("obj.pool_li.stripe_byte"),
      Self::ObjPoolTier => f.write_str("obj.pool_li.tier"),
      Self::RoleToggle(role) => write!(f, "{role}.enabled"),
      Self::ModuleListener(field) => f.write_str(field),
      Self::CompactWorkDir => f.write_str("compact.work_dir"),
      Self::S3StorageClassLi => f.write_str("s3.storage_class_li"),
    }
  }
}

/// Typed error returned when a SIGHUP reload attempts to change an immutable structural field.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ReloadPolicyErr {
  /// At least one immutable structural field differs between baseline and candidate configs.
  #[error("SIGHUP reload rejected: immutable structural field `{field}` modified ({detail})")]
  ImmutableFieldChanged {
    /// Immutable structural field that was altered.
    field: ImmutableField,
    /// Diagnostic detail describing the mismatch.
    detail: String,
  },
}

fn reject(field: ImmutableField, detail: impl Into<String>) -> ReloadPolicyErr {
  ReloadPolicyErr::ImmutableFieldChanged {
    field,
    detail: detail.into(),
  }
}

fn norm_opt(val: Option<&str>) -> Option<&str> {
  val.map(str::trim).filter(|s| !s.is_empty())
}

fn norm_vec(val: Option<&[String]>) -> Vec<&str> {
  val
    .map(|items| items.iter().map(|s| s.trim()).collect())
    .unwrap_or_default()
}

fn effective_data_dir(node: &NodeDirCfg) -> Option<&str> {
  norm_opt(node.data_dir.as_deref()).or_else(|| {
    node
      .storage
      .as_ref()
      .and_then(|storage| norm_opt(storage.data_dir.as_deref()))
  })
}

fn effective_consensus_enabled(node: &NodeDirCfg) -> bool {
  node.consensus_enabled.unwrap_or(node.consensus.is_some())
}

fn effective_pin_cpus(node: &NodeDirCfg) -> Result<Vec<u16>, Option<&str>> {
  match norm_opt(node.pin_cpu_li.as_deref()) {
    Some(raw) => parse_pin_cpu_li(raw).map_err(|_| Some(raw)),
    None => Ok(Vec::new()),
  }
}

fn validate_consensus_reload(
  prev: Option<&ConsensusDirCfg>,
  next: Option<&ConsensusDirCfg>,
) -> Result<(), ReloadPolicyErr> {
  let empty = ConsensusDirCfg::default();
  let a = prev.unwrap_or(&empty);
  let b = next.unwrap_or(&empty);
  let ConsensusDirCfg {
    cluster_id: a_cluster_id,
    seed_li: _a_seed_li,
    witness_li: a_witness_li,
    consensus_peer_li: a_peer_li,
    learner: a_learner,
    lease_ttl_ms: _a_lease_ttl_ms,
    heartbeat_ms: _a_heartbeat_ms,
    election_timeout_ms: a_election_timeout_ms,
    shard_count: a_shard_count,
    init_shard_li: a_init_shard_li,
  } = a;
  let ConsensusDirCfg {
    cluster_id: b_cluster_id,
    seed_li: _b_seed_li,
    witness_li: b_witness_li,
    consensus_peer_li: b_peer_li,
    learner: b_learner,
    lease_ttl_ms: _b_lease_ttl_ms,
    heartbeat_ms: _b_heartbeat_ms,
    election_timeout_ms: b_election_timeout_ms,
    shard_count: b_shard_count,
    init_shard_li: b_init_shard_li,
  } = b;

  if a_cluster_id != b_cluster_id {
    return Err(reject(
      ImmutableField::ConsensusClusterId,
      format!("{a_cluster_id:?} -> {b_cluster_id:?}"),
    ));
  }
  if a_shard_count != b_shard_count {
    return Err(reject(
      ImmutableField::ConsensusShardCount,
      format!("{a_shard_count:?} -> {b_shard_count:?}"),
    ));
  }
  if a_init_shard_li != b_init_shard_li {
    return Err(reject(
      ImmutableField::ConsensusInitShardLi,
      "init_shard_li changed",
    ));
  }
  if norm_vec(a_peer_li.as_deref()) != norm_vec(b_peer_li.as_deref()) {
    return Err(reject(
      ImmutableField::ConsensusPeerLi,
      "consensus_peer_li changed",
    ));
  }
  if norm_vec(a_witness_li.as_deref()) != norm_vec(b_witness_li.as_deref()) {
    return Err(reject(
      ImmutableField::ConsensusWitnessLi,
      "witness_li changed",
    ));
  }
  if a_learner != b_learner {
    return Err(reject(
      ImmutableField::ConsensusLearner,
      format!("{a_learner:?} -> {b_learner:?}"),
    ));
  }
  if a_election_timeout_ms != b_election_timeout_ms {
    return Err(reject(
      ImmutableField::ConsensusElectionTimeoutMs,
      format!("{a_election_timeout_ms:?} -> {b_election_timeout_ms:?}"),
    ));
  }
  Ok(())
}

/// Validates that `next` modifies only whitelisted hot-reloadable tuning fields in `node.nt`.
///
/// # Errors
///
/// Returns [`ReloadPolicyErr::ImmutableFieldChanged`] if any structural identity, path,
/// listener, core/CPU pinning, role toggle, or consensus membership field changed.
pub fn validate_node_reload(prev: &NodeDirCfg, next: &NodeDirCfg) -> Result<(), ReloadPolicyErr> {
  let NodeDirCfg {
    node_id: a_node_id,
    worker_core_cnt: a_cores,
    pin_cpu_li: _,
    data_dir: a_data_dir,
    keyspace_prefix: a_keyspace,
    admin_listen: _,
    admin_uds: a_admin_uds,
    node_key: a_node_key,
    uds_dir: a_uds_dir,
    peer_listen: a_peer_listen,
    peer_listen_li: a_peer_listen_li,
    advertise_endpoint_li: _,
    peer_endpoint_li: _,
    tls: _,
    tls_mode: _,
    tls_cert: _,
    tls_key: _,
    consensus: a_consensus,
    storage: a_storage,
    autoid: _,
    usage: _,
    shutdown_grace_ms: _,
    kv_enabled: a_kv_enabled,
    consensus_enabled: a_consensus_enabled,
    kv_peer_li: _,
    obj_peer_li: _,
    plugin: _,
  } = prev;
  let NodeDirCfg {
    node_id: b_node_id,
    worker_core_cnt: b_cores,
    pin_cpu_li: _,
    data_dir: b_data_dir,
    keyspace_prefix: b_keyspace,
    admin_listen: _,
    admin_uds: b_admin_uds,
    node_key: b_node_key,
    uds_dir: b_uds_dir,
    peer_listen: b_peer_listen,
    peer_listen_li: b_peer_listen_li,
    advertise_endpoint_li: _,
    peer_endpoint_li: _,
    tls: _,
    tls_mode: _,
    tls_cert: _,
    tls_key: _,
    consensus: b_consensus,
    storage: b_storage,
    autoid: _,
    usage: _,
    shutdown_grace_ms: _,
    kv_enabled: b_kv_enabled,
    consensus_enabled: b_consensus_enabled,
    kv_peer_li: _,
    obj_peer_li: _,
    plugin: _,
  } = next;

  if norm_opt(a_node_id.as_deref()) != norm_opt(b_node_id.as_deref()) {
    return Err(reject(
      ImmutableField::NodeId,
      format!("{a_node_id:?} -> {b_node_id:?}"),
    ));
  }
  if norm_opt(a_keyspace.as_deref()) != norm_opt(b_keyspace.as_deref()) {
    return Err(reject(
      ImmutableField::KeyspacePrefix,
      format!("{a_keyspace:?} -> {b_keyspace:?}"),
    ));
  }
  let a_storage_dir = a_storage
    .as_ref()
    .and_then(|s| norm_opt(s.data_dir.as_deref()));
  let b_storage_dir = b_storage
    .as_ref()
    .and_then(|s| norm_opt(s.data_dir.as_deref()));
  if effective_data_dir(prev) != effective_data_dir(next)
    || norm_opt(a_data_dir.as_deref()) != norm_opt(b_data_dir.as_deref())
    || a_storage_dir != b_storage_dir
  {
    return Err(reject(
      ImmutableField::DataDir,
      format!(
        "{:?} -> {:?}",
        effective_data_dir(prev),
        effective_data_dir(next)
      ),
    ));
  }
  if norm_opt(a_admin_uds.as_deref()) != norm_opt(b_admin_uds.as_deref()) {
    return Err(reject(
      ImmutableField::AdminUds,
      format!("{a_admin_uds:?} -> {b_admin_uds:?}"),
    ));
  }
  if norm_opt(a_node_key.as_deref()) != norm_opt(b_node_key.as_deref()) {
    return Err(reject(
      ImmutableField::NodeKey,
      format!("{a_node_key:?} -> {b_node_key:?}"),
    ));
  }
  if norm_opt(a_uds_dir.as_deref()) != norm_opt(b_uds_dir.as_deref()) {
    return Err(reject(
      ImmutableField::UdsDir,
      format!("{a_uds_dir:?} -> {b_uds_dir:?}"),
    ));
  }
  if norm_opt(a_peer_listen.as_deref()) != norm_opt(b_peer_listen.as_deref()) {
    return Err(reject(
      ImmutableField::PeerListen,
      format!("{a_peer_listen:?} -> {b_peer_listen:?}"),
    ));
  }
  if norm_vec(a_peer_listen_li.as_deref()) != norm_vec(b_peer_listen_li.as_deref()) {
    return Err(reject(
      ImmutableField::PeerListenLi,
      "peer_listen_li changed",
    ));
  }
  let prev_eps = prev
    .resolve_peer_endpoints()
    .map(|(_, _, set)| set)
    .map_err(|err| reject(ImmutableField::AdvertiseEndpointLi, err.to_string()))?;
  let next_eps = next
    .resolve_peer_endpoints()
    .map(|(_, _, set)| set)
    .map_err(|err| reject(ImmutableField::AdvertiseEndpointLi, err.to_string()))?;
  if prev_eps != next_eps {
    return Err(reject(
      ImmutableField::AdvertiseEndpointLi,
      "advertised peer endpoints changed",
    ));
  }
  if a_cores != b_cores {
    return Err(reject(
      ImmutableField::WorkerCoreCnt,
      format!("{a_cores:?} -> {b_cores:?}"),
    ));
  }
  if effective_pin_cpus(prev) != effective_pin_cpus(next) {
    return Err(reject(
      ImmutableField::PinCpuLi,
      format!("{:?} -> {:?}", prev.pin_cpu_li, next.pin_cpu_li),
    ));
  }
  if a_kv_enabled != b_kv_enabled {
    return Err(reject(
      ImmutableField::KvEnabled,
      format!("{a_kv_enabled:?} -> {b_kv_enabled:?}"),
    ));
  }
  if a_consensus_enabled != b_consensus_enabled
    || effective_consensus_enabled(prev) != effective_consensus_enabled(next)
  {
    return Err(reject(
      ImmutableField::ConsensusEnabled,
      format!(
        "{} -> {}",
        effective_consensus_enabled(prev),
        effective_consensus_enabled(next)
      ),
    ));
  }
  validate_consensus_reload(a_consensus.as_ref(), b_consensus.as_ref())
}

fn norm_nvme(nvme: &NvmeFileCfg) -> (&str, Option<u64>, Option<u8>, Option<u8>) {
  (nvme.path.trim(), nvme.io_budget_cost, nvme.ec_k, nvme.ec_m)
}

fn diff_pool(prev: &PoolDirCfg, next: &PoolDirCfg) -> Result<(), ReloadPolicyErr> {
  if prev.name.trim() != next.name.trim() {
    return Err(reject(
      ImmutableField::ObjPoolLi,
      format!("pool name `{}` -> `{}`", prev.name, next.name),
    ));
  }
  if prev.ec.trim() != next.ec.trim() || prev.allow_wide_ec != next.allow_wide_ec {
    return Err(reject(
      ImmutableField::ObjPoolEc,
      format!("pool `{}` K+M `{}` -> `{}`", prev.name, prev.ec, next.ec),
    ));
  }
  let a_stripe = prev.stripe_byte.unwrap_or(DEFAULT_POOL_STRIPE_BYTE);
  let b_stripe = next.stripe_byte.unwrap_or(DEFAULT_POOL_STRIPE_BYTE);
  if a_stripe != b_stripe {
    return Err(reject(
      ImmutableField::ObjPoolStripeByte,
      format!("pool `{}` stripe_byte {a_stripe} -> {b_stripe}", prev.name),
    ));
  }
  let a_tier = prev
    .tier
    .as_deref()
    .map(str::trim)
    .unwrap_or(DEFAULT_POOL_TIER);
  let b_tier = next
    .tier
    .as_deref()
    .map(str::trim)
    .unwrap_or(DEFAULT_POOL_TIER);
  if a_tier != b_tier {
    return Err(reject(
      ImmutableField::ObjPoolTier,
      format!("pool `{}` tier `{a_tier}` -> `{b_tier}`", prev.name),
    ));
  }
  let a_weight = prev.weight.unwrap_or(DEFAULT_POOL_WEIGHT);
  let b_weight = next.weight.unwrap_or(DEFAULT_POOL_WEIGHT);
  if a_weight != b_weight {
    return Err(reject(
      ImmutableField::ObjPoolLi,
      format!("pool `{}` weight {a_weight} -> {b_weight}", prev.name),
    ));
  }
  Ok(())
}

/// Validates that `obj.nt` structural devices, pools, EC geometry, stripe size, and tier are unchanged.
///
/// # Errors
///
/// Returns [`ReloadPolicyErr::ImmutableFieldChanged`] if `enabled`, `nvme_li`, `pool_li`,
/// `K+M`, `stripe_byte`, or `tier` changed.
pub fn validate_obj_reload(
  prev: Option<&ObjDirCfg>,
  next: Option<&ObjDirCfg>,
) -> Result<(), ReloadPolicyErr> {
  let prev_on = prev.is_some_and(|cfg| cfg.enabled.unwrap_or(true));
  let next_on = next.is_some_and(|cfg| cfg.enabled.unwrap_or(true));
  if prev_on != next_on {
    return Err(reject(
      ImmutableField::RoleToggle("obj"),
      format!("{prev_on} -> {next_on}"),
    ));
  }
  let prev_nvme = prev.and_then(|o| o.nvme_li.as_deref()).unwrap_or(&[]);
  let next_nvme = next.and_then(|o| o.nvme_li.as_deref()).unwrap_or(&[]);
  if prev_nvme.len() != next_nvme.len()
    || prev_nvme
      .iter()
      .zip(next_nvme.iter())
      .any(|(a, b)| norm_nvme(a) != norm_nvme(b))
  {
    return Err(reject(
      ImmutableField::ObjNvmeLi,
      "nvme_li devices or geometry changed",
    ));
  }
  let prev_pools = prev.and_then(|o| o.pool_li.as_deref()).unwrap_or(&[]);
  let next_pools = next.and_then(|o| o.pool_li.as_deref()).unwrap_or(&[]);
  if prev_pools.len() != next_pools.len() {
    return Err(reject(
      ImmutableField::ObjPoolLi,
      format!("pool count {} -> {}", prev_pools.len(), next_pools.len()),
    ));
  }
  for (a, b) in prev_pools.iter().zip(next_pools.iter()) {
    diff_pool(a, b)?;
  }
  Ok(())
}

/// Validates that `compact.nt` retains its structural role toggle and `work_dir`,
/// allowing hot-reload of `poll_ms`, `heartbeat_ms`, `lease_timeout_ms`, `gc_grace_ms`,
/// `max_job_cnt`, and `bottommost_level`.
///
/// # Errors
///
/// Returns [`ReloadPolicyErr::ImmutableFieldChanged`] if `compact.enabled` or `work_dir` changed.
pub fn validate_compact_reload(
  prev: Option<&CompactDirCfg>,
  next: Option<&CompactDirCfg>,
) -> Result<(), ReloadPolicyErr> {
  let prev_on = prev.is_some_and(|cfg| cfg.enabled.unwrap_or(true));
  let next_on = next.is_some_and(|cfg| cfg.enabled.unwrap_or(true));
  if prev_on != next_on {
    return Err(reject(
      ImmutableField::RoleToggle("compact"),
      format!("{prev_on} -> {next_on}"),
    ));
  }
  let prev_dir = prev.and_then(|c| norm_opt(c.work_dir.as_deref()));
  let next_dir = next.and_then(|c| norm_opt(c.work_dir.as_deref()));
  if prev_dir != next_dir {
    return Err(reject(
      ImmutableField::CompactWorkDir,
      format!("{prev_dir:?} -> {next_dir:?}"),
    ));
  }
  Ok(())
}

fn validate_pg_reload(
  prev: Option<&PgDirCfg>,
  next: Option<&PgDirCfg>,
) -> Result<(), ReloadPolicyErr> {
  let prev_on = prev.is_some_and(|cfg| cfg.enabled.unwrap_or(true));
  let next_on = next.is_some_and(|cfg| cfg.enabled.unwrap_or(true));
  if prev_on != next_on {
    return Err(reject(
      ImmutableField::RoleToggle("pg"),
      format!("{prev_on} -> {next_on}"),
    ));
  }
  let a = prev.cloned().unwrap_or_default();
  let b = next.cloned().unwrap_or_default();
  if norm_opt(a.plain_listen.as_deref()) != norm_opt(b.plain_listen.as_deref()) {
    return Err(reject(
      ImmutableField::ModuleListener("pg.plain_listen"),
      format!("{:?} -> {:?}", a.plain_listen, b.plain_listen),
    ));
  }
  if norm_opt(a.tls_listen.as_deref()) != norm_opt(b.tls_listen.as_deref()) {
    return Err(reject(
      ImmutableField::ModuleListener("pg.tls_listen"),
      format!("{:?} -> {:?}", a.tls_listen, b.tls_listen),
    ));
  }
  if norm_opt(a.uds_dir.as_deref()) != norm_opt(b.uds_dir.as_deref()) {
    return Err(reject(
      ImmutableField::ModuleListener("pg.uds_dir"),
      format!("{:?} -> {:?}", a.uds_dir, b.uds_dir),
    ));
  }
  Ok(())
}

fn validate_s3_reload(
  prev: Option<&S3DirCfg>,
  next: Option<&S3DirCfg>,
) -> Result<(), ReloadPolicyErr> {
  let prev_on = prev.is_some_and(|cfg| cfg.enabled.unwrap_or(true));
  let next_on = next.is_some_and(|cfg| cfg.enabled.unwrap_or(true));
  if prev_on != next_on {
    return Err(reject(
      ImmutableField::RoleToggle("s3"),
      format!("{prev_on} -> {next_on}"),
    ));
  }
  let a = prev.cloned().unwrap_or_default();
  let b = next.cloned().unwrap_or_default();
  if norm_opt(a.listen.as_deref()) != norm_opt(b.listen.as_deref()) {
    return Err(reject(
      ImmutableField::ModuleListener("s3.listen"),
      format!("{:?} -> {:?}", a.listen, b.listen),
    ));
  }
  if norm_opt(a.plain_listen.as_deref()) != norm_opt(b.plain_listen.as_deref()) {
    return Err(reject(
      ImmutableField::ModuleListener("s3.plain_listen"),
      format!("{:?} -> {:?}", a.plain_listen, b.plain_listen),
    ));
  }
  if norm_opt(a.tls_listen.as_deref()) != norm_opt(b.tls_listen.as_deref()) {
    return Err(reject(
      ImmutableField::ModuleListener("s3.tls_listen"),
      format!("{:?} -> {:?}", a.tls_listen, b.tls_listen),
    ));
  }
  if a.storage_class_li.unwrap_or_default() != b.storage_class_li.unwrap_or_default() {
    return Err(reject(
      ImmutableField::S3StorageClassLi,
      "storage_class_li changed",
    ));
  }
  Ok(())
}

fn validate_valkey_reload(
  prev: Option<&ValkeyDirCfg>,
  next: Option<&ValkeyDirCfg>,
) -> Result<(), ReloadPolicyErr> {
  let prev_on = prev.is_some_and(|cfg| cfg.enabled.unwrap_or(true));
  let next_on = next.is_some_and(|cfg| cfg.enabled.unwrap_or(true));
  if prev_on != next_on {
    return Err(reject(
      ImmutableField::RoleToggle("valkey"),
      format!("{prev_on} -> {next_on}"),
    ));
  }
  let a = prev.cloned().unwrap_or_default();
  let b = next.cloned().unwrap_or_default();
  if norm_opt(a.plain_listen.as_deref()) != norm_opt(b.plain_listen.as_deref()) {
    return Err(reject(
      ImmutableField::ModuleListener("valkey.plain_listen"),
      format!("{:?} -> {:?}", a.plain_listen, b.plain_listen),
    ));
  }
  if norm_opt(a.tls_listen.as_deref()) != norm_opt(b.tls_listen.as_deref()) {
    return Err(reject(
      ImmutableField::ModuleListener("valkey.tls_listen"),
      format!("{:?} -> {:?}", a.tls_listen, b.tls_listen),
    ));
  }
  Ok(())
}

fn validate_protocol_reload(
  role: &'static str,
  plain_field: &'static str,
  tls_field: &'static str,
  prev: Option<&ProtocolDirCfg>,
  next: Option<&ProtocolDirCfg>,
) -> Result<(), ReloadPolicyErr> {
  let prev_on = prev.is_some_and(|cfg| cfg.enabled.unwrap_or(true));
  let next_on = next.is_some_and(|cfg| cfg.enabled.unwrap_or(true));
  if prev_on != next_on {
    return Err(reject(
      ImmutableField::RoleToggle(role),
      format!("{prev_on} -> {next_on}"),
    ));
  }
  let a = prev.cloned().unwrap_or_default();
  let b = next.cloned().unwrap_or_default();
  if norm_opt(a.plain_listen.as_deref()) != norm_opt(b.plain_listen.as_deref()) {
    return Err(reject(
      ImmutableField::ModuleListener(plain_field),
      format!("{:?} -> {:?}", a.plain_listen, b.plain_listen),
    ));
  }
  if norm_opt(a.tls_listen.as_deref()) != norm_opt(b.tls_listen.as_deref()) {
    return Err(reject(
      ImmutableField::ModuleListener(tls_field),
      format!("{:?} -> {:?}", a.tls_listen, b.tls_listen),
    ));
  }
  Ok(())
}

fn check_role_toggle(role: &'static str, prev: bool, next: bool) -> Result<(), ReloadPolicyErr> {
  if prev != next {
    return Err(reject(
      ImmutableField::RoleToggle(role),
      format!("{prev} -> {next}"),
    ));
  }
  Ok(())
}

/// Snapshot of parsed `--conf-dir` files used to validate SIGHUP reloads against a boot baseline.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConfDirSnapshot {
  /// Parsed `node.nt`.
  pub node: NodeDirCfg,
  /// Parsed optional `obj.nt`.
  pub obj: Option<ObjDirCfg>,
  /// Parsed optional `pg.nt`.
  pub pg: Option<PgDirCfg>,
  /// Parsed optional `s3.nt`.
  pub s3: Option<S3DirCfg>,
  /// Parsed optional `valkey.nt`.
  pub valkey: Option<ValkeyDirCfg>,
  /// Parsed optional `mariadb.nt`.
  pub mariadb: Option<ProtocolDirCfg>,
  /// Parsed optional `oracle.nt`.
  pub oracle: Option<ProtocolDirCfg>,
  /// Parsed optional `compact.nt`.
  pub compact: Option<CompactDirCfg>,
  /// Parsed optional `worker.nt`.
  pub worker: Option<WorkerDirCfg>,
  /// Parsed optional `cron.nt`.
  pub cron: Option<CronDirCfg>,
  /// Effective `dns.nt` enabled state.
  pub has_dns: bool,
  /// Effective `mail.nt` enabled state.
  pub has_mail: bool,
}

impl ConfDirSnapshot {
  /// Builds a snapshot for daemons that load `node.nt` and `compact.nt` only.
  #[must_use]
  pub fn from_node_compact(node: NodeDirCfg, compact: CompactDirCfg) -> Self {
    Self {
      node,
      compact: Some(compact),
      ..Self::default()
    }
  }

  /// Validates that `next` changes only whitelisted hot-reloadable tuning fields.
  ///
  /// # Errors
  ///
  /// Returns [`ReloadPolicyErr::ImmutableFieldChanged`] if any structural field or
  /// role toggle changed between `self` and `next`.
  pub fn validate_reload(&self, next: &Self) -> Result<(), ReloadPolicyErr> {
    validate_node_reload(&self.node, &next.node)?;
    validate_obj_reload(self.obj.as_ref(), next.obj.as_ref())?;
    validate_pg_reload(self.pg.as_ref(), next.pg.as_ref())?;
    validate_s3_reload(self.s3.as_ref(), next.s3.as_ref())?;
    validate_valkey_reload(self.valkey.as_ref(), next.valkey.as_ref())?;
    validate_protocol_reload(
      "mariadb",
      "mariadb.plain_listen",
      "mariadb.tls_listen",
      self.mariadb.as_ref(),
      next.mariadb.as_ref(),
    )?;
    validate_protocol_reload(
      "oracle",
      "oracle.plain_listen",
      "oracle.tls_listen",
      self.oracle.as_ref(),
      next.oracle.as_ref(),
    )?;
    validate_compact_reload(self.compact.as_ref(), next.compact.as_ref())?;

    check_role_toggle(
      "worker",
      self
        .worker
        .as_ref()
        .is_some_and(|w| w.enabled.unwrap_or(true)),
      next
        .worker
        .as_ref()
        .is_some_and(|w| w.enabled.unwrap_or(true)),
    )?;
    let prev_w_listen = self.worker.as_ref().and_then(|w| w.listen.as_deref());
    let next_w_listen = next.worker.as_ref().and_then(|w| w.listen.as_deref());
    if norm_opt(prev_w_listen) != norm_opt(next_w_listen) {
      return Err(reject(
        ImmutableField::ModuleListener("worker.listen"),
        format!("{prev_w_listen:?} -> {next_w_listen:?}"),
      ));
    }
    check_role_toggle(
      "cron",
      self
        .cron
        .as_ref()
        .is_some_and(|c| c.enabled.unwrap_or(true)),
      next
        .cron
        .as_ref()
        .is_some_and(|c| c.enabled.unwrap_or(true)),
    )?;
    check_role_toggle("dns", self.has_dns, next.has_dns)?;
    check_role_toggle("mail", self.has_mail, next.has_mail)?;
    Ok(())
  }
}
