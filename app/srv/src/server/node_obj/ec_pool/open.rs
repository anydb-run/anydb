//! Cold-start cluster EC drive discovery, layout persistence, and `PoolCluster` open (`IF131` + `IF184` + `IF187`).

use core::time::Duration;
use std::{net::SocketAddr, rc::Rc, time::Instant};

use anydb_net::Shutdown;
use anydb_obj_pool::{
  ClusterCfg, DriveLocator, DriveSpec, ErasureSetCfg, HealthCfg, PoolCfg, PoolCluster, PoolErr,
  single_drive_profile,
};
use anydb_obj_server::{ObjPeerConn, PeerObjClient};
use anydb_obj_wal_rep::{ReplicaProbe, probe_replica};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{PoolId, offset_peer_addr};
use hio::PlatDriver;
use hio_ctrl::equal_jitter_us;
use hio_exec::{Either, select, spawn_local, timeout};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt, hash64};

use super::{
  super::{
    EcInitHook, EcInitStage, POOL_LAYOUT_KEY,
    init_intent::{
      POOL_INIT_INTENT_KEY, PoolInitIntent, decode_pool_init_intent, persist_or_verify_init_intent,
      read_meta_raw, verify_intent_slots_match_drives, verify_layout_matches_intent,
    },
    rpc::{
      PeerObjRpcConn, PeerRpcSecurity, connect_and_describe_peer,
      wait::{mount_deadline, sleep_stop},
    },
    vol_owner::VOL_OWNER_KEY,
  },
  cluster_expand::RemoteExpandCfg,
  layout::{
    EcPoolLayout, SlotStore, build_initial_ec_sets, decode_ec_pool_layout, encode_ec_layout,
    format_vol_endpoint, fresh_group, peer_addresses, register_drive_uuid, restore_ec_sets,
    self_obj_addrs,
  },
  replicas,
  topo_resolver::{
    EC_DRIVE_RPC_TIMEOUT, PoolDriveResolver, node_id_label, self_advertised_obj_addr,
    spawn_core0_topo_sync_loop,
  },
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  server::obj_adapter::{LocalDiskObj, NodeObjDrive, NodePoolMetaStore},
};

const EC_METADATA_TIMEOUT: Duration = Duration::from_secs(30);
const DEGRADED_PEER_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const TOPO_HEAD_KEY: &str = "sys/pool/topo/head";
const VER_EPOCH_KEY: &str = "sys/pool/ver/epoch";
const STATS_AUX_KEY: &str = "sys/pool/stats/aux";

type GatheredEcDrives = (
  Vec<Vec<DriveSpec<SlotStore>>>,
  Vec<(SocketAddr, Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>)>,
  Option<Error>,
);

async fn has_local_ec_marker(local_drives: &[LocalDiskObj]) -> bool {
  let layout_key = ObjKey::parse(POOL_LAYOUT_KEY).ok();
  let owner_key = ObjKey::parse(VOL_OWNER_KEY).ok();
  for drive in local_drives {
    if let Some(ref key) = layout_key {
      if matches!(
        probe_replica(drive, key).await,
        Ok(ReplicaProbe::Committed { .. })
      ) {
        return true;
      }
      if drive.get(key).await.is_ok() {
        return true;
      }
    }
    if let Some(ref key) = owner_key
      && drive.get(key).await.is_ok()
    {
      return true;
    }
  }
  false
}

async fn gather_cluster_ec_drives(
  cfg: &DaemonCfg,
  core_idx: usize,
  local_drives: &[LocalDiskObj],
  stop: &Shutdown,
  allow_degraded: bool,
) -> Result<GatheredEcDrives> {
  #[cfg(not(feature = "quic-mtls"))]
  if cfg.dir_services.peer_mtls.is_some() {
    return Err(Error::Invalid(String::from(
      "peer_mtls requires the `quic-mtls` feature",
    )));
  }
  let self_obj_addr_li = self_obj_addrs(cfg);
  let host_addr_li = peer_addresses(cfg);
  let single_local = host_addr_li.is_empty();
  let self_node_id = node_id_label(cfg);
  let self_remote_addr: Box<str> = if single_local {
    Box::from("")
  } else {
    self_advertised_obj_addr(&host_addr_li, &self_obj_addr_li)
      .map_or_else(|| Box::from(""), |addr| Box::from(addr.to_string()))
  };

  let mut seen_uuid = HashSet::new();
  let mut local_specs = Vec::with_capacity(local_drives.len());
  for (idx, d) in local_drives.iter().enumerate() {
    let uuid = register_drive_uuid(&mut seen_uuid, d.vol_uuid(), &format!("local-d{idx}"))?;
    local_specs.push(DriveSpec::new(
      format_vol_endpoint(uuid),
      SlotStore {
        uuid,
        store: NodeObjDrive::Local(d.clone()),
        locator: DriveLocator {
          vol_uuid: uuid,
          node_id: self_node_id.clone(),
          local_path: Box::from(""),
          remote_addr: self_remote_addr.clone(),
        },
      },
    ));
  }
  if single_local {
    return Ok((vec![local_specs], Vec::new(), None));
  }

  let remote_addrs: Vec<SocketAddr> = host_addr_li
    .iter()
    .copied()
    .filter(|a| !self_obj_addr_li.contains(a))
    .collect();
  let connect_stop = stop.child();
  let deadline = if allow_degraded {
    Instant::now() + DEGRADED_PEER_CONNECT_TIMEOUT
  } else {
    mount_deadline(Instant::now(), cfg.node.raw_init.is_some())
  };
  let peer_mtls = cfg.dir_services.peer_mtls.clone();
  let endpoints = cfg.dir_services.advertise_endpoint_li.clone();
  let peer_tasks: Vec<_> = remote_addrs
    .iter()
    .map(|&addr| {
      let task_stop = connect_stop.clone();
      let task_mtls = peer_mtls.clone();
      let task_eps = endpoints.clone();
      spawn_local(async move {
        let sec = PeerRpcSecurity {
          endpoints: task_eps.as_ref(),
          peer_mtls: task_mtls.as_ref(),
        };
        let res = connect_and_describe_peer(addr, core_idx, sec, &task_stop, deadline).await;
        if res.is_err() && !allow_degraded {
          task_stop.trigger();
        }
        (addr, res)
      })
    })
    .collect();

  let mut remote_map = HashMap::with_capacity(remote_addrs.len());
  let mut first_err = None;
  for task in peer_tasks {
    match task.await {
      Ok((addr, Ok(info))) => {
        remote_map.insert(addr, info);
      }
      Ok((_, Err(err))) => {
        first_err.get_or_insert(err);
      }
      Err(err) => {
        first_err
          .get_or_insert_with(|| Error::Server(format!("obj peer connect task failed: {err}")));
      }
    }
  }
  if !allow_degraded && let Some(err) = first_err {
    return Err(err);
  }

  let mut host_drive_li = Vec::with_capacity(host_addr_li.len() + 1);
  let mut remote_peer_conns = Vec::with_capacity(remote_addrs.len());
  let mut local_slot = Some(local_specs);
  for &peer_addr in &host_addr_li {
    if self_obj_addr_li.contains(&peer_addr) {
      if let Some(specs) = local_slot.take() {
        host_drive_li.push(specs);
      }
      continue;
    }
    let Some((peer_conn, desc)) = remote_map.remove(&peer_addr) else {
      if allow_degraded {
        continue;
      }
      return Err(Error::Server(format!(
        "missing peer drive response from `{peer_addr}`"
      )));
    };
    if desc.drive_li.is_empty() {
      return Err(Error::Invalid(format!(
        "peer `{peer_addr}` reported zero drives"
      )));
    }
    remote_peer_conns.push((peer_addr, Rc::clone(&peer_conn)));
    let mut remote_specs = Vec::with_capacity(desc.drive_li.len());
    for info in desc.drive_li {
      let uuid = register_drive_uuid(
        &mut seen_uuid,
        info.vol_uuid,
        &format!("peer#{peer_addr}-d{}", info.drive_id),
      )?;
      let cli = Rc::new(PeerObjClient::remote_conn_reconnect(
        Rc::clone(&peer_conn),
        uuid,
        EC_DRIVE_RPC_TIMEOUT,
      ));
      #[cfg(feature = "quic-mtls")]
      let store = NodeObjDrive::RemotePeer(cli);
      #[cfg(not(feature = "quic-mtls"))]
      let store = NodeObjDrive::Remote(cli);
      remote_specs.push(DriveSpec::new(
        format_vol_endpoint(uuid),
        SlotStore {
          uuid,
          store,
          locator: DriveLocator {
            vol_uuid: uuid,
            node_id: Box::from(""),
            local_path: Box::from(""),
            remote_addr: Box::from(peer_addr.to_string()),
          },
        },
      ));
    }
    host_drive_li.push(remote_specs);
  }
  if let Some(specs) = local_slot.take() {
    host_drive_li.insert(0, specs);
  }
  if host_drive_li.len() > 1 {
    host_drive_li.sort_by(|a, b| {
      a.iter()
        .map(|d| d.store.uuid)
        .min()
        .cmp(&b.iter().map(|d| d.store.uuid).min())
    });
  }
  Ok((host_drive_li, remote_peer_conns, first_err))
}

fn derive_meta_writer_id(cfg: &DaemonCfg, primary: &LocalDiskObj) -> u64 {
  let vol_hash = hash64(&primary.vol_uuid());
  if let Some(node_id) = cfg.engine.shared.node_id.filter(|&id| id != 0) {
    return (u64::from(node_id) << 32) | u64::from((vol_hash as u32).max(1));
  }
  vol_hash.max(1)
}

fn is_transient_cold_start_err(err: &ObjErr) -> bool {
  err.is_transient_conflict()
}

pub(in super::super) async fn cold_start_backoff(
  writer_id: u64,
  attempt: usize,
  stop: &Shutdown,
) -> Result<()> {
  const BASE_DELAY_US: u64 = 25_000;
  const CAP_DELAY_US: u64 = 2_000_000;
  // Shift attempt by 1 so attempt 0 also draws per-writer jitter instead of a fixed base delay.
  let exp_attempt = u32::try_from(attempt).unwrap_or(u32::MAX).saturating_add(1);
  let delay_us = equal_jitter_us(BASE_DELAY_US, CAP_DELAY_US, exp_attempt, writer_id);
  if sleep_stop(Some(stop), Duration::from_micros(delay_us)).await {
    return Err(Error::Stopped);
  }
  Ok(())
}

async fn stagger_degraded_cold_start(
  host_drive_li: &[Vec<DriveSpec<SlotStore>>],
  degraded_endpoints: &[Box<str>],
  offline_peer_addrs: &HashSet<SocketAddr>,
  writer_id: u64,
  stop: &Shutdown,
) -> Result<()> {
  const STAGGER_STEP_US: u64 = 75_000;
  const STAGGER_MAX_SLOTS: usize = 16;
  const STAGGER_JITTER_US: u64 = 15_000;
  let degraded_set: HashSet<&str> = degraded_endpoints.iter().map(Box::as_ref).collect();
  let mut online_rank = 0_usize;
  let mut self_rank = None;
  for host in host_drive_li {
    let is_self = host
      .iter()
      .any(|d| matches!(d.store.store, NodeObjDrive::Local(_)));
    if is_self {
      self_rank = Some(online_rank);
      break;
    }
    let is_online = host.iter().any(|d| {
      !degraded_set.contains(d.endpoint.as_ref())
        && d
          .store
          .locator
          .remote_addr
          .parse::<SocketAddr>()
          .is_ok_and(|addr| !offline_peer_addrs.contains(&addr))
    });
    if is_online {
      online_rank += 1;
    }
  }
  let rank = self_rank.unwrap_or_else(|| (hash64(&writer_id) as usize) % STAGGER_MAX_SLOTS);
  let slot = u64::try_from(rank % STAGGER_MAX_SLOTS).unwrap_or(0);
  let wrap_offset = u64::try_from((rank / STAGGER_MAX_SLOTS) % 4)
    .unwrap_or(0)
    .saturating_mul(18_000);
  let jitter_us = wrap_offset.saturating_add(hash64(&writer_id) % STAGGER_JITTER_US);
  let delay_us = slot
    .saturating_mul(STAGGER_STEP_US)
    .saturating_add(jitter_us);
  if stop.hit() {
    return Err(Error::Stopped);
  }
  if delay_us > 0 && sleep_stop(Some(stop), Duration::from_micros(delay_us)).await {
    return Err(Error::Stopped);
  }
  Ok(())
}

async fn sync_meta_key_all(
  meta_store: &NodePoolMetaStore,
  raw_key: &str,
  writer_id: u64,
  stop: &Shutdown,
) -> Result<()> {
  const MAX_SYNC_ATTEMPTS: usize = 8;
  let key = ObjKey::parse(raw_key)
    .map_err(|err| Error::Server(format!("invalid metadata key `{raw_key}`: {err}")))?;
  for attempt in 0..MAX_SYNC_ATTEMPTS {
    if stop.hit() {
      return Err(Error::Stopped);
    }
    match meta_store.sync_committed_all(&key).await {
      Ok(()) => return Ok(()),
      Err(ref err) if is_transient_cold_start_err(err) && attempt + 1 < MAX_SYNC_ATTEMPTS => {
        cold_start_backoff(writer_id, attempt, stop).await?;
      }
      Err(err) => {
        return Err(Error::Server(format!(
          "sync `{raw_key}` replicas failed: {err}"
        )));
      }
    }
  }
  Err(Error::Server(format!(
    "sync `{raw_key}` replicas failed after concurrent retries"
  )))
}

type ResolvedEcLayout = (
  EcPoolLayout,
  Vec<ErasureSetCfg<NodeObjDrive>>,
  Vec<(Box<str>, DriveLocator)>,
);

async fn resolve_or_persist_ec_layout(
  meta_store: &NodePoolMetaStore,
  host_drive_li: Vec<Vec<DriveSpec<SlotStore>>>,
  ec: (u8, u8),
  writer_id: u64,
  stop: &Shutdown,
  intent: &PoolInitIntent,
) -> Result<ResolvedEcLayout> {
  let (ec_k, ec_m) = ec;
  if (intent.ec_k, intent.ec_m) != ec {
    return Err(Error::Invalid(String::from(
      "EC init intent profile differs from configuration",
    )));
  }
  let intended_layout = intent.layout();
  verify_layout_matches_intent(&intended_layout, intent)?;
  let layout_key = ObjKey::parse(POOL_LAYOUT_KEY)
    .map_err(|err| Error::Server(format!("invalid pool_layout key: {err}")))?;
  const MAX_LAYOUT_ATTEMPTS: usize = 12;

  for attempt in 0..MAX_LAYOUT_ATTEMPTS {
    if stop.hit() {
      return Err(Error::Stopped);
    }
    match meta_store.get(&layout_key).await {
      Ok(obj) => {
        let stored = decode_ec_pool_layout(&obj.data)?;
        verify_layout_matches_intent(&stored, intent)?;
        let (sets, locators) = restore_ec_sets(&stored, host_drive_li, ec_k, ec_m)?;
        return Ok((stored, sets, locators));
      }
      Err(ObjErr::NotFound) => {
        let (sets, locators) =
          restore_ec_sets(&intended_layout, host_drive_li.clone(), ec_k, ec_m)?;
        let encoded = encode_ec_layout(&intended_layout);
        match meta_store
          .put(&layout_key, &encoded, PutCond::if_absent())
          .await
        {
          Ok(_) => return Ok((intended_layout, sets, locators)),
          Err(ref err) if is_transient_cold_start_err(err) => {
            match meta_store.get(&layout_key).await {
              Ok(obj) => {
                let stored = decode_ec_pool_layout(&obj.data)?;
                verify_layout_matches_intent(&stored, intent)?;
                let (sets, locators) = restore_ec_sets(&stored, host_drive_li, ec_k, ec_m)?;
                return Ok((stored, sets, locators));
              }
              Err(ref rerr)
                if (matches!(rerr, ObjErr::NotFound) || is_transient_cold_start_err(rerr))
                  && attempt + 1 < MAX_LAYOUT_ATTEMPTS =>
              {
                cold_start_backoff(writer_id, attempt, stop).await?
              }
              Err(err) => return Err(Error::Server(format!("read pool_layout failed: {err}"))),
            }
          }
          Err(err) => return Err(Error::Server(format!("persist pool_layout failed: {err}"))),
        }
      }
      Err(ref err) if is_transient_cold_start_err(err) && attempt + 1 < MAX_LAYOUT_ATTEMPTS => {
        cold_start_backoff(writer_id, attempt, stop).await?;
      }
      Err(err) => return Err(Error::Server(format!("read pool_layout failed: {err}"))),
    }
  }
  Err(Error::Server(String::from(
    "persist pool_layout failed after concurrent retries",
  )))
}

/// Opened EC pool together with its metadata store, validated layout, active init intent, and remote peer handles.
pub(in super::super) struct OpenedEcPool {
  pub(in super::super) pool: PoolCluster<NodeObjDrive, NodePoolMetaStore>,
  pub(in super::super) meta_store: NodePoolMetaStore,
  pub(in super::super) layout: EcPoolLayout,
  pub(in super::super) intent: Option<PoolInitIntent>,
  pub(in super::super) peer_conns: Vec<(SocketAddr, Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>)>,
  pub(in super::super) remote_cfg: RemoteExpandCfg,
}

/// Open parameters for a persisted EC pool bound to one core.
pub(in super::super) struct EcPoolOpenSpec<'a> {
  pub(in super::super) core_idx: usize,
  pub(in super::super) local_drives: &'a [LocalDiskObj],
  pub(in super::super) ec_k: u8,
  pub(in super::super) ec_m: u8,
}

pub(in super::super) async fn open_persisted_ec_pool(
  cfg: &DaemonCfg,
  spec: EcPoolOpenSpec<'_>,
  stop: &Shutdown,
  hook: Option<&EcInitHook>,
) -> Result<OpenedEcPool> {
  let EcPoolOpenSpec {
    core_idx,
    local_drives,
    ec_k,
    ec_m,
  } = spec;
  let primary = local_drives
    .first()
    .cloned()
    .ok_or_else(|| Error::Invalid(String::from("EC pool requires at least one primary drive")))?;
  let allow_degraded = cfg.node.raw_init.is_none() && has_local_ec_marker(local_drives).await;
  let (mut host_drive_li, mut peer_conns, peer_connect_err) =
    gather_cluster_ec_drives(cfg, core_idx, local_drives, stop, allow_degraded).await?;
  // Snapshot only live connected remote drives before `resolve_degraded` injects
  // disconnected placeholders for offline peers.
  let connected_remote_drives: Vec<([u8; 16], NodeObjDrive)> = host_drive_li
    .iter()
    .flatten()
    .filter(|drive| !matches!(drive.store.store, NodeObjDrive::Local(_)))
    .map(|drive| (drive.store.uuid, drive.store.store.clone()))
    .collect();
  let is_degraded = peer_connect_err.is_some();
  let offline_peer_addrs: HashSet<SocketAddr> = if is_degraded {
    let self_addrs = self_obj_addrs(cfg);
    let connected: HashSet<SocketAddr> = peer_conns.iter().map(|(a, _)| *a).collect();
    peer_addresses(cfg)
      .into_iter()
      .filter(|a| !self_addrs.contains(a) && !connected.contains(a))
      .collect()
  } else {
    HashSet::new()
  };
  let set_width = usize::from(ec_k) + usize::from(ec_m);
  if !is_degraded {
    let total_drives: usize = host_drive_li.iter().map(Vec::len).sum();
    if set_width == 0 || total_drives < set_width || !total_drives.is_multiple_of(set_width) {
      return Err(Error::Invalid(format!(
        "EC profile ({ec_k}+{ec_m}={set_width} drives/set) mismatches mounted cluster drive count {total_drives}"
      )));
    }
  }
  let writer_id = derive_meta_writer_id(cfg, &primary);
  let group = fresh_group(cfg, ec_k, ec_m);
  let discovery = async {
    if is_degraded {
      let mut dctx = replicas::DegradedResolveCtx {
        hosts: &mut host_drive_li,
        peer_conns: &mut peer_conns,
        cfg,
        core_idx,
        config: &group,
        writer: writer_id,
        offline_peer_addrs: &offline_peer_addrs,
      };
      replicas::resolve_degraded(&mut dctx)
        .await
        .map(|(store, raw, deg)| (store, Some(raw), deg))
    } else if host_drive_li.len() > 1 {
      replicas::resolve(&mut host_drive_li, &group, writer_id, stop)
        .await
        .map(|(store, prior)| (store, prior, Vec::new()))
    } else {
      replicas::local(local_drives, (ec_k, ec_m))
        .await
        .map(|(store, prior)| (store, prior, Vec::new()))
    }
  };
  let (meta_store, prior, degraded_endpoints) =
    match select(stop.wait(), timeout(EC_METADATA_TIMEOUT, discovery)).await {
      Either::Left(()) => return Err(Error::Stopped),
      Either::Right(Err(_)) => return Err(Error::Server("EC metadata discovery timed out".into())),
      Either::Right(Ok(result)) => match result {
        Ok(triple) => triple,
        Err(err) => {
          if let Some(peer_err) = peer_connect_err {
            return Err(Error::Server(format!(
              "{peer_err}; degraded open rejected: {err}"
            )));
          }
          return Err(err);
        }
      },
    };
  if !degraded_endpoints.is_empty() {
    let total_drives: usize = host_drive_li.iter().map(Vec::len).sum();
    if set_width == 0 || total_drives < set_width || !total_drives.is_multiple_of(set_width) {
      return Err(Error::Invalid(format!(
        "EC profile ({ec_k}+{ec_m}={set_width} drives/set) mismatches degraded slot count {total_drives}"
      )));
    }
  }
  let single_host = host_drive_li.len() <= 1;
  let discovered_layout = prior.as_deref().map(decode_ec_pool_layout).transpose()?;
  if let Some(ref layout) = discovered_layout
    && (layout.ec_k, layout.ec_m) != (ec_k, ec_m)
  {
    return Err(Error::Invalid(format!(
      "persisted EC pool layout profile ({}+{}) differs from configuration ({ec_k}+{ec_m})",
      layout.ec_k, layout.ec_m
    )));
  }
  let intent_raw = read_meta_raw(&meta_store, POOL_INIT_INTENT_KEY).await?;
  if is_degraded && intent_raw.is_some() {
    return Err(Error::Invalid(String::from(
      "degraded cold start disallowed while pool_init intent is incomplete",
    )));
  }
  let mut intent = match intent_raw {
    Some(raw) => {
      let intent = decode_pool_init_intent(&raw)
        .map_err(|err| Error::Invalid(format!("persisted pool_init intent invalid: {err}")))?;
      if (intent.ec_k, intent.ec_m) != (ec_k, ec_m) {
        return Err(Error::Invalid(String::from(
          "persisted pool_init intent profile differs from configuration",
        )));
      }
      verify_layout_matches_intent(&intent.layout(), &intent)?;
      Some(intent)
    }
    None => None,
  };
  if let (Some(layout), Some(intent_ref)) = (discovered_layout.as_ref(), intent.as_ref()) {
    verify_layout_matches_intent(layout, intent_ref)?;
  }
  if let Some(intent_ref) = intent.as_ref() {
    let mounted_uuid_li: Vec<[u8; 16]> = host_drive_li
      .iter()
      .flatten()
      .map(|drive| drive.store.uuid)
      .collect();
    verify_intent_slots_match_drives(intent_ref, &mounted_uuid_li)?;
  }
  let pecl_absent = discovered_layout.is_none();
  let mut intent_created_now = false;
  let (layout, sets, initial_locators) = if let Some(layout) = discovered_layout {
    let (sets, locators) = restore_ec_sets(&layout, host_drive_li.clone(), ec_k, ec_m)?;
    (layout, sets, locators)
  } else {
    let intent_owned = match intent.take() {
      Some(existing) => existing,
      None => {
        let initial_sets = build_initial_ec_sets(host_drive_li.clone(), ec_k, ec_m)?;
        let slots: Vec<[u8; 16]> = initial_sets
          .iter()
          .flat_map(|s| s.drive_li.iter().map(|d| d.store.uuid))
          .collect();
        let wanted = PoolInitIntent::new(ec_k, ec_m, slots)?;
        let persisted =
          persist_or_verify_init_intent(&meta_store, &wanted, writer_id, stop).await?;
        intent_created_now = true;
        persisted
      }
    };
    let resolved = resolve_or_persist_ec_layout(
      &meta_store,
      host_drive_li.clone(),
      (ec_k, ec_m),
      writer_id,
      stop,
      &intent_owned,
    )
    .await?;
    intent = Some(intent_owned);
    resolved
  };
  let can_create_topo = pecl_absent || intent.is_some();
  // Single-host always probes the persisted topology head; multi-host fresh
  // creation skips the probe to keep layout/topo retry accounting stable.
  let check_topo = single_host || is_degraded || (intent.is_some() && !intent_created_now);
  if let Some(hook) = hook {
    hook(EcInitStage::AfterPecl);
  }
  if stop.hit() {
    return Err(Error::Stopped);
  }
  let mut profile = single_drive_profile(u32::from(ec_k.max(1)) * 4096);
  profile.data_cnt = ec_k;
  profile.parity_cnt = ec_m;
  let initial_pool_cfg = PoolCfg::new(PoolId(1), profile, 100, sets);
  let resolver = Rc::new(
    PoolDriveResolver::new(cfg, core_idx, local_drives, &peer_conns, stop)
      .with_remote_drives(connected_remote_drives),
  );

  const MAX_OPEN_ATTEMPTS: usize = 12;
  const DEGRADED_BACKOFF_START_ATTEMPT: usize = 2;
  if is_degraded {
    // Stagger surviving nodes leaving the degraded connect barrier by deterministic online rank
    // so they do not collide simultaneously on `sys/pool/ver/epoch`.
    stagger_degraded_cold_start(
      &host_drive_li,
      &degraded_endpoints,
      &offline_peer_addrs,
      writer_id,
      stop,
    )
    .await?;
  }
  let backoff_offset = if is_degraded {
    DEGRADED_BACKOFF_START_ATTEMPT
  } else {
    0
  };
  for attempt in 0..MAX_OPEN_ATTEMPTS {
    if stop.hit() {
      return Err(Error::Stopped);
    }
    let cluster_cfg = ClusterCfg {
      health: HealthCfg {
        slow_threshold: Duration::from_millis(500),
        degraded_threshold: 2,
        trip_threshold: 3,
        cooldown: Duration::from_secs(5),
      },
      ..ClusterCfg::default()
    };
    let has_topo = if check_topo {
      read_meta_raw(&meta_store, TOPO_HEAD_KEY).await?.is_some()
    } else {
      intent.is_none()
    };
    let opened = if has_topo {
      let open_resolver = Rc::clone(&resolver);
      PoolCluster::open_from_persisted(meta_store.clone(), cluster_cfg, move |desc| {
        let r = Rc::clone(&open_resolver);
        let d = desc.clone();
        async move { r.resolve_pool(d).await }
      })
      .await
    } else if is_degraded {
      return Err(Error::Invalid(String::from(
        "degraded cold start requires existing persisted PTOP topology",
      )));
    } else if can_create_topo {
      PoolCluster::open_with_locators(
        meta_store.clone(),
        cluster_cfg,
        vec![initial_pool_cfg.clone()],
        &initial_locators,
      )
      .await
    } else {
      return Err(Error::Invalid(String::from(
        "EC pool topology missing without a valid pool_init intent",
      )));
    };
    match opened {
      Ok(cluster) => {
        for ep in &degraded_endpoints {
          cluster.mark_drive_circuit_open(ep.as_ref());
        }
        if !offline_peer_addrs.is_empty() {
          cluster.mark_offline_peer_drives_circuit_open(|remote_addr| {
            remote_addr
              .parse::<SocketAddr>()
              .is_ok_and(|addr| offline_peer_addrs.contains(&addr))
          });
        }
        cluster.set_topo_resolver(resolver.into_pool_resolver());
        spawn_core0_topo_sync_loop(cluster.clone(), stop);
        if let Some(hook) = hook {
          hook(EcInitStage::AfterTopo);
        }
        if stop.hit() {
          return Err(Error::Stopped);
        }
        let host_addr_li = peer_addresses(cfg);
        let non_zero_self_obj_li: Vec<SocketAddr> = cfg
          .dir_services
          .effective_peer_listen_li(cfg.node.peer_listen)
          .into_iter()
          .filter(|b| b.port() != 0)
          .map(|b| offset_peer_addr(b, 1))
          .collect();
        let remote_cfg = RemoteExpandCfg {
          node_id: node_id_label(cfg),
          self_obj_addr: self_advertised_obj_addr(&host_addr_li, &non_zero_self_obj_li),
          core_idx,
          endpoints: cfg.dir_services.advertise_endpoint_li.clone(),
          peer_mtls: cfg.dir_services.peer_mtls.clone(),
          connect_timeout: EC_DRIVE_RPC_TIMEOUT,
          rpc_timeout: EC_DRIVE_RPC_TIMEOUT,
          shutdown: Some(stop.clone()),
        };
        if !is_degraded {
          // Ensure all online metadata replicas durably hold PECL, PTOP, and
          // epoch/stats metadata before reporting a healthy boot, so losing any
          // quorum minority keeps metadata readable.
          sync_meta_key_all(&meta_store, POOL_LAYOUT_KEY, writer_id, stop).await?;
          sync_meta_key_all(&meta_store, TOPO_HEAD_KEY, writer_id, stop).await?;
          let cluster_gen = cluster.generation();
          if cluster_gen > 0 {
            let gen_key = format!("sys/pool/topo/g/{cluster_gen:016x}");
            sync_meta_key_all(&meta_store, &gen_key, writer_id, stop).await?;
          }
          sync_meta_key_all(&meta_store, VER_EPOCH_KEY, writer_id, stop).await?;
          sync_meta_key_all(&meta_store, STATS_AUX_KEY, writer_id, stop).await?;
        }
        return Ok(OpenedEcPool {
          pool: cluster,
          meta_store,
          layout,
          intent,
          peer_conns,
          remote_cfg,
        });
      }
      Err(PoolErr::StaleTicket) if attempt + 1 < MAX_OPEN_ATTEMPTS => {
        cold_start_backoff(writer_id, attempt + backoff_offset, stop).await?
      }
      Err(PoolErr::Obj(ref oerr))
        if is_transient_cold_start_err(oerr) && attempt + 1 < MAX_OPEN_ATTEMPTS =>
      {
        cold_start_backoff(writer_id, attempt + backoff_offset, stop).await?;
      }
      Err(err) => return Err(Error::Invalid(format!("PoolCluster open failed: {err}"))),
    }
  }
  Err(Error::Invalid(String::from(
    "PoolCluster open failed after concurrent retries",
  )))
}
