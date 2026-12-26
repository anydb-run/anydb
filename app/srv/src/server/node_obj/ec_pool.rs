//! Cluster-wide erasure-coded pool discovery, layout persistence, and cold-start recovery (`IF131` + `IF184` + `IF187`).

use core::{fmt::Write as _, time::Duration};
use std::{
  net::{IpAddr, SocketAddr},
  rc::Rc,
  time::Instant,
};

use anydb_net::Shutdown;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, HealthCfg, PoolCfg, PoolCluster, PoolErr,
  host_interleaved_set, single_drive_profile,
};
use anydb_obj_server::PeerObjClient;
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{PoolId, SetId};
use hio::spawn_local;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt, hash64};

use super::{
  POOL_LAYOUT_KEY,
  rpc::{connect_and_describe_peer, sleep_stop},
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  server::{
    node::service_peer_addr,
    obj_adapter::{LocalDiskObj, NodeObjDrive, NodePoolMetaStore},
  },
};

const EC_PEER_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const EC_LAYOUT_MAGIC: [u8; 4] = *b"PECL";
const EC_LAYOUT_VERSION: u8 = 1;
const EC_LAYOUT_HDR_LEN: usize = 8;
const EC_LAYOUT_CRC_LEN: usize = 4;

/// Decoded metadata header and drive UUID slots from persisted `sys/node/pool_layout` (`DF1_11`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EcPoolLayout {
  /// Configured data shard count (`k`).
  pub ec_k: u8,
  /// Configured parity shard count (`m`).
  pub ec_m: u8,
  /// Ordered 16-byte drive volume UUIDs across all erasure sets.
  pub slots: Vec<[u8; 16]>,
}

#[derive(Clone)]
struct SlotStore {
  uuid: [u8; 16],
  store: NodeObjDrive,
}

#[inline]
const fn crc32c_castagnoli(bytes: &[u8]) -> u32 {
  let mut crc = !0_u32;
  let mut idx = 0_usize;
  while idx < bytes.len() {
    crc ^= bytes[idx] as u32;
    let mut bit = 0_u8;
    while bit < 8 {
      let mask = (crc & 1).wrapping_neg();
      crc = (crc >> 1) ^ (0x82F6_3B78 & mask);
      bit += 1;
    }
    idx += 1;
  }
  !crc
}

fn encode_ec_layout(layout: &EcPoolLayout) -> Vec<u8> {
  let payload = icode::encode(&layout.slots);
  let mut out = Vec::with_capacity(EC_LAYOUT_HDR_LEN + payload.len() + EC_LAYOUT_CRC_LEN);
  out.extend_from_slice(&EC_LAYOUT_MAGIC);
  out.push(EC_LAYOUT_VERSION);
  out.push(layout.ec_k);
  out.push(layout.ec_m);
  out.push(0);
  out.extend_from_slice(&payload);
  let crc = crc32c_castagnoli(&out);
  out.extend_from_slice(&crc.to_le_bytes());
  out
}

/// Decodes and verifies a `PECL` binary `sys/node/pool_layout` payload (`DF1_11`).
///
/// # Errors
///
/// Returns [`Error::Server`] if magic, version, flags, CRC32C, or `icode` decoding fails.
pub fn decode_ec_pool_layout(raw: &[u8]) -> Result<EcPoolLayout> {
  if raw.len() < EC_LAYOUT_HDR_LEN + EC_LAYOUT_CRC_LEN {
    return Err(Error::Server(format!(
      "corrupt {POOL_LAYOUT_KEY}: truncated layout frame ({} bytes)",
      raw.len()
    )));
  }
  if raw[..4] != EC_LAYOUT_MAGIC {
    return Err(Error::Server(format!(
      "corrupt {POOL_LAYOUT_KEY}: invalid layout magic"
    )));
  }
  if raw[4] != EC_LAYOUT_VERSION || raw[7] != 0 {
    return Err(Error::Server(format!(
      "corrupt {POOL_LAYOUT_KEY}: unsupported layout version {} flags {:#x}",
      raw[4], raw[7]
    )));
  }
  let (body, crc_tail) = raw.split_at(raw.len() - EC_LAYOUT_CRC_LEN);
  let expected_crc = u32::from_le_bytes([crc_tail[0], crc_tail[1], crc_tail[2], crc_tail[3]]);
  let actual_crc = crc32c_castagnoli(body);
  if actual_crc != expected_crc {
    return Err(Error::Server(format!(
      "corrupt {POOL_LAYOUT_KEY}: crc32c mismatch (expected {expected_crc:#010x}, actual {actual_crc:#010x})"
    )));
  }
  let slots: Vec<[u8; 16]> = icode::decode(&body[EC_LAYOUT_HDR_LEN..]).map_err(|err| {
    Error::Server(format!(
      "corrupt {POOL_LAYOUT_KEY}: icode decode failed: {err}"
    ))
  })?;
  Ok(EcPoolLayout {
    ec_k: raw[5],
    ec_m: raw[6],
    slots,
  })
}

fn format_vol_endpoint(vol_uuid: [u8; 16]) -> String {
  let mut out = String::with_capacity(36);
  out.push_str("vol#");
  for byte in vol_uuid {
    let _ = write!(out, "{byte:02x}");
  }
  out
}

fn register_drive_uuid(
  seen: &mut HashSet<[u8; 16]>,
  uuid: [u8; 16],
  label: &str,
) -> Result<[u8; 16]> {
  if uuid == [0; 16] {
    return Err(Error::Invalid(format!(
      "drive `{label}` reported uninitialized zero vol_uuid"
    )));
  }
  if !seen.insert(uuid) {
    return Err(Error::Invalid(format!(
      "duplicate volume `{}` mounted at `{label}`",
      format_vol_endpoint(uuid)
    )));
  }
  Ok(uuid)
}

fn build_initial_ec_sets(
  host_drive_li: Vec<Vec<DriveSpec<SlotStore>>>,
  ec_k: u8,
  ec_m: u8,
) -> Result<Vec<ErasureSetCfg<SlotStore>>> {
  let set_width = usize::from(ec_k) + usize::from(ec_m);
  let total_drives: usize = host_drive_li.iter().map(Vec::len).sum();
  if total_drives < set_width || !total_drives.is_multiple_of(set_width) {
    return Err(Error::Invalid(format!(
      "EC profile ({ec_k}+{ec_m}={set_width} drives/set) mismatches mounted cluster drive count {total_drives}"
    )));
  }
  if host_drive_li.len() == 1 || !set_width.is_multiple_of(host_drive_li[0].len()) {
    let interleaved = host_interleaved_set(SetId(1), host_drive_li)
      .map_err(|err| Error::Invalid(format!("EC host_interleaved_set failed: {err}")))?;
    return Ok(
      interleaved
        .drive_li
        .chunks_exact(set_width)
        .enumerate()
        .map(|(sidx, chunk)| ErasureSetCfg {
          set_id: SetId(u32::try_from(sidx + 1).unwrap_or(u32::MAX)),
          drive_li: chunk.to_vec(),
        })
        .collect(),
    );
  }
  let per_host = host_drive_li[0].len();
  if host_drive_li.iter().any(|h| h.len() != per_host) {
    return Err(Error::Invalid(format!(
      "remote host drive count mismatch against local drive count {per_host}"
    )));
  }
  let hosts_per_set = (set_width / per_host).max(1);
  if !host_drive_li.len().is_multiple_of(hosts_per_set) {
    return Err(Error::Invalid(format!(
      "cluster host count {} is not divisible by {hosts_per_set} hosts/set",
      host_drive_li.len()
    )));
  }
  host_drive_li
    .chunks_exact(hosts_per_set)
    .enumerate()
    .map(|(sidx, chunk)| {
      let sid = SetId(u32::try_from(sidx + 1).unwrap_or(u32::MAX));
      host_interleaved_set(sid, chunk.to_vec())
        .map_err(|err| Error::Invalid(format!("EC host_interleaved_set `{}` failed: {err}", sid.0)))
    })
    .collect()
}

async fn gather_cluster_ec_drives(
  cfg: &DaemonCfg,
  core_idx: usize,
  local_drives: &[LocalDiskObj],
  stop: &Shutdown,
) -> Result<Vec<Vec<DriveSpec<SlotStore>>>> {
  let self_obj_addr = cfg.node.peer_listen.map(|b| service_peer_addr(b, 1));
  let mut host_addr_li = cfg.node.obj_peer_li.clone();
  let single_local = host_addr_li.is_empty();
  if let Some(self_addr) = self_obj_addr
    && !single_local
    && !self_addr.ip().is_unspecified()
    && !host_addr_li.contains(&self_addr)
  {
    host_addr_li.push(self_addr);
  }
  host_addr_li.sort_by_key(|a| {
    let ip_key = match a.ip() {
      IpAddr::V4(v4) => (0_u8, u128::from(u32::from(v4))),
      IpAddr::V6(v6) => (1_u8, u128::from(v6)),
    };
    (ip_key, a.port())
  });
  host_addr_li.dedup();

  let mut seen_uuid = HashSet::new();
  let mut local_specs = Vec::with_capacity(local_drives.len());
  for (idx, d) in local_drives.iter().enumerate() {
    let uuid = register_drive_uuid(&mut seen_uuid, d.vol_uuid(), &format!("local-d{idx}"))?;
    local_specs.push(DriveSpec::new(
      format_vol_endpoint(uuid),
      SlotStore {
        uuid,
        store: NodeObjDrive::Local(d.clone()),
      },
    ));
  }
  if single_local {
    return Ok(vec![local_specs]);
  }

  let remote_addrs: Vec<SocketAddr> = host_addr_li
    .iter()
    .copied()
    .filter(|&a| self_obj_addr != Some(a))
    .collect();
  let connect_stop = stop.child();
  let deadline = Instant::now() + EC_PEER_CONNECT_TIMEOUT;
  let peer_tasks: Vec<_> = remote_addrs
    .iter()
    .map(|&addr| {
      let task_stop = connect_stop.clone();
      spawn_local(async move {
        let res = connect_and_describe_peer(addr, core_idx, &task_stop, deadline).await;
        if res.is_err() {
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
  if let Some(err) = first_err {
    return Err(err);
  }

  let mut host_drive_li = Vec::with_capacity(host_addr_li.len() + 1);
  let mut local_slot = Some(local_specs);
  for &peer_addr in &host_addr_li {
    if self_obj_addr == Some(peer_addr) {
      if let Some(specs) = local_slot.take() {
        host_drive_li.push(specs);
      }
      continue;
    }
    let Some((peer_conn, desc)) = remote_map.remove(&peer_addr) else {
      return Err(Error::Server(format!(
        "missing peer drive response from `{peer_addr}`"
      )));
    };
    if desc.drive_li.is_empty() {
      return Err(Error::Invalid(format!(
        "peer `{peer_addr}` reported zero drives"
      )));
    }
    let mut remote_specs = Vec::with_capacity(desc.drive_li.len());
    for info in desc.drive_li {
      let uuid = register_drive_uuid(
        &mut seen_uuid,
        info.vol_uuid,
        &format!("peer#{peer_addr}-d{}", info.drive_id),
      )?;
      let cli = PeerObjClient::remote_reconnect(
        Rc::clone(&peer_conn),
        info.drive_id,
        Duration::from_secs(5),
      );
      remote_specs.push(DriveSpec::new(
        format_vol_endpoint(uuid),
        SlotStore {
          uuid,
          store: NodeObjDrive::Remote(Rc::new(cli)),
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
  Ok(host_drive_li)
}

fn unwrap_ec_sets(sets: Vec<ErasureSetCfg<SlotStore>>) -> Vec<ErasureSetCfg<NodeObjDrive>> {
  sets
    .into_iter()
    .map(|set| ErasureSetCfg {
      set_id: set.set_id,
      drive_li: set
        .drive_li
        .into_iter()
        .map(|d| DriveSpec {
          endpoint: d.endpoint,
          online: d.online,
          store: d.store.store,
        })
        .collect(),
    })
    .collect()
}

fn restore_ec_sets(
  stored: &EcPoolLayout,
  host_drive_li: Vec<Vec<DriveSpec<SlotStore>>>,
  ec_k: u8,
  ec_m: u8,
) -> Result<Vec<ErasureSetCfg<NodeObjDrive>>> {
  let set_width = usize::from(ec_k) + usize::from(ec_m);
  let total_drives: usize = host_drive_li.iter().map(Vec::len).sum();
  if stored.ec_k != ec_k || stored.ec_m != ec_m || stored.slots.len() != total_drives {
    return Err(Error::Invalid(format!(
      "persisted EC pool layout mismatch: stored ({}+{}, slots={}) != configured ({}+{}, drives={total_drives})",
      stored.ec_k,
      stored.ec_m,
      stored.slots.len(),
      ec_k,
      ec_m
    )));
  }
  if total_drives < set_width || !total_drives.is_multiple_of(set_width) {
    return Err(Error::Invalid(format!(
      "EC profile ({ec_k}+{ec_m}={set_width} drives/set) mismatches mounted cluster drive count {total_drives}"
    )));
  }
  let mut drive_map: HashMap<[u8; 16], DriveSpec<NodeObjDrive>> =
    HashMap::with_capacity(total_drives);
  for host in host_drive_li {
    for spec in host {
      drive_map.insert(
        spec.store.uuid,
        DriveSpec {
          endpoint: spec.endpoint,
          online: spec.online,
          store: spec.store.store,
        },
      );
    }
  }
  let mut ordered_li = Vec::with_capacity(stored.slots.len());
  for &slot_uuid in &stored.slots {
    let Some(spec) = drive_map.remove(&slot_uuid) else {
      return Err(Error::Invalid(format!(
        "persisted EC pool layout mismatch: slot `{}` missing or duplicated among mounted volumes",
        format_vol_endpoint(slot_uuid)
      )));
    };
    ordered_li.push(spec);
  }
  Ok(
    ordered_li
      .chunks_exact(set_width)
      .enumerate()
      .map(|(sidx, chunk)| ErasureSetCfg {
        set_id: SetId(u32::try_from(sidx + 1).unwrap_or(u32::MAX)),
        drive_li: chunk.to_vec(),
      })
      .collect(),
  )
}

fn derive_meta_writer_id(cfg: &DaemonCfg, primary: &LocalDiskObj) -> u64 {
  let vol_hash = hash64(&primary.vol_uuid());
  if let Some(node_id) = cfg.engine.node_id.filter(|&id| id != 0) {
    return (u64::from(node_id) << 32) | u64::from((vol_hash as u32).max(1));
  }
  vol_hash.max(1)
}

fn is_transient_cold_start_err(err: &ObjErr) -> bool {
  matches!(err, ObjErr::AlreadyExists | ObjErr::VersionConflict { .. })
    || matches!(err, ObjErr::Backend(msg) if msg.contains("unresolved prepare") || msg.contains("wal quorum") || msg.contains("wal prepared slot"))
}

async fn cold_start_backoff(writer_id: u64, attempt: usize, stop: &Shutdown) -> Result<()> {
  let spread = ((writer_id >> 32).wrapping_mul(17).wrapping_add(writer_id)) % 23;
  let jitter = spread + (attempt as u64) * 7 + 3;
  if sleep_stop(Some(stop), Duration::from_millis(jitter)).await {
    return Err(Error::Server(String::from(
      "obj pool startup aborted on stop",
    )));
  }
  Ok(())
}

fn decode_and_restore_layout(
  raw: &[u8],
  host_drive_li: Vec<Vec<DriveSpec<SlotStore>>>,
  ec_k: u8,
  ec_m: u8,
) -> Result<Vec<ErasureSetCfg<NodeObjDrive>>> {
  let stored = decode_ec_pool_layout(raw)?;
  restore_ec_sets(&stored, host_drive_li, ec_k, ec_m)
}

async fn resolve_or_persist_ec_layout(
  meta_store: &NodePoolMetaStore,
  local_drives: &[LocalDiskObj],
  host_drive_li: Vec<Vec<DriveSpec<SlotStore>>>,
  ec: (u8, u8),
  writer_id: u64,
  stop: &Shutdown,
) -> Result<Vec<ErasureSetCfg<NodeObjDrive>>> {
  let (ec_k, ec_m) = ec;
  let layout_key = ObjKey::parse(POOL_LAYOUT_KEY)
    .map_err(|err| Error::Server(format!("invalid pool_layout key: {err}")))?;
  let is_multi_host = host_drive_li.len() > 1;
  const MAX_LAYOUT_ATTEMPTS: usize = 12;

  for attempt in 0..MAX_LAYOUT_ATTEMPTS {
    if stop.hit() {
      return Err(Error::Server(String::from(
        "obj pool startup aborted on stop",
      )));
    }
    match meta_store.get(&layout_key).await {
      Ok(obj) => return decode_and_restore_layout(&obj.data, host_drive_li, ec_k, ec_m),
      Err(ObjErr::NotFound) => {
        if !is_multi_host {
          for (idx, sec) in local_drives.iter().enumerate().skip(1) {
            if sec.get(&layout_key).await.is_ok() {
              return Err(Error::Invalid(format!(
                "persisted EC pool layout mismatch: primary drive lacks {POOL_LAYOUT_KEY} present on local drive {idx}"
              )));
            }
          }
        }
        let initial_sets = build_initial_ec_sets(host_drive_li.clone(), ec_k, ec_m)?;
        let slots = initial_sets
          .iter()
          .flat_map(|s| s.drive_li.iter().map(|d| d.store.uuid))
          .collect();
        let encoded = encode_ec_layout(&EcPoolLayout { ec_k, ec_m, slots });
        match meta_store
          .put(&layout_key, &encoded, PutCond::if_absent())
          .await
        {
          Ok(_) => return Ok(unwrap_ec_sets(initial_sets)),
          Err(ref err) if is_transient_cold_start_err(err) => {
            match meta_store.get(&layout_key).await {
              Ok(obj) => return decode_and_restore_layout(&obj.data, host_drive_li, ec_k, ec_m),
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

pub(super) async fn open_persisted_ec_pool(
  cfg: &DaemonCfg,
  core_idx: usize,
  local_drives: &[LocalDiskObj],
  ec_k: u8,
  ec_m: u8,
  stop: &Shutdown,
) -> Result<PoolCluster<NodeObjDrive, NodePoolMetaStore>> {
  let primary = local_drives
    .first()
    .cloned()
    .ok_or_else(|| Error::Invalid(String::from("EC pool requires at least one primary drive")))?;
  let host_drive_li = gather_cluster_ec_drives(cfg, core_idx, local_drives, stop).await?;
  let writer_id = derive_meta_writer_id(cfg, &primary);
  let meta_store = if host_drive_li.len() > 1 {
    let raw_hosts: Vec<Vec<DriveSpec<NodeObjDrive>>> = host_drive_li
      .iter()
      .map(|host| {
        host
          .iter()
          .map(|d| DriveSpec {
            endpoint: d.endpoint.clone(),
            online: d.online,
            store: d.store.store.clone(),
          })
          .collect()
      })
      .collect();
    NodePoolMetaStore::replicated_from_hosts(&raw_hosts, writer_id)
      .map_err(|err| Error::Invalid(format!("init replicated pool metadata failed: {err}")))?
  } else {
    NodePoolMetaStore::Single(primary)
  };
  let sets = resolve_or_persist_ec_layout(
    &meta_store,
    local_drives,
    host_drive_li,
    (ec_k, ec_m),
    writer_id,
    stop,
  )
  .await?;
  let mut profile = single_drive_profile(u32::from(ec_k.max(1)) * 4096);
  profile.data_cnt = ec_k;
  profile.parity_cnt = ec_m;
  let pool_cfg = PoolCfg::new(PoolId(1), profile, 100, sets);

  const MAX_OPEN_ATTEMPTS: usize = 12;
  for attempt in 0..MAX_OPEN_ATTEMPTS {
    if stop.hit() {
      return Err(Error::Server(String::from(
        "obj pool startup aborted on stop",
      )));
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
    match PoolCluster::open(meta_store.clone(), cluster_cfg, vec![pool_cfg.clone()]).await {
      Ok(cluster) => return Ok(cluster),
      Err(PoolErr::StaleTicket) if attempt + 1 < MAX_OPEN_ATTEMPTS => {
        cold_start_backoff(writer_id, attempt, stop).await?
      }
      Err(PoolErr::Obj(ref oerr))
        if is_transient_cold_start_err(oerr) && attempt + 1 < MAX_OPEN_ATTEMPTS =>
      {
        cold_start_backoff(writer_id, attempt, stop).await?;
      }
      Err(err) => return Err(Error::Invalid(format!("PoolCluster open failed: {err}"))),
    }
  }
  Err(Error::Invalid(String::from(
    "PoolCluster open failed after concurrent retries",
  )))
}
