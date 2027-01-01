//! EC pool layout binary codec, drive slot mapping, and deterministic peer ordering (`DF1_11`).

use std::net::{IpAddr, SocketAddr};

use anydb_base::encode_hex;
use anydb_obj_pool::{DriveLocator, DriveSpec, ErasureSetCfg, host_interleaved_set};
use anydb_obj_server::FreshGroup;
use anydb_spi_type::{NodeEndpointSet, NodeId, PlaneMask, SetId, offset_peer_addr};
use crc32c_simd::{TAG_TRAILER_LEN, seal_tagged_frame, verify_tagged_frame};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  super::POOL_LAYOUT_KEY,
  replicas::{find_peer_endpoint_set, mapped_bulk_endpoint_set},
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  server::obj_adapter::NodeObjDrive,
};

const EC_LAYOUT_MAGIC: [u8; 4] = *b"PECL";
const EC_LAYOUT_VERSION: u8 = 1;
const EC_LAYOUT_HDR_LEN: usize = 8;

/// Decoded metadata header and drive UUID slots from persisted `sys/node/pool_layout` (`DF1_11`).
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct EcPoolLayout {
  /// Configured data shard count (`k`).
  pub ec_k: u8,
  /// Configured parity shard count (`m`).
  pub ec_m: u8,
  /// Ordered 16-byte drive volume UUIDs across all erasure sets.
  pub slots: Vec<[u8; 16]>,
}

#[derive(Clone)]
pub(super) struct SlotStore {
  pub(super) uuid: [u8; 16],
  pub(super) store: NodeObjDrive,
  pub(super) locator: DriveLocator,
}

pub(super) fn encode_ec_layout(layout: &EcPoolLayout) -> Vec<u8> {
  let payload = icode::encode(&layout.slots);
  let mut out = Vec::with_capacity(EC_LAYOUT_HDR_LEN + payload.len() + TAG_TRAILER_LEN);
  out.extend_from_slice(&EC_LAYOUT_MAGIC);
  out.push(EC_LAYOUT_VERSION);
  out.push(layout.ec_k);
  out.push(layout.ec_m);
  out.push(0);
  out.extend_from_slice(&payload);
  out.resize(out.len() + TAG_TRAILER_LEN, 0);
  let sealed = seal_tagged_frame(&mut out);
  debug_assert!(sealed);
  out
}

/// Decodes and verifies a `PECL` binary `sys/node/pool_layout` payload (`DF1_11`).
///
/// # Errors
///
/// Returns [`Error::Server`] if magic, version, flags, CRC32C, or `icode` decoding fails.
pub fn decode_ec_pool_layout(raw: &[u8]) -> Result<EcPoolLayout> {
  if raw.len() < EC_LAYOUT_HDR_LEN + TAG_TRAILER_LEN {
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
  let Some(body) = verify_tagged_frame(raw) else {
    return Err(Error::Server(format!(
      "corrupt {POOL_LAYOUT_KEY}: crc32c mismatch"
    )));
  };
  let slots: Vec<[u8; 16]> = icode::decode(&body[EC_LAYOUT_HDR_LEN..]).map_err(|err| {
    Error::Server(format!(
      "corrupt {POOL_LAYOUT_KEY}: icode decode failed: {err}"
    ))
  })?;
  if icode::encode(&slots).as_slice() != &body[EC_LAYOUT_HDR_LEN..] {
    return Err(Error::Server(format!(
      "corrupt {POOL_LAYOUT_KEY}: trailing bytes after slots"
    )));
  }
  Ok(EcPoolLayout {
    ec_k: raw[5],
    ec_m: raw[6],
    slots,
  })
}

pub(super) fn format_vol_endpoint(vol_uuid: [u8; 16]) -> String {
  format!("vol#{}", encode_hex(&vol_uuid))
}

pub(super) fn register_drive_uuid(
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

pub(super) fn slot_groups_by_host(
  total_hosts: usize,
  total_slots: usize,
  ec_k: u8,
  ec_m: u8,
) -> Result<Vec<Vec<usize>>> {
  let set_width = usize::from(ec_k) + usize::from(ec_m);
  if total_hosts == 0
    || set_width == 0
    || total_slots < set_width
    || !total_slots.is_multiple_of(set_width)
    || !total_slots.is_multiple_of(total_hosts)
  {
    return Err(Error::Invalid(format!(
      "cannot map {total_slots} slots onto {total_hosts} hosts for EC ({ec_k}+{ec_m})"
    )));
  }
  let per_host = total_slots / total_hosts;
  let mut groups = vec![Vec::with_capacity(per_host); total_hosts];
  if total_hosts == 1 || !set_width.is_multiple_of(per_host) {
    for (hidx, group) in groups.iter_mut().enumerate() {
      for didx in 0..per_host {
        group.push(didx * total_hosts + hidx);
      }
    }
    return Ok(groups);
  }
  let hosts_per_set = (set_width / per_host).max(1);
  if !total_hosts.is_multiple_of(hosts_per_set) {
    return Err(Error::Invalid(format!(
      "cluster host count {total_hosts} is not divisible by {hosts_per_set} hosts/set"
    )));
  }
  for (hidx, group) in groups.iter_mut().enumerate() {
    let chunk_idx = hidx / hosts_per_set;
    let local_h = hidx % hosts_per_set;
    for didx in 0..per_host {
      group.push(chunk_idx * set_width + didx * hosts_per_set + local_h);
    }
  }
  Ok(groups)
}

pub(super) fn build_initial_ec_sets(
  host_drive_li: Vec<Vec<DriveSpec<SlotStore>>>,
  ec_k: u8,
  ec_m: u8,
) -> Result<Vec<ErasureSetCfg<SlotStore>>> {
  let set_width = usize::from(ec_k) + usize::from(ec_m);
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

type RestoredEcSets = (
  Vec<ErasureSetCfg<NodeObjDrive>>,
  Vec<(Box<str>, DriveLocator)>,
);

pub(super) fn restore_ec_sets(
  stored: &EcPoolLayout,
  host_drive_li: Vec<Vec<DriveSpec<SlotStore>>>,
  ec_k: u8,
  ec_m: u8,
) -> Result<RestoredEcSets> {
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
  let mut drive_map: HashMap<[u8; 16], (DriveSpec<NodeObjDrive>, DriveLocator)> =
    HashMap::with_capacity(total_drives);
  for host in host_drive_li {
    for spec in host {
      drive_map.insert(
        spec.store.uuid,
        (
          DriveSpec {
            endpoint: spec.endpoint,
            online: spec.online,
            store: spec.store.store,
          },
          spec.store.locator,
        ),
      );
    }
  }
  let mut ordered_li = Vec::with_capacity(stored.slots.len());
  let mut locator_li = Vec::with_capacity(stored.slots.len());
  for &slot_uuid in &stored.slots {
    let Some((spec, locator)) = drive_map.remove(&slot_uuid) else {
      return Err(Error::Invalid(format!(
        "persisted EC pool layout mismatch: slot `{}` missing or duplicated among mounted volumes",
        format_vol_endpoint(slot_uuid)
      )));
    };
    locator_li.push((spec.endpoint.clone(), locator));
    ordered_li.push(spec);
  }
  let sets = ordered_li
    .chunks_exact(set_width)
    .enumerate()
    .map(|(sidx, chunk)| ErasureSetCfg {
      set_id: SetId(u32::try_from(sidx + 1).unwrap_or(u32::MAX)),
      drive_li: chunk.to_vec(),
    })
    .collect();
  Ok((sets, locator_li))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in super::super) struct PeerHostGroup {
  pub(in super::super) node_id: Option<NodeId>,
  pub(in super::super) is_self: bool,
  pub(in super::super) addrs: Vec<SocketAddr>,
  pub(in super::super) primary: SocketAddr,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum HostGroupKey {
  SelfHost,
  Node(u64),
  Addr(SocketAddr),
}

fn addr_sort_key(a: SocketAddr) -> ((u8, u128), u16) {
  let ip_key = match a.ip() {
    IpAddr::V4(v4) => (0_u8, u128::from(u32::from(v4))),
    IpAddr::V6(v6) => (1_u8, u128::from(v6)),
  };
  (ip_key, a.port())
}

/// Returns deduplicated non-unspecified local object RPC addresses merged from
/// `effective_peer_listen_li` (`+1`) and `advertise_endpoint_li` `BULK` mappings.
pub(super) fn self_obj_addr_set(cfg: &DaemonCfg) -> Vec<SocketAddr> {
  let mut addrs = Vec::new();
  let mut push = |addr: SocketAddr| {
    if !addr.ip().is_unspecified() && addr.port() != 0 && !addrs.contains(&addr) {
      addrs.push(addr);
    }
  };
  for base in cfg
    .dir_services
    .effective_peer_listen_li(cfg.node.peer_listen)
  {
    if !base.ip().is_unspecified() && base.port() != 0 {
      push(offset_peer_addr(base, 1));
    }
  }
  if let Some(eps) = &cfg.dir_services.advertise_endpoint_li {
    for ep in eps.for_plane(PlaneMask::BULK) {
      let addr = if ep.plane.intersects(PlaneMask::DATA | PlaneMask::CONTROL) {
        offset_peer_addr(ep.addr, 1)
      } else {
        ep.addr
      };
      push(addr);
    }
  }
  sort_peer_addr_li(&mut addrs);
  addrs
}

pub(super) fn self_obj_addrs(cfg: &DaemonCfg) -> Vec<SocketAddr> {
  self_obj_addr_set(cfg)
}

/// Sorts and deduplicates peer endpoints by binary IP order then port without heap allocation.
pub fn sort_peer_addr_li(addr_li: &mut Vec<SocketAddr>) {
  addr_li.sort_by_key(|&a| addr_sort_key(a));
  addr_li.dedup();
}

/// Groups flat `obj_peer_li` addresses into logical hosts using `self_obj_addr_set`,
/// `peer_sets`, and static `consensus_peer_li` hints, falling back to singleton groups.
pub(in super::super) fn peer_host_groups(
  cfg: &DaemonCfg,
  peer_sets: &[(NodeId, NodeEndpointSet)],
) -> Vec<PeerHostGroup> {
  if cfg.node.obj_peer_li.is_empty() {
    return Vec::new();
  }
  let self_addrs = self_obj_addr_set(cfg);
  let self_node_id = cfg
    .engine
    .shared
    .node_id
    .filter(|&id| id != 0)
    .map(|id| NodeId::new(u64::from(id)));
  let mut all_addrs = Vec::with_capacity(cfg.node.obj_peer_li.len() + 1);
  for &addr in &cfg.node.obj_peer_li {
    if !all_addrs.contains(&addr) {
      all_addrs.push(addr);
    }
  }
  if !self_addrs.iter().any(|a| all_addrs.contains(a))
    && let Some(&self_addr) = self_addrs.first()
  {
    all_addrs.push(self_addr);
  }
  let mut keyed: Vec<(HostGroupKey, PeerHostGroup)> = Vec::with_capacity(all_addrs.len());
  for addr in all_addrs {
    let (key, node_id, is_self) = if self_addrs.contains(&addr) {
      (HostGroupKey::SelfHost, self_node_id, true)
    } else if let Some((nid, _)) = find_peer_endpoint_set(peer_sets, "", Some(addr)) {
      if self_node_id == Some(nid) {
        (HostGroupKey::SelfHost, self_node_id, true)
      } else {
        (HostGroupKey::Node(nid.0), Some(nid), false)
      }
    } else if let Some(&(cid, _)) = cfg
      .node
      .consensus_peer_li
      .iter()
      .find(|&&(cid, c_addr)| cid != 0 && addr.port() != 0 && c_addr == offset_peer_addr(addr, 1))
    {
      let nid = NodeId::new(u64::from(cid));
      if self_node_id == Some(nid) {
        (HostGroupKey::SelfHost, self_node_id, true)
      } else {
        (HostGroupKey::Node(nid.0), Some(nid), false)
      }
    } else {
      (HostGroupKey::Addr(addr), None, false)
    };
    if let Some((_, group)) = keyed.iter_mut().find(|(k, _)| *k == key) {
      group.addrs.push(addr);
    } else {
      keyed.push((
        key,
        PeerHostGroup {
          node_id,
          is_self,
          addrs: vec![addr],
          primary: addr,
        },
      ));
    }
  }
  let mut groups: Vec<PeerHostGroup> = keyed
    .into_iter()
    .map(|(_, mut group)| {
      sort_peer_addr_li(&mut group.addrs);
      group.primary = group.addrs[0];
      group
    })
    .collect();
  groups.sort_by_key(|g| addr_sort_key(g.primary));
  groups
}

pub(super) fn peer_addresses(cfg: &DaemonCfg) -> Vec<SocketAddr> {
  peer_host_groups(cfg, &[])
    .into_iter()
    .map(|g| g.primary)
    .collect()
}

pub(super) fn fresh_group_from_groups(groups: &[PeerHostGroup], ec_k: u8, ec_m: u8) -> FreshGroup {
  FreshGroup {
    ec_k,
    ec_m,
    members: groups.iter().map(|g| g.primary.to_string()).collect(),
  }
}

pub(in super::super) fn fresh_group(cfg: &DaemonCfg, ec_k: u8, ec_m: u8) -> FreshGroup {
  fresh_group_from_groups(&peer_host_groups(cfg, &[]), ec_k, ec_m)
}

pub(super) fn find_static_host_group<'a>(
  groups: &'a [PeerHostGroup],
  node_id: &str,
  addr: Option<SocketAddr>,
) -> Option<&'a PeerHostGroup> {
  if !node_id.is_empty()
    && let Ok(raw_id) = node_id.parse::<u64>()
    && let Some(g) = groups
      .iter()
      .find(|g| g.node_id == Some(NodeId::new(raw_id)))
  {
    return Some(g);
  }
  addr.and_then(|a| groups.iter().find(|g| g.addrs.contains(&a)))
}

pub(super) fn collect_offline_peer_addrs(
  groups: &[PeerHostGroup],
  connected: &HashSet<SocketAddr>,
  peer_sets: &[(NodeId, NodeEndpointSet)],
) -> HashSet<SocketAddr> {
  let mut offline = HashSet::new();
  for g in groups.iter().filter(|g| !g.is_self) {
    let mut group_addrs = g.addrs.clone();
    let nid_s = g.node_id.map_or_else(String::new, |id| id.0.to_string());
    if let Some((_, set)) = find_peer_endpoint_set(peer_sets, &nid_s, Some(g.primary))
      && let Some(bulk) = mapped_bulk_endpoint_set(set, Some(g.primary))
    {
      for ep in bulk.iter() {
        if !group_addrs.contains(&ep.addr) {
          group_addrs.push(ep.addr);
        }
      }
    }
    if group_addrs.iter().any(|a| connected.contains(a)) {
      continue;
    }
    for a in group_addrs {
      offline.insert(a);
    }
  }
  offline
}
