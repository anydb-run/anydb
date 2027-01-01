//! Read-only discovery precedes construction of the repairing quorum store.

use core::time::Duration;
use std::{net::SocketAddr, rc::Rc};

use anydb_net::Shutdown;
use anydb_obj_pool::{DriveLocator, DriveSpec, PoolCluster};
use anydb_obj_server::{FreshGroup, ObjPeerConn, PeerObjClient};
use anydb_obj_wal_rep::{ReplicaNode, ReplicaProbe, WriteVer, probe_replica};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore};
use anydb_spi_type::{
  MAX_NODE_ENDPOINTS, NodeEndpoint, NodeEndpointSet, NodeId, PlaneMask, offset_peer_addr,
};
use hio::PlatDriver;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt, hash64};

use super::{
  super::{
    init_intent::MPOOL_INIT_INTENT_KEY,
    rpc::{PeerObjRpcConn, peer_security, wait::sleep_stop},
    vol_owner::{find_local_init_intent, local_ec_claim, local_foreign_claim, verify_local_li},
  },
  EcPoolLayout, LocalDiskObj, NodeObjDrive, NodePoolMetaStore, POOL_LAYOUT_KEY, SlotStore,
  build_initial_ec_sets, cold_start_backoff, decode_ec_pool_layout,
  layout::{find_static_host_group, format_vol_endpoint, peer_host_groups, slot_groups_by_host},
  topo_resolver::{
    EC_DRIVE_RPC_TIMEOUT, make_disconnected_peer_conn, make_disconnected_peer_conn_from_endpoints,
    wrap_remote_drive,
  },
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
};

type Host = Vec<DriveSpec<SlotStore>>;
type Uuid = [u8; 16];
type PeerConnEntry = (SocketAddr, Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>);

const MPOOL_LAYOUT_KEY: &str = "m/sys/node/pool_layout";
const TOPO_HEAD_KEY: &str = "sys/pool/topo/head";
const MAX_DISCOVERY_ATTEMPTS: usize = 12;

fn invalid(reason: &str) -> Error {
  Error::Invalid(format!("EC metadata discovery failed: {reason}"))
}

// Recover the historical per-host order by projecting the interleaved layout
// onto the mounted volumes. Verify the complete interleave before using it.
fn restore_order(hosts: &mut [Host], raw: &[u8], ec: (u8, u8)) -> Result<EcPoolLayout> {
  let stored = decode_ec_pool_layout(raw)?;
  if (stored.ec_k, stored.ec_m) != ec {
    return Err(invalid("stored profile mismatch"));
  }
  let rank: HashMap<_, _> = stored
    .slots
    .iter()
    .copied()
    .enumerate()
    .map(|(i, id)| (id, i))
    .collect();
  for host in &mut *hosts {
    host.sort_unstable_by_key(|d| rank.get(&d.store.uuid).copied());
  }
  let sets = build_initial_ec_sets(hosts.to_vec(), ec.0, ec.1)?;
  if !sets
    .iter()
    .flat_map(|set| set.drive_li.iter().map(|d| d.store.uuid))
    .eq(stored.slots.iter().copied())
  {
    return Err(invalid("volume membership or interleave changed"));
  }
  Ok(stored)
}

fn selected(hosts: &[Host]) -> Result<Vec<&DriveSpec<SlotStore>>> {
  let mut drives = hosts.iter().filter_map(|h| h.first()).collect::<Vec<_>>();
  if drives.len() != hosts.len() {
    return Err(invalid("empty host"));
  }
  if drives.len().is_multiple_of(2) {
    if let Some(extra) = hosts.iter().find_map(|host| host.get(1)) {
      drives.push(extra);
    } else {
      drives.pop();
    }
  }
  if drives.len() < 3 {
    return Err(invalid("insufficient replicas"));
  }
  Ok(drives)
}

fn local_drive_li(hosts: &[Host]) -> Vec<(&LocalDiskObj, Uuid)> {
  hosts
    .iter()
    .flatten()
    .filter_map(|d| match &d.store.store {
      NodeObjDrive::Local(disk) => Some((disk, d.store.uuid)),
      NodeObjDrive::Remote(_) => None,
      #[cfg(feature = "quic-mtls")]
      NodeObjDrive::RemotePeer(_) => None,
    })
    .collect()
}

async fn all_new(hosts: &[Host], config: &FreshGroup) -> Result<bool> {
  if config.members.len() != hosts.len() {
    return Err(invalid("ambiguous peer membership"));
  }
  for host in hosts {
    let Some(first) = host.first() else {
      return Err(invalid("empty host"));
    };
    match &first.store.store {
      NodeObjDrive::Local(_) => {
        if !host
          .iter()
          .all(|d| matches!(&d.store.store, NodeObjDrive::Local(disk) if disk.formatted_here()))
        {
          return Ok(false);
        }
      }
      NodeObjDrive::Remote(client) => {
        let mut mounted = client
          .freshly_mounted_volumes(config)
          .await
          .map_err(|err| Error::Server(format!("confirm fresh EC volumes: {err}")))?;
        mounted.sort_unstable();
        if !mounted.into_iter().eq(host.iter().map(|d| d.store.uuid)) {
          return Ok(false);
        }
      }
      #[cfg(feature = "quic-mtls")]
      NodeObjDrive::RemotePeer(client) => {
        let mut mounted = client
          .freshly_mounted_volumes(config)
          .await
          .map_err(|err| Error::Server(format!("confirm fresh EC volumes: {err}")))?;
        mounted.sort_unstable();
        if !mounted.into_iter().eq(host.iter().map(|d| d.store.uuid)) {
          return Ok(false);
        }
      }
    }
  }
  Ok(true)
}

async fn inspect(
  hosts: &[Host],
  key: &ObjKey,
) -> Result<(Option<Vec<u8>>, HashSet<Uuid>, HashSet<Uuid>)> {
  let mut votes = HashSet::new();
  let mut first = None;
  let mut pending = HashSet::new();
  for drive in hosts.iter().flatten() {
    match probe_replica(&drive.store.store, key)
      .await
      .map_err(|err| Error::Server(format!("probe EC volume {}: {err}", drive.endpoint)))?
    {
      ReplicaProbe::Empty => (),
      ReplicaProbe::Unresolved => {
        pending.insert(drive.store.uuid);
      }
      ReplicaProbe::Committed { ver, data } => {
        if let Some((stamp, bytes)) = &first {
          if *stamp != ver || *bytes != data {
            return Err(invalid("conflicting committed layouts"));
          }
        } else {
          first = Some((ver, data));
        }
        votes.insert(drive.store.uuid);
      }
    }
  }
  Ok((first.map(|(_, bytes)| bytes), votes, pending))
}

pub(super) async fn local(
  drives: &[LocalDiskObj],
  ec: (u8, u8),
) -> Result<(NodePoolMetaStore, Option<Vec<u8>>)> {
  let key = ObjKey::parse(POOL_LAYOUT_KEY).map_err(|_| invalid("invalid layout key"))?;
  let mut prior = None;
  for (idx, drive) in drives.iter().enumerate() {
    match probe_replica(drive, &key).await {
      Ok(ReplicaProbe::Empty) => (),
      Ok(_) => return Err(invalid("replicated layout on a single-host mount")),
      Err(err) => return Err(Error::Server(format!("probe local EC replica: {err}"))),
    }
    match drive.get(&key).await {
      Ok(obj) if prior.is_none() => prior = Some((idx, obj.data)),
      Ok(_) => return Err(invalid("multiple local layouts")),
      Err(ObjErr::NotFound) => (),
      Err(err) => return Err(Error::Server(format!("read local EC layout: {err}"))),
    }
  }
  let intent_found = find_local_init_intent(drives, ec).await?;
  if let Some((primary_idx, raw)) = prior {
    let local_li: Vec<(&LocalDiskObj, Uuid)> = drives.iter().map(|d| (d, d.vol_uuid())).collect();
    let layout = decode_ec_pool_layout(&raw)?;
    if (layout.ec_k, layout.ec_m) != ec {
      return Err(invalid("stored profile mismatch"));
    }
    if layout.slots.len() != drives.len()
      || drives
        .iter()
        .any(|drive| !layout.slots.contains(&drive.vol_uuid()))
    {
      return Err(invalid("volume membership or interleave changed"));
    }
    let intent = intent_found.as_ref().map(|(_, intent)| intent);
    verify_local_li(&local_li, &layout, intent).await?;
    let primary = drives
      .get(primary_idx)
      .ok_or_else(|| invalid("missing layout drive"))?;
    return Ok((NodePoolMetaStore::Single(primary.clone()), Some(raw)));
  }
  if let Some((intent_drive, intent)) = intent_found {
    for drive in drives {
      if let Some(raw) = local_foreign_claim(drive).await? {
        return Err(invalid(&format!(
          "local EC volume already claimed by `{raw}`"
        )));
      }
    }
    let local_li: Vec<(&LocalDiskObj, Uuid)> = drives.iter().map(|d| (d, d.vol_uuid())).collect();
    verify_local_li(&local_li, &intent.layout(), Some(&intent)).await?;
    return Ok((NodePoolMetaStore::Single(intent_drive), None));
  }
  for drive in drives {
    if let Some(raw) = local_ec_claim(drive).await? {
      return Err(invalid(&format!(
        "local EC volume already claimed by `{raw}`"
      )));
    }
  }
  if !drives.iter().all(LocalDiskObj::formatted_here) {
    return Err(invalid(
      "missing layout on previously mounted volume; restore metadata before retrying",
    ));
  }
  let primary = drives.first().ok_or_else(|| invalid("no local volumes"))?;
  Ok((NodePoolMetaStore::Single(primary.clone()), None))
}

pub(super) async fn resolve(
  hosts: &mut [Host],
  config: &FreshGroup,
  writer: u64,
  stop: &Shutdown,
) -> Result<(NodePoolMetaStore, Option<Vec<u8>>)> {
  let key = ObjKey::parse(POOL_LAYOUT_KEY).map_err(|_| invalid("invalid layout key"))?;
  for host in &mut *hosts {
    host.sort_unstable_by_key(|d| d.store.uuid);
  }
  // A peer can be publishing its first layout during the scan. Empty slots
  // alone never authorize the creation of a new layout on an existing volume.
  for attempt in 0..MAX_DISCOVERY_ATTEMPTS {
    if stop.hit() {
      return Err(Error::Stopped);
    }
    let (layout, votes, pending) = inspect(hosts, &key).await?;
    if let Some(raw) = &layout {
      let stored = restore_order(hosts, raw, (config.ec_k, config.ec_m))?;
      let local_li = local_drive_li(hosts);
      verify_local_li(&local_li, &stored, None).await?;
    } else {
      let local_li = local_drive_li(hosts);
      let all_fresh_local = local_li.iter().all(|(d, _)| d.formatted_here());
      let mut retry = false;
      for &(drive, _) in &local_li {
        if let Some(raw) = local_ec_claim(drive).await? {
          // A lagging fresh cold-start node can observe a peer's replicated
          // layout slot before that peer's layout is visible to the scan.
          if all_fresh_local
            && matches!(raw, MPOOL_LAYOUT_KEY | MPOOL_INIT_INTENT_KEY)
            && attempt + 1 < MAX_DISCOVERY_ATTEMPTS
          {
            retry = true;
            break;
          }
          return Err(invalid(&format!(
            "local EC volume already claimed by `{raw}`"
          )));
        }
      }
      if retry {
        cold_start_backoff(writer, attempt, stop).await?;
        continue;
      }
    }
    let group = selected(hosts)?;
    if votes
      .iter()
      .any(|id| !group.iter().any(|d| d.store.uuid == *id))
    {
      return Err(invalid(
        "layout committed outside the original replica group",
      ));
    }
    // A slower member can retain a prepare after a quorum has committed.
    // Never count that prepare as a vote or as proof of an empty group.
    let known = votes.len() > group.len() / 2
      && pending
        .iter()
        .all(|id| group.iter().any(|d| d.store.uuid == *id));
    if known || (layout.is_none() && pending.is_empty() && all_new(hosts, config).await?) {
      let replicas = group
        .into_iter()
        .map(|d| ReplicaNode::new(d.endpoint.as_ref(), d.store.store.clone()))
        .collect();
      let store = NodePoolMetaStore::replicated(replicas, writer)
        .map_err(|err| Error::Invalid(format!("init replicated pool metadata failed: {err}")))?;
      return Ok((store, layout));
    }
    cold_start_backoff(writer, attempt, stop).await?;
  }
  Err(invalid(
    "no verified layout majority or first-mount evidence",
  ))
}

/// Parameters required for degraded cold-start discovery with offline peers.
pub(super) struct DegradedResolveCtx<'a> {
  pub(super) hosts: &'a mut Vec<Host>,
  pub(super) peer_conns: &'a mut Vec<PeerConnEntry>,
  pub(super) cfg: &'a DaemonCfg,
  pub(super) core_idx: usize,
  pub(super) config: &'a FreshGroup,
  pub(super) writer: u64,
  pub(super) offline_peer_addrs: &'a HashSet<SocketAddr>,
  pub(super) peer_endpoints: &'a [(NodeId, NodeEndpointSet)],
}

fn endpoint_set_matches_bulk(set: &NodeEndpointSet, addr: SocketAddr) -> bool {
  set.for_plane(PlaneMask::BULK).any(|ep| {
    ep.addr == addr
      || (ep.plane.intersects(PlaneMask::DATA | PlaneMask::CONTROL)
        && offset_peer_addr(ep.addr, 1) == addr)
  })
}

pub(super) fn mapped_bulk_endpoint_set(
  set: &NodeEndpointSet,
  raw_addr: Option<SocketAddr>,
) -> Option<NodeEndpointSet> {
  // Colocated endpoints (`DATA | CONTROL` + `BULK`) listen for obj RPC at `port + 1`
  // unless `raw_addr` explicitly matched an unshifted colocated endpoint.
  let shift_colocated = !raw_addr.is_some_and(|addr| {
    set
      .for_plane(PlaneMask::BULK)
      .any(|ep| ep.plane.intersects(PlaneMask::DATA | PlaneMask::CONTROL) && ep.addr == addr)
  });
  let mut eps = Vec::new();
  for ep in set.for_plane(PlaneMask::BULK) {
    let addr = if shift_colocated && ep.plane.intersects(PlaneMask::DATA | PlaneMask::CONTROL) {
      offset_peer_addr(ep.addr, 1)
    } else {
      ep.addr
    };
    if !eps.iter().any(|seen: &NodeEndpoint| seen.addr == addr)
      && let Ok(mapped) =
        NodeEndpoint::new(addr, ep.net_class, PlaneMask::BULK, ep.nic_group, ep.weight)
    {
      eps.push(mapped);
    }
    if eps.len() >= MAX_NODE_ENDPOINTS {
      break;
    }
  }
  (!eps.is_empty())
    .then(|| NodeEndpointSet::new(eps).ok())
    .flatten()
}

pub(super) fn find_peer_endpoint_set<'a>(
  peer_endpoints: &'a [(NodeId, NodeEndpointSet)],
  node_id: &str,
  raw_addr: Option<SocketAddr>,
) -> Option<(NodeId, &'a NodeEndpointSet)> {
  if !node_id.is_empty()
    && let Ok(raw_id) = node_id.parse::<u64>()
    && let Some((nid, set)) = peer_endpoints.iter().find(|(nid, _)| nid.0 == raw_id)
  {
    return Some((*nid, set));
  }
  raw_addr.and_then(|addr| {
    peer_endpoints
      .iter()
      .find(|(_, set)| endpoint_set_matches_bulk(set, addr))
      .map(|(nid, set)| (*nid, set))
  })
}

pub(super) async fn stagger_degraded_cold_start(
  host_drive_li: &[Host],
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
    if host
      .iter()
      .any(|d| matches!(d.store.store, NodeObjDrive::Local(_)))
    {
      self_rank = Some(online_rank);
      break;
    }
    if host.iter().any(|d| {
      !degraded_set.contains(d.endpoint.as_ref())
        && d
          .store
          .locator
          .remote_addr
          .parse::<SocketAddr>()
          .is_ok_and(|addr| !offline_peer_addrs.contains(&addr))
    }) {
      online_rank += 1;
    }
  }
  let writer_hash = hash64(&writer_id.to_le_bytes());
  let rank = self_rank.unwrap_or((writer_hash as usize) % STAGGER_MAX_SLOTS);
  let slot = u64::try_from(rank % STAGGER_MAX_SLOTS).unwrap_or(0);
  let wrap = u64::try_from((rank / STAGGER_MAX_SLOTS) % 4)
    .unwrap_or(0)
    .saturating_mul(18_000);
  let delay_us = slot
    .saturating_mul(STAGGER_STEP_US)
    .saturating_add(wrap)
    .saturating_add(writer_hash % STAGGER_JITTER_US);
  if stop.hit() {
    return Err(Error::Stopped);
  }
  if delay_us > 0 && sleep_stop(Some(stop), Duration::from_micros(delay_us)).await {
    return Err(Error::Stopped);
  }
  Ok(())
}

async fn inspect_degraded(
  hosts: &[Host],
  key: &ObjKey,
) -> Result<(Option<Vec<u8>>, HashSet<Uuid>, HashSet<Uuid>, Vec<String>)> {
  let mut votes = HashSet::new();
  let mut first = None;
  let mut pending = HashSet::new();
  let mut probe_errs = Vec::new();
  for drive in hosts.iter().flatten() {
    match probe_replica(&drive.store.store, key).await {
      Ok(ReplicaProbe::Empty) => (),
      Err(err) => {
        log::warn!(
          "degraded EC metadata probe failed for {}: {err}",
          drive.endpoint
        );
        probe_errs.push(format!("{}: {err}", drive.endpoint));
      }
      Ok(ReplicaProbe::Unresolved) => {
        pending.insert(drive.store.uuid);
      }
      Ok(ReplicaProbe::Committed { ver, data }) => {
        if let Some((stamp, bytes)) = &first {
          if *stamp != ver || *bytes != data {
            return Err(invalid("conflicting committed layouts"));
          }
        } else {
          first = Some((ver, data));
        }
        votes.insert(drive.store.uuid);
      }
    }
  }
  Ok((first.map(|(_, bytes)| bytes), votes, pending, probe_errs))
}

async fn probe_latest_topo(hosts: &[Host]) -> Result<Option<Vec<u8>>> {
  let key = ObjKey::parse(TOPO_HEAD_KEY).map_err(|_| invalid("invalid topo head key"))?;
  let mut best: Option<(WriteVer, Vec<u8>)> = None;
  for drive in hosts.iter().flatten() {
    match probe_replica(&drive.store.store, &key).await {
      Ok(ReplicaProbe::Committed { ver, data })
        if best.as_ref().is_none_or(|(best_ver, _)| ver > *best_ver) =>
      {
        best = Some((ver, data));
      }
      Ok(_) => (),
      Err(err) => {
        log::warn!(
          "degraded EC topo head probe failed for {}: {err}",
          drive.endpoint
        );
      }
    }
  }
  Ok(best.map(|(_, bytes)| bytes))
}

fn orig_group_uuids(slots: &[Uuid], groups: &[Vec<usize>]) -> Result<Vec<Uuid>> {
  let mut out: Vec<Uuid> = Vec::with_capacity(groups.len() + 1);
  for group in groups {
    let Some(&first_slot) = group.first() else {
      return Err(invalid("empty host slot group"));
    };
    out.push(slots[first_slot]);
  }
  if out.len().is_multiple_of(2) {
    if let Some(&extra_slot) = groups.iter().find_map(|g| g.get(1)) {
      out.push(slots[extra_slot]);
    } else {
      out.pop();
    }
  }
  if out.len() < 3 {
    return Err(invalid("insufficient replicas"));
  }
  Ok(out)
}

fn build_locator_map(topo_raw: &[u8]) -> Result<HashMap<Uuid, DriveLocator>> {
  let pools = PoolCluster::<NodeObjDrive, NodePoolMetaStore>::decode_topo_pools(topo_raw)
    .map_err(|err| invalid(&format!("decode PTOP failed: {err}")))?;
  let mut map = HashMap::new();
  for pool in pools {
    for set in pool.sets {
      for drv in set.drives {
        if drv.locator.vol_uuid != [0; 16] {
          map.insert(drv.locator.vol_uuid, drv.locator);
        }
      }
    }
  }
  Ok(map)
}

fn fill_degraded_hosts(
  stored: &EcPoolLayout,
  host_slot_groups: &[Vec<usize>],
  online_map: &mut HashMap<Uuid, DriveSpec<SlotStore>>,
  locator_map: &HashMap<Uuid, DriveLocator>,
  ctx: &mut DegradedResolveCtx<'_>,
) -> Result<(Vec<Host>, Vec<Box<str>>)> {
  let sec = peer_security(ctx.cfg);
  let static_groups = peer_host_groups(ctx.cfg, ctx.peer_endpoints);
  let mut conn_by_addr: HashMap<SocketAddr, Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>> = ctx
    .peer_conns
    .iter()
    .map(|(a, c)| (*a, Rc::clone(c)))
    .collect();
  let mut conn_by_node: HashMap<u64, Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>> = HashMap::new();
  let mut full_hosts = Vec::with_capacity(host_slot_groups.len());
  let mut degraded_endpoints = Vec::new();
  for group in host_slot_groups {
    let mut host_drives = Vec::with_capacity(group.len());
    for &slot_idx in group {
      let uuid = stored.slots[slot_idx];
      if let Some(live) = online_map.remove(&uuid) {
        host_drives.push(live);
        continue;
      }
      let loc = locator_map.get(&uuid).ok_or_else(|| {
        invalid(&format!(
          "missing PTOP locator for offline drive `{}`",
          format_vol_endpoint(uuid)
        ))
      })?;
      let raw_addr = if loc.remote_addr.is_empty() {
        None
      } else {
        Some(loc.remote_addr.parse::<SocketAddr>().map_err(|err| {
          invalid(&format!(
            "invalid PTOP remote_addr `{}` for offline drive `{}`: {err}",
            loc.remote_addr,
            format_vol_endpoint(uuid)
          ))
        })?)
      };
      let peer_conn = if let Some((nid, set)) =
        find_peer_endpoint_set(ctx.peer_endpoints, loc.node_id.as_ref(), raw_addr)
        && let Some(bulk_set) = mapped_bulk_endpoint_set(set, raw_addr)
      {
        let existing = conn_by_node
          .get(&nid.0)
          .cloned()
          .or_else(|| bulk_set.iter().find_map(|ep| conn_by_addr.get(&ep.addr).cloned()))
          .or_else(|| raw_addr.and_then(|addr| conn_by_addr.get(&addr).cloned()));
        let conn = match existing {
          Some(conn) => conn,
          None => {
            let conn =
              make_disconnected_peer_conn_from_endpoints(&bulk_set, ctx.core_idx, sec.peer_mtls)?;
            for ep in bulk_set.iter() {
              ctx.peer_conns.push((ep.addr, Rc::clone(&conn)));
            }
            if let Some(addr) = raw_addr
              && !bulk_set.iter().any(|ep| ep.addr == addr)
            {
              ctx.peer_conns.push((addr, Rc::clone(&conn)));
            }
            conn
          }
        };
        conn_by_node.insert(nid.0, Rc::clone(&conn));
        for ep in bulk_set.iter() {
          conn_by_addr.insert(ep.addr, Rc::clone(&conn));
        }
        if let Some(addr) = raw_addr {
          conn_by_addr.insert(addr, Rc::clone(&conn));
        }
        conn
      } else {
        let group_addrs = find_static_host_group(&static_groups, loc.node_id.as_ref(), raw_addr)
          .map(|g| g.addrs.clone())
          .unwrap_or_default();
        let addrs: Vec<SocketAddr> = if !group_addrs.is_empty() {
          group_addrs
        } else if let Some(addr) = raw_addr {
          vec![addr]
        } else {
          return Err(invalid(&format!("missing PTOP remote_addr for offline drive `{}`", format_vol_endpoint(uuid))));
        };
        match addrs.iter().find_map(|a| conn_by_addr.get(a).cloned()) {
          Some(existing) => existing,
          None => {
            let conn = make_disconnected_peer_conn(&addrs, ctx.core_idx, sec)?;
            for a in addrs {
              conn_by_addr.insert(a, Rc::clone(&conn));
              ctx.peer_conns.push((a, Rc::clone(&conn)));
            }
            conn
          }
        }
      };
      let cli = Rc::new(PeerObjClient::remote_conn_reconnect(
        peer_conn,
        uuid,
        EC_DRIVE_RPC_TIMEOUT,
      ));
      let ep: Box<str> = format_vol_endpoint(uuid).into();
      degraded_endpoints.push(ep.clone());
      host_drives.push(DriveSpec::new(
        ep,
        SlotStore {
          uuid,
          store: wrap_remote_drive(cli),
          locator: loc.clone(),
        },
      ));
    }
    full_hosts.push(host_drives);
  }
  Ok((full_hosts, degraded_endpoints))
}

/// Resolves persisted `PECL` + `PTOP` under degraded host membership, keeping the full original
/// metadata quorum and injecting auto-reconnecting placeholders for absent remote drives.
pub(super) async fn resolve_degraded(
  ctx: &mut DegradedResolveCtx<'_>,
) -> Result<(NodePoolMetaStore, Vec<u8>, Vec<Box<str>>)> {
  let key = ObjKey::parse(POOL_LAYOUT_KEY).map_err(|_| invalid("invalid layout key"))?;
  let (layout_opt, votes, pending, probe_errs) = inspect_degraded(ctx.hosts, &key).await?;
  let Some(raw) = layout_opt else {
    let suffix = if probe_errs.is_empty() {
      String::new()
    } else {
      format!("; probe errors: {}", probe_errs.join(", "))
    };
    return Err(invalid(&format!(
      "degraded cold start requires existing committed PECL layout{suffix}"
    )));
  };
  let (ec_k, ec_m) = (ctx.config.ec_k, ctx.config.ec_m);
  let stored = decode_ec_pool_layout(&raw)?;
  if (stored.ec_k, stored.ec_m) != (ec_k, ec_m) {
    return Err(invalid("stored profile mismatch"));
  }
  let local_li = local_drive_li(ctx.hosts);
  verify_local_li(&local_li, &stored, None).await?;

  let host_groups = peer_host_groups(ctx.cfg, ctx.peer_endpoints);
  let total_hosts = if host_groups.is_empty() {
    ctx.config.members.len()
  } else {
    host_groups.len()
  };
  let host_slot_groups = slot_groups_by_host(total_hosts, stored.slots.len(), ec_k, ec_m)?;
  let orig_group = orig_group_uuids(&stored.slots, &host_slot_groups)?;
  if votes.iter().any(|id| !orig_group.contains(id)) {
    return Err(invalid(
      "layout committed outside the original replica group",
    ));
  }
  if votes.len() <= orig_group.len() / 2 {
    let suffix = if probe_errs.is_empty() {
      String::new()
    } else {
      format!("; probe errors: {}", probe_errs.join(", "))
    };
    return Err(invalid(&format!(
      "degraded cold start lacks metadata layout quorum{suffix}"
    )));
  }
  if !pending.iter().all(|id| orig_group.contains(id)) {
    return Err(invalid(
      "pending layout prepare outside original replica group",
    ));
  }

  let mut online_map: HashMap<Uuid, DriveSpec<SlotStore>> = HashMap::new();
  for host in ctx.hosts.iter() {
    for drv in host {
      online_map.insert(drv.store.uuid, drv.clone());
    }
  }
  let set_width = usize::from(ec_k) + usize::from(ec_m);
  for (set_idx, chunk) in stored.slots.chunks_exact(set_width).enumerate() {
    let online_cnt = chunk
      .iter()
      .filter(|uuid| online_map.contains_key(*uuid))
      .count();
    if online_cnt < usize::from(ec_k) {
      return Err(invalid(&format!(
        "erasure set {set_idx} has only {online_cnt} online drives (< K={ec_k})"
      )));
    }
  }

  let Some(topo_raw) = probe_latest_topo(ctx.hosts).await? else {
    return Err(invalid(
      "degraded cold start requires existing committed PTOP topology",
    ));
  };
  let locator_map = build_locator_map(&topo_raw)?;
  let (full_hosts, degraded_endpoints) = fill_degraded_hosts(
    &stored,
    &host_slot_groups,
    &mut online_map,
    &locator_map,
    ctx,
  )?;
  if !online_map.is_empty() {
    return Err(invalid("mounted volume absent from persisted PECL layout"));
  }

  let mut drive_by_uuid: HashMap<Uuid, (usize, usize)> = HashMap::new();
  for (hi, host) in full_hosts.iter().enumerate() {
    for (di, drv) in host.iter().enumerate() {
      drive_by_uuid.insert(drv.store.uuid, (hi, di));
    }
  }
  let degraded_set: HashSet<&str> = degraded_endpoints.iter().map(Box::as_ref).collect();
  let mut replicas = Vec::with_capacity(orig_group.len());
  for uuid in orig_group {
    let &(hi, di) = drive_by_uuid
      .get(&uuid)
      .ok_or_else(|| invalid("missing replica slot after placeholder fill"))?;
    let drv = &full_hosts[hi][di];
    // Mark placeholders for unreachable peers offline immediately so metadata WAL
    // probing never wastes the 1500ms resolve budget in `cooled_online_fallback`.
    let is_offline = degraded_set.contains(drv.endpoint.as_ref())
      || (!matches!(drv.store.store, NodeObjDrive::Local(_))
        && drv
          .store
          .locator
          .remote_addr
          .parse::<SocketAddr>()
          .is_ok_and(|addr| ctx.offline_peer_addrs.contains(&addr)));
    let mut node = ReplicaNode::new(drv.endpoint.as_ref(), drv.store.store.clone());
    node.online = !is_offline;
    replicas.push(node);
  }
  drop(degraded_set);
  let store = NodePoolMetaStore::replicated(replicas, ctx.writer)
    .map_err(|err| Error::Invalid(format!("init degraded replicated metadata failed: {err}")))?;
  *ctx.hosts = full_hosts;
  Ok((store, raw, degraded_endpoints))
}
