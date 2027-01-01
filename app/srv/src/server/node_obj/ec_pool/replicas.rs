//! Read-only discovery precedes construction of the repairing quorum store.

mod degraded;

use std::net::SocketAddr;

use anydb_net::Shutdown;
use anydb_obj_pool::DriveSpec;
use anydb_obj_server::FreshGroup;
use anydb_obj_wal_rep::{ReplicaNode, ReplicaProbe, probe_replica};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore};
use anydb_spi_type::{
  MAX_NODE_ENDPOINTS, NodeEndpoint, NodeEndpointSet, NodeId, PlaneMask, offset_peer_addr,
};
use ihash::{HashMap, HashSet, HashSetExt};

pub(super) use self::degraded::{
  DegradedResolveCtx, resolve_degraded, stagger_degraded_cold_start,
};
use super::{
  super::{
    init_intent::MPOOL_INIT_INTENT_KEY,
    vol_owner::{find_local_init_intent, local_ec_claim, local_foreign_claim, verify_local_li},
  },
  EcPoolLayout, LocalDiskObj, NodeObjDrive, NodePoolMetaStore, POOL_LAYOUT_KEY, SlotStore,
  build_initial_ec_sets, cold_start_backoff, decode_ec_pool_layout,
};
use crate::error::{Error, Result};

type Host = Vec<DriveSpec<SlotStore>>;
type Uuid = [u8; 16];

const MPOOL_LAYOUT_KEY: &str = "m/sys/node/pool_layout";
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
