//! Degraded cold-start discovery and placeholder wiring for unreachable remote drives.

use core::time::Duration;
use std::{net::SocketAddr, rc::Rc};

use anydb_net::Shutdown;
use anydb_obj_pool::{DriveLocator, DriveSpec, PoolCluster};
use anydb_obj_server::{FreshGroup, ObjPeerConn, PeerObjClient};
use anydb_obj_wal_rep::{ReplicaNode, ReplicaProbe, WriteVer, probe_replica};
use anydb_spi_obj::ObjKey;
use anydb_spi_type::{NodeEndpointSet, NodeId};
use hio::PlatDriver;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt, hash64};
use log::warn;

use super::{
  super::{
    super::{
      rpc::{PeerObjRpcConn, peer_security, wait::sleep_stop},
      vol_owner::verify_local_li,
    },
    EcPoolLayout, NodeObjDrive, NodePoolMetaStore, POOL_LAYOUT_KEY, SlotStore,
    decode_ec_pool_layout,
    layout::{find_static_host_group, format_vol_endpoint, peer_host_groups, slot_groups_by_host},
    topo_resolver::{
      EC_DRIVE_RPC_TIMEOUT, make_disconnected_peer_conn,
      make_disconnected_peer_conn_from_endpoints, wrap_remote_drive,
    },
  },
  Host, Uuid, find_peer_endpoint_set, invalid, local_drive_li, mapped_bulk_endpoint_set,
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
};

type PeerConnEntry = (SocketAddr, Rc<ObjPeerConn<PlatDriver, PeerObjRpcConn>>);

const TOPO_HEAD_KEY: &str = "sys/pool/topo/head";

/// Parameters required for degraded cold-start discovery with offline peers.
pub(in super::super) struct DegradedResolveCtx<'a> {
  pub(in super::super) hosts: &'a mut Vec<Host>,
  pub(in super::super) peer_conns: &'a mut Vec<PeerConnEntry>,
  pub(in super::super) cfg: &'a DaemonCfg,
  pub(in super::super) core_idx: usize,
  pub(in super::super) config: &'a FreshGroup,
  pub(in super::super) writer: u64,
  pub(in super::super) offline_peer_addrs: &'a HashSet<SocketAddr>,
  pub(in super::super) peer_endpoints: &'a [(NodeId, NodeEndpointSet)],
}

pub(in super::super) async fn stagger_degraded_cold_start(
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
        warn!(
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
        warn!(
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
          .or_else(|| {
            bulk_set
              .iter()
              .find_map(|ep| conn_by_addr.get(&ep.addr).cloned())
          })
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
          return Err(invalid(&format!(
            "missing PTOP remote_addr for offline drive `{}`",
            format_vol_endpoint(uuid)
          )));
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
pub(in super::super) async fn resolve_degraded(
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
