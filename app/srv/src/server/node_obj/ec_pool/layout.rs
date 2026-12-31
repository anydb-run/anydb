//! EC pool layout binary codec, drive slot mapping, and deterministic peer ordering (`DF1_11`).

use std::net::{IpAddr, SocketAddr};

use anydb_base::encode_hex;
use anydb_obj_pool::{DriveLocator, DriveSpec, ErasureSetCfg, host_interleaved_set};
use anydb_obj_server::FreshGroup;
use anydb_spi_type::{SetId, offset_peer_addr};
use crc32c_simd::{TAG_TRAILER_LEN, seal_tagged_frame, verify_tagged_frame};
use ihash::{HashMap, HashMapExt, HashSet};

use super::super::POOL_LAYOUT_KEY;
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

pub(super) fn self_obj_addrs(cfg: &DaemonCfg) -> Vec<SocketAddr> {
  cfg
    .dir_services
    .effective_peer_listen_li(cfg.node.peer_listen)
    .into_iter()
    .map(|b| offset_peer_addr(b, 1))
    .collect()
}

/// Sorts and deduplicates peer endpoints by binary IP order then port without heap allocation.
pub fn sort_peer_addr_li(addr_li: &mut Vec<SocketAddr>) {
  addr_li.sort_by_key(|a| {
    let ip_key = match a.ip() {
      IpAddr::V4(v4) => (0_u8, u128::from(u32::from(v4))),
      IpAddr::V6(v6) => (1_u8, u128::from(v6)),
    };
    (ip_key, a.port())
  });
  addr_li.dedup();
}

pub(super) fn peer_addresses(cfg: &DaemonCfg) -> Vec<SocketAddr> {
  let self_obj_addr_li = self_obj_addrs(cfg);
  let mut host_addr_li = cfg.node.obj_peer_li.clone();
  let single_local = host_addr_li.is_empty();
  if !single_local
    && !self_obj_addr_li.iter().any(|a| host_addr_li.contains(a))
    && let Some(self_addr) = self_obj_addr_li
      .into_iter()
      .find(|a| !a.ip().is_unspecified())
  {
    host_addr_li.push(self_addr);
  }
  sort_peer_addr_li(&mut host_addr_li);

  host_addr_li
}

pub(in super::super) fn fresh_group(cfg: &DaemonCfg, ec_k: u8, ec_m: u8) -> FreshGroup {
  FreshGroup {
    ec_k,
    ec_m,
    members: peer_addresses(cfg)
      .iter()
      .map(ToString::to_string)
      .collect(),
  }
}
