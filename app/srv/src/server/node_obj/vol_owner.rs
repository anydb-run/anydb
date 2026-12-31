//! EC volume ownership stamps and pre-open read-only EC marker inspection.

use core::time::Duration;
use std::{net::SocketAddr, path::PathBuf, rc::Rc, time::Instant};

use anydb_net::Shutdown;
use anydb_obj_disk::{DiskCfg, DiskObjStore, InspectedVolKeys, PreparedRawVolumes};
use anydb_obj_server::{PeerObjClient, RemoteOnly};
use anydb_obj_wal_rep::{ReplicaProbe, probe_replica};
use anydb_spi_obj::{DeleteCond, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::offset_peer_addr;
use crc32c_simd::{seal_tagged_frame, verify_tagged_frame};
use hio::PlatDriver;

use super::{
  EcInitHook, EcInitStage, EcPoolLayout, POOL_LAYOUT_KEY, decode_ec_pool_layout,
  init_intent::{
    MPOOL_INIT_INTENT_KEY, POOL_INIT_INTENT_KEY, PoolInitIntent, decode_pool_init_intent,
    layout_cluster_id, verify_intent_slots_match_drives, verify_layout_matches_intent,
  },
  rpc,
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  server::obj_adapter::{LocalDiskObj, NodePoolMetaStore},
};

pub(super) const VOL_OWNER_KEY: &str = "sys/node/vol_owner";
const MPOOL_LAYOUT_KEY: &str = "m/sys/node/pool_layout";
const TOPO_HEAD_KEY: &str = "sys/pool/topo/head";
const MTOPO_HEAD_KEY: &str = "m/sys/pool/topo/head";
const EC_MARKER_KEYS: [&str; 7] = [
  POOL_LAYOUT_KEY,
  MPOOL_LAYOUT_KEY,
  VOL_OWNER_KEY,
  TOPO_HEAD_KEY,
  MTOPO_HEAD_KEY,
  POOL_INIT_INTENT_KEY,
  MPOOL_INIT_INTENT_KEY,
];
const VOL_OWNER_MAGIC: [u8; 4] = *b"PEVO";
const VOL_OWNER_VERSION: u8 = 1;
const EC_POOL_ID: u32 = 1;
const VOL_OWNER_INITIAL_GEN: u64 = 1;
const VOL_OWNER_LEN: usize = 56;

#[derive(Clone, Debug, PartialEq, Eq)]
struct VolOwnerStamp {
  ec_k: u8,
  ec_m: u8,
  pool_id: u32,
  layout_gen: u64,
  cluster_id: [u8; 16],
  vol_uuid: [u8; 16],
}

fn mismatch(why: &str) -> Error {
  Error::Invalid(format!("EC volume ownership mismatch: {why}"))
}

fn encode(stamp: &VolOwnerStamp) -> Vec<u8> {
  let mut out = Vec::with_capacity(VOL_OWNER_LEN);
  out.extend_from_slice(&VOL_OWNER_MAGIC);
  out.extend_from_slice(&[VOL_OWNER_VERSION, stamp.ec_k, stamp.ec_m, 0]);
  out.extend_from_slice(&stamp.pool_id.to_le_bytes());
  out.extend_from_slice(&stamp.layout_gen.to_le_bytes());
  out.extend_from_slice(&stamp.cluster_id);
  out.extend_from_slice(&stamp.vol_uuid);
  out.resize(VOL_OWNER_LEN, 0);
  let sealed = seal_tagged_frame(&mut out);
  debug_assert!(sealed);
  out
}

fn decode(raw: &[u8]) -> Result<VolOwnerStamp> {
  let bad = |why: &str| Error::Server(format!("corrupt {VOL_OWNER_KEY}: {why}"));
  if raw.len() != VOL_OWNER_LEN
    || raw[..4] != VOL_OWNER_MAGIC
    || raw[4] != VOL_OWNER_VERSION
    || raw[7] != 0
  {
    return Err(bad("invalid header"));
  }
  let Some(body) = verify_tagged_frame(raw) else {
    return Err(bad("crc32c mismatch"));
  };
  let pool_id = u32::from_le_bytes(body[8..12].try_into().map_err(|_| bad("pool_id"))?);
  let layout_gen = u64::from_le_bytes(body[12..20].try_into().map_err(|_| bad("gen"))?);
  let cluster_id: [u8; 16] = body[20..36].try_into().map_err(|_| bad("cluster_id"))?;
  let vol_uuid: [u8; 16] = body[36..52].try_into().map_err(|_| bad("vol_uuid"))?;
  Ok(VolOwnerStamp {
    ec_k: body[5],
    ec_m: body[6],
    pool_id,
    layout_gen,
    cluster_id,
    vol_uuid,
  })
}

pub(super) async fn get_raw(drive: &LocalDiskObj, raw: &str) -> Result<Option<Vec<u8>>> {
  let key = ObjKey::parse(raw).map_err(|_| Error::Server(String::from("bad key")))?;
  match drive.get(&key).await {
    Ok(obj) => Ok(Some(obj.data)),
    Err(ObjErr::NotFound) => Ok(None),
    Err(err) => Err(Error::Server(format!("read `{raw}` failed: {err}"))),
  }
}

async fn read_stamp(drive: &LocalDiskObj) -> Result<Option<VolOwnerStamp>> {
  get_raw(drive, VOL_OWNER_KEY)
    .await?
    .map(|raw| decode(&raw))
    .transpose()
}

async fn first_present(
  drive: &LocalDiskObj,
  keys: &[&'static str],
) -> Result<Option<&'static str>> {
  for &raw in keys {
    if get_raw(drive, raw).await?.is_some() {
      return Ok(Some(raw));
    }
  }
  Ok(None)
}

pub(super) async fn local_ec_claim(drive: &LocalDiskObj) -> Result<Option<&'static str>> {
  const KEYS: [&str; 5] = [
    VOL_OWNER_KEY,
    MPOOL_LAYOUT_KEY,
    TOPO_HEAD_KEY,
    POOL_INIT_INTENT_KEY,
    MPOOL_INIT_INTENT_KEY,
  ];
  first_present(drive, &KEYS).await
}

pub(super) async fn local_foreign_claim(drive: &LocalDiskObj) -> Result<Option<&'static str>> {
  const KEYS: [&str; 4] = [
    MPOOL_LAYOUT_KEY,
    TOPO_HEAD_KEY,
    MTOPO_HEAD_KEY,
    MPOOL_INIT_INTENT_KEY,
  ];
  first_present(drive, &KEYS).await
}

pub(super) async fn find_local_init_intent(
  drive_li: &[LocalDiskObj],
  ec: (u8, u8),
) -> Result<Option<(LocalDiskObj, PoolInitIntent)>> {
  let mut found: Option<(LocalDiskObj, PoolInitIntent)> = None;
  for drive in drive_li {
    let Some(raw) = get_raw(drive, POOL_INIT_INTENT_KEY).await? else {
      continue;
    };
    if found.is_some() {
      return Err(mismatch("multiple local pool init intents"));
    }
    let intent = decode_pool_init_intent(&raw).map_err(|err| mismatch(&err.to_string()))?;
    if (intent.ec_k, intent.ec_m) != ec {
      return Err(mismatch("init intent profile differs from configuration"));
    }
    found = Some((drive.clone(), intent));
  }
  if let Some((_, ref intent)) = found {
    let drive_uuid_li: Vec<[u8; 16]> = drive_li.iter().map(LocalDiskObj::vol_uuid).collect();
    verify_intent_slots_match_drives(intent, &drive_uuid_li)?;
  }
  Ok(found)
}

fn matches_layout(stamp: &VolOwnerStamp, layout: &EcPoolLayout, vol_uuid: [u8; 16]) -> bool {
  stamp.ec_k == layout.ec_k
    && stamp.ec_m == layout.ec_m
    && stamp.pool_id == EC_POOL_ID
    && stamp.cluster_id == layout_cluster_id(layout)
    && stamp.vol_uuid == vol_uuid
}

fn matches_intent(stamp: &VolOwnerStamp, intent: &PoolInitIntent, vol_uuid: [u8; 16]) -> bool {
  stamp.ec_k == intent.ec_k
    && stamp.ec_m == intent.ec_m
    && stamp.pool_id == intent.pool_id
    && stamp.layout_gen == intent.layout_gen
    && stamp.cluster_id == intent.cluster_id
    && stamp.vol_uuid == vol_uuid
}

fn check_stamp_owner(stamp: &VolOwnerStamp, vol_uuid: [u8; 16], ec: (u8, u8)) -> Result<()> {
  if stamp.ec_k != ec.0 || stamp.ec_m != ec.1 || stamp.pool_id != EC_POOL_ID {
    return Err(mismatch("local volume"));
  }
  if stamp.vol_uuid != vol_uuid {
    return Err(mismatch("vol_uuid"));
  }
  Ok(())
}

type StampLocalDrive<'a> = (&'a LocalDiskObj, [u8; 16]);
type CheckedStamps<'a> = (Option<u64>, Vec<StampLocalDrive<'a>>);

async fn check_stamps<'a>(
  local_li: &[StampLocalDrive<'a>],
  layout: &EcPoolLayout,
  intent: Option<&PoolInitIntent>,
) -> Result<CheckedStamps<'a>> {
  if let Some(intent) = intent {
    verify_layout_matches_intent(layout, intent)?;
  }
  let all_fresh = local_li.iter().all(|(d, _)| d.formatted_here());
  let allow_missing = all_fresh || intent.is_some();
  let (mut layout_gen, mut missing) = (None, Vec::new());
  for &(drive, vol_uuid) in local_li {
    let Some(stamp) = read_stamp(drive)
      .await
      .map_err(|err| mismatch(&err.to_string()))?
    else {
      if !allow_missing {
        return Err(mismatch("missing sys/node/vol_owner"));
      }
      missing.push((drive, vol_uuid));
      continue;
    };
    if !matches_layout(&stamp, layout, vol_uuid) {
      return Err(mismatch("local volume"));
    }
    if let Some(intent) = intent
      && !matches_intent(&stamp, intent, vol_uuid)
    {
      return Err(mismatch("vol_owner differs from init intent"));
    }
    if layout_gen.is_some_and(|prev| prev != stamp.layout_gen) {
      return Err(mismatch("layout_gen"));
    }
    layout_gen = Some(stamp.layout_gen);
  }
  Ok((layout_gen, missing))
}

pub(super) async fn verify_local_li(
  local_li: &[(&LocalDiskObj, [u8; 16])],
  layout: &EcPoolLayout,
  intent: Option<&PoolInitIntent>,
) -> Result<()> {
  check_stamps(local_li, layout, intent).await.map(|_| ())
}

pub(super) fn validate_nvme_ec_profile(cfg: &DaemonCfg) -> Result<()> {
  let Some(first) = cfg.node.nvme_li.first() else {
    return Ok(());
  };
  let same = cfg
    .node
    .nvme_li
    .iter()
    .all(|d| (d.ec_k, d.ec_m) == (first.ec_k, first.ec_m));
  if first.ec_k == 0 || !same {
    return Err(Error::Invalid(String::from("inconsistent NVMe EC profile")));
  }
  let width = usize::from(first.ec_k) + usize::from(first.ec_m);
  let drive_cnt = cfg.node.nvme_li.len();
  if first.ec_m > 0 && cfg.node.obj_peer_li.is_empty() && !drive_cnt.is_multiple_of(width) {
    return Err(Error::Invalid(format!(
      "EC profile mismatches local drive count: {width} drives/set, {drive_cnt} configured"
    )));
  }
  Ok(())
}

pub(super) async fn ensure_no_persisted_ec_pool(drives: &[LocalDiskObj]) -> Result<()> {
  let layout_key = ObjKey::parse(POOL_LAYOUT_KEY).map_err(|err| Error::Server(err.to_string()))?;
  let layout_err = || Error::Invalid(String::from("EC pool_layout blocks non-EC startup"));
  for drive in drives {
    for raw in [POOL_LAYOUT_KEY, MPOOL_LAYOUT_KEY] {
      if get_raw(drive, raw).await?.is_some() {
        return Err(layout_err());
      }
    }
    match probe_replica(drive, &layout_key).await {
      Ok(ReplicaProbe::Empty) => {}
      Ok(_) => return Err(layout_err()),
      Err(err) => return Err(Error::Server(format!("probe pool_layout failed: {err}"))),
    }
  }
  for drive in drives {
    if let Some(raw) = first_present(drive, &EC_MARKER_KEYS[2..]).await? {
      return Err(Error::Invalid(format!(
        "persisted EC pool_layout marker `{raw}` blocks non-EC startup"
      )));
    }
  }
  Ok(())
}

async fn find_pool_layout(ctx: &EnsureVolOwnerCtx<'_>) -> Result<EcPoolLayout> {
  let key = ObjKey::parse(POOL_LAYOUT_KEY).map_err(|err| Error::Server(err.to_string()))?;
  for drive in ctx.drive_li {
    match drive.get(&key).await {
      Ok(obj) => return decode_ec_pool_layout(&obj.data),
      Err(ObjErr::NotFound) => {}
      Err(err) => return Err(Error::Server(format!("read pool_layout failed: {err}"))),
    }
  }
  for drive in ctx.drive_li {
    match probe_replica(drive, &key).await {
      Ok(ReplicaProbe::Committed { data, .. }) => return decode_ec_pool_layout(&data),
      Ok(_) => {}
      Err(err) => return Err(Error::Server(format!("probe pool_layout failed: {err}"))),
    }
  }
  if let Ok(obj) = ctx.meta_store.get(&key).await {
    return decode_ec_pool_layout(&obj.data);
  }
  let self_addrs: Vec<SocketAddr> = ctx
    .cfg
    .dir_services
    .effective_peer_listen_li(ctx.cfg.node.peer_listen)
    .into_iter()
    .map(|b| offset_peer_addr(b, 1))
    .collect();
  let remote_peers: Vec<SocketAddr> = ctx
    .cfg
    .node
    .obj_peer_li
    .iter()
    .copied()
    .filter(|addr| !self_addrs.contains(addr))
    .collect();
  let sec = rpc::peer_security(ctx.cfg);
  let total_deadline = Instant::now() + Duration::from_secs(5);
  let per_peer = Duration::from_millis(1_500);
  for (idx, addr) in remote_peers.iter().copied().enumerate() {
    let now = Instant::now();
    if now >= total_deadline {
      break;
    }
    let left = total_deadline.saturating_duration_since(now);
    let share = left / u32::try_from(remote_peers.len() - idx).unwrap_or(1).max(1);
    let peer_deadline = now + share.min(per_peer);
    let (conn, desc) = match rpc::connect_and_describe_peer(
      addr,
      ctx.core_idx,
      sec,
      ctx.stop,
      peer_deadline,
    )
    .await
    {
      Ok(pair) => pair,
      Err(err @ (Error::Invalid(_) | Error::Stopped)) => return Err(err),
      Err(_) => continue,
    };
    for info in &desc.drive_li {
      if info.vol_uuid == [0; 16] {
        continue;
      }
      let cli = PeerObjClient::<PlatDriver, RemoteOnly, rpc::PeerObjRpcConn>::remote_conn_reconnect(
        Rc::clone(&conn),
        info.vol_uuid,
        Duration::from_secs(2),
      );
      if let Ok(ReplicaProbe::Committed { data, .. }) = probe_replica(&cli, &key).await {
        return decode_ec_pool_layout(&data);
      }
    }
  }
  Err(Error::Invalid(String::from(
    "missing persisted EC pool_layout after pool open",
  )))
}

pub(super) struct EnsureVolOwnerCtx<'a> {
  pub cfg: &'a DaemonCfg,
  pub core_idx: usize,
  pub drive_li: &'a [LocalDiskObj],
  pub ec: (u8, u8),
  pub meta_store: &'a NodePoolMetaStore,
  pub layout: Option<&'a EcPoolLayout>,
  pub intent: Option<&'a PoolInitIntent>,
  pub stop: &'a Shutdown,
  pub hook: Option<&'a EcInitHook>,
}

pub(super) async fn ensure_vol_owner_li(ctx: EnsureVolOwnerCtx<'_>) -> Result<()> {
  let layout = match ctx.layout {
    Some(layout) => layout.clone(),
    None => find_pool_layout(&ctx).await?,
  };
  if (layout.ec_k, layout.ec_m) != ctx.ec {
    return Err(mismatch("layout profile differs from configuration"));
  }
  if let Some(intent) = ctx.intent {
    verify_layout_matches_intent(&layout, intent)?;
  }
  let local_li: Vec<_> = ctx.drive_li.iter().map(|d| (d, d.vol_uuid())).collect();
  let (layout_gen, missing) = check_stamps(&local_li, &layout, ctx.intent).await?;
  let key = ObjKey::parse(VOL_OWNER_KEY).map_err(|_| Error::Server(String::from("bad key")))?;
  let layout_gen =
    layout_gen.unwrap_or_else(|| ctx.intent.map_or(VOL_OWNER_INITIAL_GEN, |i| i.layout_gen));
  let cluster_id = ctx
    .intent
    .map_or_else(|| layout_cluster_id(&layout), |i| i.cluster_id);
  let mut first_written = false;
  for (drive, _) in missing {
    if ctx.stop.hit() {
      return Err(Error::Stopped);
    }
    let stamp = VolOwnerStamp {
      ec_k: layout.ec_k,
      ec_m: layout.ec_m,
      pool_id: EC_POOL_ID,
      layout_gen,
      cluster_id,
      vol_uuid: drive.vol_uuid(),
    };
    drive
      .put(&key, &encode(&stamp), PutCond::if_absent())
      .await
      .map_err(|err| Error::Server(format!("persist vol_owner failed: {err}")))?;
    if !first_written {
      first_written = true;
      if let Some(hook) = ctx.hook {
        hook(EcInitStage::AfterFirstVolOwner);
      }
      if ctx.stop.hit() {
        return Err(Error::Stopped);
      }
    }
  }
  if ctx.intent.is_some() {
    if ctx.stop.hit() {
      return Err(Error::Stopped);
    }
    let intent_key = ObjKey::parse(POOL_INIT_INTENT_KEY)
      .map_err(|_| Error::Server(String::from("bad init intent key")))?;
    ctx
      .meta_store
      .delete(&intent_key, DeleteCond::any())
      .await
      .map_err(|err| Error::Server(format!("delete pool_init intent failed: {err}")))?;
  }
  Ok(())
}

fn inspected_raw<'a>(inspected: &'a InspectedVolKeys, raw: &str) -> Option<&'a [u8]> {
  inspected.values.get(raw).and_then(|value| value.as_deref())
}

fn marker_key_li() -> Result<Vec<ObjKey>> {
  EC_MARKER_KEYS
    .iter()
    .map(|raw| ObjKey::parse(raw).map_err(|err| Error::Server(err.to_string())))
    .collect()
}

pub(super) async fn inspect_dir_roots(roots: &[PathBuf]) -> Result<Vec<Option<InspectedVolKeys>>> {
  let key_li = marker_key_li()?;
  let key_ref_li: Vec<&ObjKey> = key_li.iter().collect();
  let mut inspected_li = Vec::with_capacity(roots.len());
  for root in roots {
    let inspected =
      DiskObjStore::inspect_dir_keys_readonly(&DiskCfg::new(root.as_path()), &key_ref_li)
        .await
        .map_err(|err| Error::Server(format!("inspect object drive failed: {err}")))?;
    inspected_li.push(inspected);
  }
  Ok(inspected_li)
}

pub(super) async fn precheck_raw_before_open(
  prepared: &PreparedRawVolumes,
  ec_cfg: Option<(u8, u8)>,
  single_host: bool,
) -> Result<()> {
  let key_li = marker_key_li()?;
  let key_ref_li: Vec<&ObjKey> = key_li.iter().collect();
  let inspected_li = prepared
    .inspect_keys_readonly(&key_ref_li)
    .await
    .map_err(|err| Error::Server(format!("inspect raw drive group failed: {err}")))?;
  match ec_cfg {
    None => precheck_non_ec(&inspected_li),
    Some(ec) => precheck_ec(&inspected_li, ec, single_host),
  }
}

pub(super) fn precheck_non_ec(inspected_li: &[Option<InspectedVolKeys>]) -> Result<()> {
  for inspected in inspected_li.iter().flatten() {
    for raw in EC_MARKER_KEYS {
      if inspected_raw(inspected, raw).is_some() {
        return Err(Error::Invalid(format!(
          "persisted EC pool_layout marker `{raw}` blocks non-EC startup"
        )));
      }
    }
  }
  Ok(())
}

fn find_layout_raw<'a>(
  init_li: &[&'a InspectedVolKeys],
  single_host: bool,
) -> Result<Option<&'a [u8]>> {
  let mut found: Option<&[u8]> = None;
  for inspected in init_li {
    let Some(raw) = inspected_raw(inspected, POOL_LAYOUT_KEY) else {
      continue;
    };
    if let Some(prev) = found {
      if single_host {
        return Err(mismatch("multiple local layouts"));
      }
      if prev != raw {
        return Err(mismatch("conflicting local layouts"));
      }
    }
    found = Some(raw);
  }
  Ok(found)
}

fn find_single_layout_entry<'a>(
  init_li: &[&'a InspectedVolKeys],
) -> Result<Option<(usize, &'a [u8])>> {
  let Some(raw) = find_layout_raw(init_li, true)? else {
    return Ok(None);
  };
  let idx = init_li
    .iter()
    .position(|item| inspected_raw(item, POOL_LAYOUT_KEY) == Some(raw))
    .ok_or_else(|| mismatch("missing local layout entry"))?;
  Ok(Some((idx, raw)))
}

fn single_key_index(init_li: &[&InspectedVolKeys], raw_key: &str) -> Result<Option<usize>> {
  let mut found = None;
  for (idx, inspected) in init_li.iter().enumerate() {
    if inspected_raw(inspected, raw_key).is_none() {
      continue;
    }
    if found.is_some() {
      return Err(mismatch(&format!("multiple local `{raw_key}` entries")));
    }
    found = Some(idx);
  }
  Ok(found)
}

fn owner_presence(init_li: &[&InspectedVolKeys]) -> (bool, bool) {
  let mut any = false;
  let mut all = true;
  for inspected in init_li {
    if inspected_raw(inspected, VOL_OWNER_KEY).is_some() {
      any = true;
    } else {
      all = false;
    }
  }
  (any, all)
}

fn reject_missing_local_layout(init_li: &[&InspectedVolKeys]) -> Result<()> {
  for inspected in init_li {
    for raw in [
      VOL_OWNER_KEY,
      MPOOL_LAYOUT_KEY,
      TOPO_HEAD_KEY,
      MPOOL_INIT_INTENT_KEY,
    ] {
      if inspected_raw(inspected, raw).is_some() {
        return Err(mismatch(&format!(
          "local EC volume already claimed by `{raw}`"
        )));
      }
    }
  }
  Err(Error::Invalid(String::from(
    "missing layout on previously mounted volume; restore metadata before retrying",
  )))
}

fn init_li_uuids_unique(init_li: &[&InspectedVolKeys]) -> bool {
  let mut uuid_li: Vec<[u8; 16]> = init_li.iter().map(|item| item.vol_uuid).collect();
  uuid_li.sort_unstable();
  uuid_li.windows(2).all(|pair| pair[0] != pair[1])
}

fn validate_present_stamps_layout(
  init_li: &[&InspectedVolKeys],
  layout: &EcPoolLayout,
) -> Result<()> {
  let mut layout_gen: Option<u64> = None;
  for inspected in init_li {
    let raw = inspected_raw(inspected, VOL_OWNER_KEY)
      .ok_or_else(|| mismatch("missing sys/node/vol_owner"))?;
    let stamp = decode(raw).map_err(|err| mismatch(&err.to_string()))?;
    if !matches_layout(&stamp, layout, inspected.vol_uuid) {
      return Err(mismatch("local volume"));
    }
    if layout_gen.is_some_and(|prev| prev != stamp.layout_gen) {
      return Err(mismatch("layout_gen"));
    }
    layout_gen = Some(stamp.layout_gen);
  }
  Ok(())
}

fn validate_present_stamps_intent(
  init_li: &[&InspectedVolKeys],
  intent: &PoolInitIntent,
  layout: Option<&EcPoolLayout>,
  ec: (u8, u8),
) -> Result<()> {
  let mut layout_gen: Option<u64> = None;
  for inspected in init_li {
    let Some(raw) = inspected_raw(inspected, VOL_OWNER_KEY) else {
      continue;
    };
    let stamp = decode(raw).map_err(|err| mismatch(&err.to_string()))?;
    let owner_ok = match layout {
      Some(layout) => matches_layout(&stamp, layout, inspected.vol_uuid),
      None => {
        stamp.ec_k == ec.0
          && stamp.ec_m == ec.1
          && stamp.pool_id == EC_POOL_ID
          && stamp.vol_uuid == inspected.vol_uuid
      }
    };
    if !owner_ok {
      return Err(mismatch("local volume"));
    }
    if !matches_intent(&stamp, intent, inspected.vol_uuid) {
      return Err(mismatch("vol_owner differs from init intent"));
    }
    if layout_gen.is_some_and(|prev| prev != stamp.layout_gen) {
      return Err(mismatch("layout_gen"));
    }
    layout_gen = Some(stamp.layout_gen);
  }
  Ok(())
}

fn precheck_ec_single_host(init_li: &[&InspectedVolKeys], ec: (u8, u8)) -> Result<()> {
  if !init_li_uuids_unique(init_li) {
    return Err(mismatch("duplicate local volume"));
  }
  let intent_entry = single_key_index(init_li, POOL_INIT_INTENT_KEY)?
    .and_then(|idx| inspected_raw(init_li[idx], POOL_INIT_INTENT_KEY).map(|raw| (idx, raw)));
  if init_li
    .iter()
    .any(|item| inspected_raw(item, MPOOL_INIT_INTENT_KEY).is_some())
  {
    return Err(mismatch(
      "unexpected replicated pool init intent on local volume",
    ));
  }
  for inspected in init_li {
    for raw in [MPOOL_LAYOUT_KEY, MTOPO_HEAD_KEY] {
      if inspected_raw(inspected, raw).is_some() {
        return Err(mismatch(&format!(
          "unexpected replicated marker `{raw}` on local volume"
        )));
      }
    }
  }
  let layout_entry = find_single_layout_entry(init_li)?;
  let layout_idx = layout_entry.map(|(idx, _)| idx);
  let layout = layout_entry
    .map(|(_, raw)| decode_ec_pool_layout(raw).map_err(|err| mismatch(&err.to_string())))
    .transpose()?;
  let topo_idx = single_key_index(init_li, TOPO_HEAD_KEY)?;
  if let Some((intent_idx, intent_raw)) = intent_entry {
    let intent = decode_pool_init_intent(intent_raw).map_err(|err| mismatch(&err.to_string()))?;
    if (intent.ec_k, intent.ec_m) != ec {
      return Err(mismatch("init intent profile differs from configuration"));
    }
    verify_layout_matches_intent(&intent.layout(), &intent)?;
    let drive_uuid_li: Vec<[u8; 16]> = init_li.iter().map(|item| item.vol_uuid).collect();
    verify_intent_slots_match_drives(&intent, &drive_uuid_li)?;
    let (any_owner, all_owners) = owner_presence(init_li);
    if let Some(ref layout) = layout {
      if layout_idx != Some(intent_idx) {
        return Err(mismatch(
          "pool_init intent and layout stored on different local volumes",
        ));
      }
      verify_layout_matches_intent(layout, &intent)?;
    } else {
      if topo_idx.is_some() {
        return Err(mismatch(
          "local EC volume already claimed by `sys/pool/topo/head`",
        ));
      }
      if any_owner {
        return Err(mismatch(
          "local EC volume already claimed by `sys/node/vol_owner`",
        ));
      }
    }
    if layout.is_some() {
      if let (Some(layout_idx), Some(topo_idx)) = (layout_idx, topo_idx)
        && layout_idx != topo_idx
      {
        return Err(mismatch(
          "topology head and layout stored on different local volumes",
        ));
      }
      if topo_idx.is_none() && any_owner {
        return Err(mismatch(
          "vol_owner exists without topology during pool_init resume",
        ));
      }
      if topo_idx.is_some() && all_owners {
        return Err(mismatch("stale sys/node/pool_init on completed pool"));
      }
    }
    return validate_present_stamps_intent(init_li, &intent, layout.as_ref(), ec);
  }
  let Some(layout) = layout else {
    return reject_missing_local_layout(init_li);
  };
  if (layout.ec_k, layout.ec_m) != ec {
    return Err(mismatch("layout profile differs from configuration"));
  }
  if layout.slots.len() != init_li.len()
    || init_li
      .iter()
      .any(|item| !layout.slots.contains(&item.vol_uuid))
  {
    return Err(mismatch("volume membership or interleave changed"));
  }
  validate_present_stamps_layout(init_li, &layout)
}

pub(super) fn precheck_ec(
  inspected_li: &[Option<InspectedVolKeys>],
  ec: (u8, u8),
  single_host: bool,
) -> Result<()> {
  let init_li: Vec<&InspectedVolKeys> = inspected_li.iter().flatten().collect();
  if init_li.is_empty() {
    return Ok(());
  }
  if init_li.len() != inspected_li.len() {
    return Err(Error::Invalid(String::from(
      "cannot mix initialized and uninitialized EC volumes",
    )));
  }
  if single_host {
    return precheck_ec_single_host(&init_li, ec);
  }
  let layout = find_layout_raw(&init_li, single_host)?
    .map(|raw| decode_ec_pool_layout(raw).map_err(|err| mismatch(&err.to_string())))
    .transpose()?;
  if let Some(ref layout) = layout
    && (layout.ec_k, layout.ec_m) != ec
  {
    return Err(mismatch("layout profile differs from configuration"));
  }
  let mut layout_gen: Option<u64> = None;
  let mut seen_cluster_id: Option<[u8; 16]> = None;
  for inspected in init_li {
    let raw = inspected_raw(inspected, VOL_OWNER_KEY)
      .ok_or_else(|| mismatch("missing sys/node/vol_owner"))?;
    let stamp = decode(raw).map_err(|err| mismatch(&err.to_string()))?;
    if let Some(ref layout) = layout {
      if !matches_layout(&stamp, layout, inspected.vol_uuid) {
        return Err(mismatch("local volume"));
      }
    } else {
      check_stamp_owner(&stamp, inspected.vol_uuid, ec)?;
      if seen_cluster_id.is_some_and(|prev| prev != stamp.cluster_id) {
        return Err(mismatch("cluster_id"));
      }
      seen_cluster_id = Some(stamp.cluster_id);
    }
    if layout_gen.is_some_and(|prev| prev != stamp.layout_gen) {
      return Err(mismatch("layout_gen"));
    }
    layout_gen = Some(stamp.layout_gen);
  }
  Ok(())
}
