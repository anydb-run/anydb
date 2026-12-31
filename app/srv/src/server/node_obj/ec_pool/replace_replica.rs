//! Offline two-phase idempotent metadata replica disk replacement (`LR2_39` W2).
//!
//! Keeps `PECL` v1 (`sys/node/pool_layout`) and `PEVO` v1 (`sys/node/vol_owner`) compatible:
//! - Phase 1 syncs all `m/*` slots and `d/*` blobs from the surviving majority onto the new
//!   drive (without making it a voting member yet) and flushes the new drive.
//! - Phase 2 switches `sys/node/pool_layout` (`old_uuid -> new_uuid` at the exact slot index)
//!   and refreshes `sys/node/vol_owner` to the matching `(cluster_id, layout_gen)` idempotently
//!   on the new drive first, then on every surviving replica.

mod codec;
mod sync;

use core::iter::once;
use std::{
  fs,
  path::{Path, PathBuf},
};

use anydb_base::encode_hex;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_wal_rep::{ReplicaProbe, WriteVer, probe_replica};
use anydb_spi_obj::{Checksum, ChecksumAlg, CodecKind, ObjStore, StreamClass};
use anydb_spi_type::Epoch;
use hio::Runtime;
use ihash::{HashSet, HashSetExt, hash64};

pub use self::sync::{MetaReplicaDrive, ReplicaFlush};
use self::{
  codec::{
    MAX_SLOT_BYTES, RecordKind, SlotState, StateEntry, VOL_OWNER_KEY, layout_cluster_id, parse_key,
    unary_etag,
  },
  sync::{LayoutPlan, phase1_sync_metadata, read_pevo_opt, switch_one_replica},
};
use super::{
  EcPoolLayout, POOL_LAYOUT_KEY, decode_ec_pool_layout,
  layout::{encode_ec_layout, format_vol_endpoint},
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
};

const MPOOL_LAYOUT_KEY: &str = "m/sys/node/pool_layout";
const EC_POOL_ID: u32 = 1;

/// Summary returned after a successful offline two-phase metadata replica replacement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplaceMetaReport {
  /// Replaced slot index inside `PECL` v1 `slots`.
  pub slot_idx: usize,
  /// Replaced failed/missing volume UUID.
  pub old_uuid: [u8; 16],
  /// Installed replacement volume UUID.
  pub new_uuid: [u8; 16],
  /// Number of `m/*` keys copied or updated on the new drive during Phase 1.
  pub meta_keys_synced: usize,
  /// Number of `d/*` blobs copied onto the new drive during Phase 1.
  pub blobs_synced: usize,
  /// Converged `PECL` v1 `WriteVer` persisted across all replicas in Phase 2.
  pub layout_ver: WriteVer,
  /// Converged `PEVO` v1 `cluster_id` derived from the updated `PECL` v1 layout.
  pub cluster_id: [u8; 16],
  /// Converged `PEVO` v1 `layout_gen` persisted across all local participating drives.
  pub layout_gen: u64,
  /// Pool ID preserved across the `PEVO` v1 refresh.
  pub pool_id: u32,
  /// Number of replicas freshly switched to the target `PECL`+`PEVO` state.
  pub switched_replicas: usize,
  /// Number of replicas already holding the exact target `PECL`+`PEVO` state.
  pub already_switched_replicas: usize,
  /// True when the cluster has remote peer endpoints requiring matching `PEVO` refresh.
  pub remote_peers_present: bool,
}

impl ReplaceMetaReport {
  /// Formats a concise operator summary including remote-peer `PEVO` refresh guidance when needed.
  #[must_use]
  pub fn format_summary(&self) -> String {
    let base = format!(
      "replaced metadata replica slot={} old={} new={} meta_synced={} blobs_synced={} \
       layout_seq={} layout_gen={} cluster_id={} switched={} already_switched={}",
      self.slot_idx,
      encode_hex(&self.old_uuid),
      encode_hex(&self.new_uuid),
      self.meta_keys_synced,
      self.blobs_synced,
      self.layout_ver.seq,
      self.layout_gen,
      encode_hex(&self.cluster_id),
      self.switched_replicas,
      self.already_switched_replicas,
    );
    if self.remote_peers_present {
      format!(
        "{base}; refresh PEVO sys/node/vol_owner on remote peer nodes to \
         cluster_id={} layout_gen={} pool_id={} before cluster reopen",
        encode_hex(&self.cluster_id),
        self.layout_gen,
        self.pool_id,
      )
    } else {
      base
    }
  }
}

fn validate_drive_uuids<B>(
  surviving: &[MetaReplicaDrive<B>],
  new_uuid: [u8; 16],
  old_uuid: [u8; 16],
) -> Result<()> {
  if old_uuid == [0; 16] {
    return Err(Error::Invalid(String::from(
      "old_uuid must be a non-zero 16-byte volume UUID",
    )));
  }
  if new_uuid == [0; 16] {
    return Err(Error::Invalid(String::from(
      "replacement drive reported uninitialized zero vol_uuid",
    )));
  }
  if new_uuid == old_uuid {
    return Err(Error::Invalid(String::from(
      "replacement drive UUID must differ from old_uuid",
    )));
  }
  let mut seen = HashSet::with_capacity(surviving.len());
  for drive in surviving {
    if drive.uuid == [0; 16] {
      return Err(Error::Invalid(String::from(
        "surviving drive reported uninitialized zero vol_uuid",
      )));
    }
    if drive.uuid == old_uuid {
      return Err(Error::Invalid(format!(
        "old_uuid `{}` is still present among surviving drives",
        format_vol_endpoint(old_uuid)
      )));
    }
    if drive.uuid == new_uuid {
      return Err(Error::Invalid(format!(
        "replacement drive UUID `{}` duplicates a surviving drive",
        format_vol_endpoint(new_uuid)
      )));
    }
    if !seen.insert(drive.uuid) {
      return Err(Error::Invalid(format!(
        "duplicate surviving drive UUID `{}`",
        format_vol_endpoint(drive.uuid)
      )));
    }
  }
  Ok(())
}

fn same_except_slot(a: &EcPoolLayout, b: &EcPoolLayout, slot_idx: usize) -> bool {
  a.ec_k == b.ec_k
    && a.ec_m == b.ec_m
    && a.slots.len() == b.slots.len()
    && a
      .slots
      .iter()
      .zip(b.slots.iter())
      .enumerate()
      .all(|(i, (x, y))| i == slot_idx || x == y)
}

type SeenLayout = (EcPoolLayout, WriteVer, Vec<u8>);

fn record_seen_layout(
  slot: &mut Option<SeenLayout>,
  candidate: SeenLayout,
  label: &str,
) -> Result<()> {
  if let Some((prev_layout, prev_ver, prev_data)) = slot
    && (*prev_layout != candidate.0 || *prev_ver != candidate.1 || *prev_data != candidate.2)
  {
    return Err(Error::Invalid(format!(
      "surviving replicas disagree on {label} PECL v1 layout"
    )));
  }
  *slot = Some(candidate);
  Ok(())
}

fn resolve_new_layout(
  old_seen: Option<&SeenLayout>,
  new_seen: Option<&SeenLayout>,
  old_uuid: [u8; 16],
  new_uuid: [u8; 16],
) -> Result<(EcPoolLayout, usize)> {
  match (old_seen, new_seen) {
    (Some((old_l, old_ver, _)), Some((new_l, new_ver, _))) => {
      let idx = old_l
        .slots
        .iter()
        .position(|&u| u == old_uuid)
        .ok_or_else(|| Error::Invalid(String::from("old_uuid missing from PECL v1 slots")))?;
      if !same_except_slot(old_l, new_l, idx) || new_l.slots.get(idx) != Some(&new_uuid) {
        return Err(Error::Invalid(String::from(
          "switched PECL v1 layout differs outside the replaced slot",
        )));
      }
      if *new_ver <= *old_ver {
        return Err(Error::Invalid(String::from(
          "switched PECL v1 layout version does not advance past old layout",
        )));
      }
      Ok((new_l.clone(), idx))
    }
    (Some((old_l, ..)), None) => {
      let idx = old_l
        .slots
        .iter()
        .position(|&u| u == old_uuid)
        .ok_or_else(|| Error::Invalid(String::from("old_uuid missing from PECL v1 slots")))?;
      let mut updated = old_l.clone();
      updated.slots[idx] = new_uuid;
      Ok((updated, idx))
    }
    (None, Some((new_l, ..))) => {
      let idx = new_l
        .slots
        .iter()
        .position(|&u| u == new_uuid)
        .ok_or_else(|| Error::Invalid(String::from("new_uuid missing from switched PECL v1")))?;
      Ok((new_l.clone(), idx))
    }
    (None, None) => Err(Error::Invalid(String::from(
      "no surviving replica contains a committed PECL v1 layout",
    ))),
  }
}

async fn resolve_pevo_gen<B: ObjStore>(
  surviving: &[MetaReplicaDrive<B>],
  new_drive: &MetaReplicaDrive<B>,
  new_layout: &EcPoolLayout,
  old_cluster_id: Option<[u8; 16]>,
  new_cluster_id: [u8; 16],
) -> Result<(u32, u64)> {
  let pevo_key = parse_key(VOL_OWNER_KEY)?;
  let mut max_existing_gen = 0_u64;
  let mut switched_gen: Option<u64> = None;
  let mut pool_id = EC_POOL_ID;
  for drive in surviving.iter().chain(once(new_drive)) {
    let Some(stamp) = read_pevo_opt(&drive.store, &pevo_key).await? else {
      continue;
    };
    if stamp.vol_uuid != drive.uuid
      || stamp.ec_k != new_layout.ec_k
      || stamp.ec_m != new_layout.ec_m
      || stamp.pool_id != EC_POOL_ID
    {
      return Err(Error::Invalid(format!(
        "drive `{}` has mismatched PEVO v1 ownership stamp",
        format_vol_endpoint(drive.uuid)
      )));
    }
    pool_id = stamp.pool_id;
    max_existing_gen = max_existing_gen.max(stamp.layout_gen);
    if stamp.cluster_id == new_cluster_id {
      if switched_gen.is_some_and(|prev| prev != stamp.layout_gen) {
        return Err(Error::Invalid(String::from(
          "conflicting PEVO v1 layout_gen among already-switched drives",
        )));
      }
      switched_gen = Some(stamp.layout_gen);
    } else if old_cluster_id != Some(stamp.cluster_id) {
      return Err(Error::Invalid(format!(
        "drive `{}` PEVO v1 belongs to a foreign cluster",
        format_vol_endpoint(drive.uuid)
      )));
    }
  }
  if switched_gen.is_some_and(|cur_gen| cur_gen < max_existing_gen) {
    return Err(Error::Invalid(String::from(
      "switched PEVO v1 layout_gen regressed behind existing generation",
    )));
  }
  Ok((
    pool_id,
    switched_gen.unwrap_or_else(|| max_existing_gen.saturating_add(1)),
  ))
}

async fn build_layout_plan<B: ObjStore>(
  surviving: &[MetaReplicaDrive<B>],
  new_drive: &MetaReplicaDrive<B>,
  old_uuid: [u8; 16],
) -> Result<LayoutPlan> {
  let layout_key = parse_key(POOL_LAYOUT_KEY)?;
  let mut old_seen: Option<SeenLayout> = None;
  let mut new_seen: Option<SeenLayout> = None;
  let mut valid_surviving = 0_usize;
  let mut max_epoch = Epoch(0);
  let mut max_seq = 0_u64;

  for drive in surviving {
    match probe_replica(&drive.store, &layout_key)
      .await
      .map_err(|err| Error::Server(format!("probe layout on surviving drive: {err}")))?
    {
      ReplicaProbe::Empty => continue,
      ReplicaProbe::Unresolved => {
        return Err(Error::Invalid(format!(
          "surviving drive `{}` has unresolved layout prepare",
          format_vol_endpoint(drive.uuid)
        )));
      }
      ReplicaProbe::Committed { ver, data } => {
        let layout = decode_ec_pool_layout(&data)?;
        max_epoch = max_epoch.max(ver.epoch);
        max_seq = max_seq.max(ver.seq);
        if layout.slots.contains(&old_uuid) && !layout.slots.contains(&new_drive.uuid) {
          record_seen_layout(&mut old_seen, (layout, ver, data), "existing")?;
          valid_surviving += 1;
        } else if layout.slots.contains(&new_drive.uuid) && !layout.slots.contains(&old_uuid) {
          record_seen_layout(&mut new_seen, (layout, ver, data), "switched")?;
          valid_surviving += 1;
        } else {
          return Err(Error::Invalid(format!(
            "surviving drive `{}` layout matches neither old nor new UUID",
            format_vol_endpoint(drive.uuid)
          )));
        }
      }
    }
  }

  let (new_layout, slot_idx) = resolve_new_layout(
    old_seen.as_ref(),
    new_seen.as_ref(),
    old_uuid,
    new_drive.uuid,
  )?;
  let required_majority = new_layout.slots.len() / 2 + 1;
  if new_layout.slots.len() < 3 || valid_surviving < required_majority {
    return Err(Error::Invalid(format!(
      "insufficient surviving PECL v1 majority: {valid_surviving} < {required_majority}"
    )));
  }

  let new_layout_bytes = encode_ec_layout(&new_layout);
  let new_cluster_id = layout_cluster_id(&new_layout);
  let old_cluster_id = old_seen.as_ref().map(|(l, ..)| layout_cluster_id(l));

  match probe_replica(&new_drive.store, &layout_key)
    .await
    .map_err(|err| Error::Server(format!("probe layout on replacement drive: {err}")))?
  {
    ReplicaProbe::Empty => {}
    ReplicaProbe::Unresolved => {
      return Err(Error::Invalid(String::from(
        "replacement drive has unresolved layout prepare",
      )));
    }
    ReplicaProbe::Committed { ver, data } => {
      let drv_layout = decode_ec_pool_layout(&data)?;
      if drv_layout != new_layout {
        return Err(Error::Invalid(String::from(
          "replacement drive already carries a conflicting PECL v1 layout",
        )));
      }
      if ver.seq == 0 || ver.writer_id == 0 {
        return Err(Error::Invalid(String::from(
          "replacement drive PECL v1 layout has invalid zero version",
        )));
      }
      if let Some((_, old_ver, _)) = old_seen.as_ref()
        && ver <= *old_ver
      {
        return Err(Error::Invalid(String::from(
          "replacement drive PECL v1 layout version does not advance past old layout",
        )));
      }
      record_seen_layout(&mut new_seen, (drv_layout, ver, data), "switched")?;
    }
  }

  let target_ver = match new_seen {
    Some((_, ver, _)) => ver,
    None => WriteVer {
      epoch: max_epoch,
      seq: max_seq.saturating_add(1),
      writer_id: hash64(&new_layout_bytes).max(1),
      attempt_seq: 0,
    },
  };
  let (pool_id, target_layout_gen) = resolve_pevo_gen(
    surviving,
    new_drive,
    &new_layout,
    old_cluster_id,
    new_cluster_id,
  )
  .await?;

  Ok(LayoutPlan {
    slot_idx,
    new_layout,
    new_layout_bytes,
    new_cluster_id,
    target_ver,
    pool_id,
    target_layout_gen,
  })
}

/// Runs the two-phase idempotent metadata replica replacement over open raw replica handles.
///
/// # Errors
///
/// Rejects invalid UUIDs, insufficient healthy majority, conflicting `PECL`/`PEVO` state,
/// missing blobs, or I/O flush failures.
pub async fn replace_meta_replica_on<B: ReplicaFlush>(
  surviving: &[MetaReplicaDrive<B>],
  new_drive: &MetaReplicaDrive<B>,
  old_uuid: [u8; 16],
) -> Result<ReplaceMetaReport> {
  validate_drive_uuids(surviving, new_drive.uuid, old_uuid)?;
  let plan = build_layout_plan(surviving, new_drive, old_uuid).await?;
  let (meta_keys_synced, blobs_synced) = phase1_sync_metadata(surviving, new_drive).await?;

  let target_entry = StateEntry {
    ver: plan.target_ver,
    kind: RecordKind::Live,
    size_byte: plan.new_layout_bytes.len() as u64,
    etag: unary_etag(&plan.new_layout_bytes, plan.target_ver.seq),
    checksum: Checksum::compute(ChecksumAlg::default(), &plan.new_layout_bytes),
    codec: CodecKind::Raw,
    high_entropy_hint: false,
    stream_class: StreamClass::Fresh,
  };
  let target_slot = SlotState {
    committed: Some(target_entry),
    prepared: None,
  };
  let mut slot_buf = [0_u8; MAX_SLOT_BYTES];
  let slot_len = target_slot.encode_into(&mut slot_buf);

  let mut switched = 0_usize;
  let mut already_switched = 0_usize;
  if switch_one_replica(new_drive, &plan, target_entry, &slot_buf[..slot_len]).await? {
    switched += 1;
  } else {
    already_switched += 1;
  }
  for drive in surviving {
    if switch_one_replica(drive, &plan, target_entry, &slot_buf[..slot_len]).await? {
      switched += 1;
    } else {
      already_switched += 1;
    }
  }

  Ok(ReplaceMetaReport {
    slot_idx: plan.slot_idx,
    old_uuid,
    new_uuid: new_drive.uuid,
    meta_keys_synced,
    blobs_synced,
    layout_ver: plan.target_ver,
    cluster_id: plan.new_cluster_id,
    layout_gen: plan.target_layout_gen,
    pool_id: plan.pool_id,
    switched_replicas: switched,
    already_switched_replicas: already_switched,
    remote_peers_present: false,
  })
}

fn canonical_dir(path: &Path, label: &str) -> Result<PathBuf> {
  let canonical = fs::canonicalize(path)
    .map_err(|err| Error::Invalid(format!("{label} `{}` unavailable: {err}", path.display())))?;
  if !fs::metadata(&canonical).is_ok_and(|meta| meta.is_dir()) {
    return Err(Error::Invalid(format!(
      "{label} `{}` must be an existing directory",
      path.display()
    )));
  }
  Ok(canonical)
}

/// Opens configured directory drives and executes offline two-phase metadata replica replacement.
///
/// # Errors
///
/// Returns configuration, drive-open, quorum, sync, or layout-switch errors.
pub fn replace_meta_replica_offline(
  cfg: &DaemonCfg,
  old_uuid: [u8; 16],
  new_drive_path: &Path,
) -> Result<String> {
  if cfg.node.raw_init.is_some() {
    return Err(Error::Invalid(String::from(
      "--replace-meta-replica cannot be combined with --init-raw-cluster",
    )));
  }
  if cfg.node.nvme_li.len() < 2 {
    return Err(Error::Invalid(String::from(
      "--replace-meta-replica requires at least 2 surviving drives in nvme_li",
    )));
  }
  let new_canonical = canonical_dir(new_drive_path, "replacement drive")?;
  let mut surviving_paths = Vec::with_capacity(cfg.node.nvme_li.len());
  let mut seen = HashSet::with_capacity(cfg.node.nvme_li.len());
  for disk in &cfg.node.nvme_li {
    let canonical = canonical_dir(&disk.path, "configured drive")?;
    if canonical == new_canonical {
      continue;
    }
    if !seen.insert(canonical.clone()) {
      return Err(Error::Invalid(format!(
        "duplicate drive path `{}` in nvme_li",
        disk.path.display()
      )));
    }
    surviving_paths.push(canonical);
  }
  if surviving_paths.len() < 2 {
    return Err(Error::Invalid(String::from(
      "--replace-meta-replica requires at least 2 surviving drives distinct from --new-drive",
    )));
  }
  let remote_peers_present = !cfg.node.obj_peer_li.is_empty();
  let rt =
    Runtime::new().map_err(|err| Error::Server(format!("init replacement runtime: {err}")))?;
  let mut report = rt.block_on(Box::pin(async move {
    let mut surviving = Vec::with_capacity(surviving_paths.len());
    for path in surviving_paths {
      let disk = DiskObjStore::open_dir(DiskCfg::new(path.as_path()))
        .await
        .map_err(|err| {
          Error::Server(format!(
            "open surviving drive `{}` failed: {err}",
            path.display()
          ))
        })?;
      surviving.push(MetaReplicaDrive {
        uuid: disk.vol_uuid(),
        store: disk,
      });
    }
    let new_disk = DiskObjStore::open_dir(DiskCfg::new(new_canonical.as_path()))
      .await
      .map_err(|err| {
        Error::Server(format!(
          "open replacement drive `{}` failed: {err}",
          new_canonical.display()
        ))
      })?;
    let new_drive = MetaReplicaDrive {
      uuid: new_disk.vol_uuid(),
      store: new_disk,
    };
    replace_meta_replica_on(&surviving, &new_drive, old_uuid).await
  }))?;
  report.remote_peers_present = remote_peers_present;
  Ok(report.format_summary())
}
