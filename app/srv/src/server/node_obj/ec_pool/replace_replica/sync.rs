//! Phase 1 `m/*` + `d/*` metadata sync and Phase 2 idempotent `PECL`+`PEVO` switch helpers.

use core::future::Future;

use anydb_obj_disk::DiskObjStore;
use anydb_obj_wal_rep::{
  ReplicaProbe, WriteVer, probe_replica,
  wire::{BLOB_PREFIX, RecordKind, SlotState, StateEntry, blob_key_str, parse_blob_key},
};
use anydb_spi_obj::{
  CodecKind, ListCursor, ListPageReq, ObjErr, ObjKey, ObjResult, ObjStore, PutCond, VolStore,
};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  super::{EcPoolLayout, POOL_LAYOUT_KEY, layout::format_vol_endpoint},
  MPOOL_LAYOUT_KEY,
  codec::{VOL_OWNER_KEY, VolOwnerStamp, decode_pevo, encode_pevo, parse_key},
};
use crate::error::{Error, Result};

const META_PREFIX: &str = "m/";
const LIST_PAGE_LIMIT: usize = 256;

/// Durable flush hook executed after Phase 1 sync and after each Phase 2 switch write.
pub trait ReplicaFlush: ObjStore {
  /// Flushes buffered writes to durable storage.
  fn flush_durable(&self) -> impl Future<Output = ObjResult<()>>;
}

impl ReplicaFlush for DiskObjStore {
  async fn flush_durable(&self) -> ObjResult<()> {
    self
      .vol()
      .flush()
      .await
      .map_err(|err| ObjErr::Backend(format!("flush replica volume failed: {err}").into()))
  }
}

/// Physical metadata replica handle bound to its persisted volume UUID.
#[derive(Clone)]
pub struct MetaReplicaDrive<B> {
  /// Volume UUID read from the drive superblock.
  pub uuid: [u8; 16],
  /// Underlying raw per-drive object store (never a repairing `WalRepStore`).
  pub store: B,
}

/// Validated target state shared across Phase 2 replica switches.
pub(super) struct LayoutPlan {
  pub(super) slot_idx: usize,
  pub(super) new_layout: EcPoolLayout,
  pub(super) new_layout_bytes: Vec<u8>,
  pub(super) new_cluster_id: [u8; 16],
  pub(super) target_ver: WriteVer,
  pub(super) pool_id: u32,
  pub(super) target_layout_gen: u64,
}

pub(super) async fn read_pevo_opt<B: ObjStore>(
  store: &B,
  key: &ObjKey,
) -> Result<Option<VolOwnerStamp>> {
  match store.get(key).await {
    Ok(obj) => decode_pevo(&obj.data).map(Some),
    Err(ObjErr::NotFound) => Ok(None),
    Err(err) => Err(Error::Server(format!("read {VOL_OWNER_KEY} failed: {err}"))),
  }
}

async fn list_all_prefix<B: ObjStore>(store: &B, prefix: &str) -> Result<Vec<String>> {
  let mut out = Vec::new();
  let mut cursor: Option<ListCursor> = None;
  loop {
    let req = ListPageReq {
      prefix: Box::from(prefix),
      start_after: cursor.take(),
      limit: LIST_PAGE_LIMIT,
    };
    let page = store
      .list_page(&req)
      .await
      .map_err(|err| Error::Server(format!("list `{prefix}` failed: {err}")))?;
    if !page.valid_for(&req) {
      return Err(Error::Server(format!(
        "invalid list_page response for `{prefix}`"
      )));
    }
    for item in page.item_li {
      out.push(item.key.as_str().to_owned());
    }
    if !page.truncated {
      break;
    }
    cursor = page.next_cursor;
    if cursor.is_none() {
      break;
    }
  }
  Ok(out)
}

async fn verify_blob_present<B: ObjStore>(
  store: &B,
  key: &ObjKey,
  entry: StateEntry,
) -> Result<bool> {
  match store.get(key).await {
    Ok(obj) => {
      Ok(obj.data.len() as u64 == entry.size_byte && entry.checksum.verify(&obj.data).is_ok())
    }
    Err(ObjErr::NotFound) => Ok(false),
    Err(err) => Err(Error::Server(format!(
      "read blob `{}` failed: {err}",
      key.as_str()
    ))),
  }
}

async fn copy_entry_blob<B: ObjStore>(
  surviving: &[MetaReplicaDrive<B>],
  new_drive: &MetaReplicaDrive<B>,
  logical_key: &str,
  entry: StateEntry,
) -> Result<bool> {
  if entry.kind != RecordKind::Live {
    return Ok(false);
  }
  let bkey = blob_key_str(logical_key, entry.ver)
    .map_err(|err| Error::Server(format!("invalid blob key `{logical_key}`: {err}")))?;
  if verify_blob_present(&new_drive.store, &bkey, entry).await? {
    return Ok(false);
  }
  for src in surviving {
    let Ok(obj) = src.store.get(&bkey).await else {
      continue;
    };
    if obj.data.len() as u64 != entry.size_byte || entry.checksum.verify(&obj.data).is_err() {
      continue;
    }
    new_drive
      .store
      .put(
        &bkey,
        &obj.data,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await
      .map_err(|err| Error::Server(format!("write blob `{}` failed: {err}", bkey.as_str())))?;
    return Ok(true);
  }
  Err(Error::Server(format!(
    "missing verified blob `{}` across surviving replicas",
    bkey.as_str()
  )))
}

async fn sync_extra_blobs<B: ObjStore>(
  surviving: &[MetaReplicaDrive<B>],
  new_drive: &MetaReplicaDrive<B>,
) -> Result<usize> {
  let mut blob_key_map: HashMap<String, Vec<usize>> = HashMap::new();
  for (idx, src) in surviving.iter().enumerate() {
    for raw in list_all_prefix(&src.store, BLOB_PREFIX).await? {
      if let Some((_, logical_key)) = parse_blob_key(&raw)
        && logical_key != POOL_LAYOUT_KEY
      {
        blob_key_map.entry(raw).or_default().push(idx);
      }
    }
  }
  let mut extra_blobs: Vec<String> = blob_key_map.keys().cloned().collect();
  extra_blobs.sort_unstable();
  let mut synced = 0_usize;
  for raw_bkey in extra_blobs {
    let bkey = parse_key(&raw_bkey)?;
    if new_drive.store.head(&bkey).await.is_ok() {
      continue;
    }
    let Some(src_indices) = blob_key_map.get(&raw_bkey) else {
      continue;
    };
    for &idx in src_indices {
      let Ok(obj) = surviving[idx].store.get(&bkey).await else {
        continue;
      };
      match new_drive
        .store
        .put(
          &bkey,
          &obj.data,
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await
      {
        Ok(_) => synced += 1,
        Err(ObjErr::AlreadyExists) => {}
        Err(err) => {
          return Err(Error::Server(format!(
            "copy blob `{raw_bkey}` to replacement drive failed: {err}"
          )));
        }
      }
      break;
    }
  }
  Ok(synced)
}

pub(super) async fn phase1_sync_metadata<B: ReplicaFlush>(
  surviving: &[MetaReplicaDrive<B>],
  new_drive: &MetaReplicaDrive<B>,
) -> Result<(usize, usize)> {
  let mut meta_key_set = HashSet::new();
  for src in surviving {
    for raw in list_all_prefix(&src.store, META_PREFIX).await? {
      if raw != MPOOL_LAYOUT_KEY {
        meta_key_set.insert(raw);
      }
    }
  }
  let mut meta_keys: Vec<String> = meta_key_set.into_iter().collect();
  meta_keys.sort_unstable();

  let mut meta_synced = 0_usize;
  let mut blobs_synced = 0_usize;
  for raw_mkey in meta_keys {
    let Some(logical_key) = raw_mkey.strip_prefix(META_PREFIX) else {
      continue;
    };
    let mkey = parse_key(&raw_mkey)?;
    let mut merged = SlotState::default();
    let mut saw_any = false;
    for src in surviving {
      match src.store.get(&mkey).await {
        Ok(obj) => {
          let state = SlotState::decode(&obj.data).map_err(|err| {
            Error::Server(format!(
              "decode slot `{raw_mkey}` on surviving drive: {err}"
            ))
          })?;
          merged.merge_from(state);
          saw_any = true;
        }
        Err(ObjErr::NotFound) => {}
        Err(err) => {
          return Err(Error::Server(format!(
            "read slot `{raw_mkey}` on surviving drive failed: {err}"
          )));
        }
      }
    }
    if !saw_any {
      continue;
    }
    let existing_raw = match new_drive.store.get(&mkey).await {
      Ok(obj) => {
        if let Ok(state) = SlotState::decode(&obj.data) {
          merged.merge_from(state);
        }
        Some(obj.data)
      }
      Err(ObjErr::NotFound) => None,
      Err(err) => {
        return Err(Error::Server(format!(
          "read slot `{raw_mkey}` on replacement drive failed: {err}"
        )));
      }
    };
    if let Some(c) = merged.committed
      && merged.committed_data.is_none()
      && copy_entry_blob(surviving, new_drive, logical_key, c).await?
    {
      blobs_synced += 1;
    }
    if let Some(p) = merged.prepared
      && merged.prepared_data.is_none()
      && copy_entry_blob(surviving, new_drive, logical_key, p).await?
    {
      blobs_synced += 1;
    }
    let encoded = merged.encode();
    if existing_raw.as_deref() != Some(encoded.as_slice()) {
      new_drive
        .store
        .put(
          &mkey,
          &encoded,
          PutCond::overwrite().with_codec(CodecKind::Raw),
        )
        .await
        .map_err(|err| Error::Server(format!("write slot `{raw_mkey}` failed: {err}")))?;
      meta_synced += 1;
    }
  }

  blobs_synced += sync_extra_blobs(surviving, new_drive).await?;
  new_drive
    .store
    .flush_durable()
    .await
    .map_err(|err| Error::Server(format!("flush replacement drive after Phase 1: {err}")))?;
  Ok((meta_synced, blobs_synced))
}

pub(super) async fn switch_one_replica<B: ReplicaFlush>(
  drive: &MetaReplicaDrive<B>,
  plan: &LayoutPlan,
  target_entry: StateEntry,
  target_slot_bytes: &[u8],
) -> Result<bool> {
  let layout_key = parse_key(POOL_LAYOUT_KEY)?;
  let mlayout_key = parse_key(MPOOL_LAYOUT_KEY)?;
  let pevo_key = parse_key(VOL_OWNER_KEY)?;
  let pecl_ready = match probe_replica(&drive.store, &layout_key).await {
    Ok(ReplicaProbe::Committed { ver, data }) => {
      ver == plan.target_ver && data == plan.new_layout_bytes
    }
    Ok(ReplicaProbe::Empty | ReplicaProbe::Unresolved) => false,
    Err(err) => {
      return Err(Error::Server(format!(
        "probe layout on drive `{}` failed: {err}",
        format_vol_endpoint(drive.uuid)
      )));
    }
  };
  let target_pevo = VolOwnerStamp {
    ec_k: plan.new_layout.ec_k,
    ec_m: plan.new_layout.ec_m,
    pool_id: plan.pool_id,
    layout_gen: plan.target_layout_gen,
    cluster_id: plan.new_cluster_id,
    vol_uuid: drive.uuid,
  };
  let pevo_ready = read_pevo_opt(&drive.store, &pevo_key).await?.as_ref() == Some(&target_pevo);
  if pecl_ready && pevo_ready {
    return Ok(false);
  }
  if !pecl_ready {
    let bkey = blob_key_str(POOL_LAYOUT_KEY, plan.target_ver)
      .map_err(|err| Error::Server(format!("invalid layout blob key: {err}")))?;
    match drive
      .store
      .put(
        &bkey,
        &plan.new_layout_bytes,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
    {
      Ok(_) => {}
      Err(ObjErr::AlreadyExists) => {
        let existing = drive
          .store
          .get(&bkey)
          .await
          .map_err(|err| Error::Server(format!("verify existing layout blob failed: {err}")))?;
        target_entry
          .checksum
          .verify(&existing.data)
          .map_err(|err| Error::Server(format!("existing layout blob corrupt: {err}")))?;
        if existing.data != plan.new_layout_bytes {
          return Err(Error::Server(String::from(
            "existing layout blob bytes conflict with target PECL v1",
          )));
        }
      }
      Err(err) => return Err(Error::Server(format!("write layout blob failed: {err}"))),
    }
    drive
      .store
      .put(
        &mlayout_key,
        target_slot_bytes,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await
      .map_err(|err| Error::Server(format!("write layout slot failed: {err}")))?;
  }
  if !pevo_ready {
    let pevo_bytes = encode_pevo(&target_pevo)?;
    drive
      .store
      .put(
        &pevo_key,
        &pevo_bytes,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await
      .map_err(|err| Error::Server(format!("write {VOL_OWNER_KEY} failed: {err}")))?;
  }
  drive
    .store
    .flush_durable()
    .await
    .map_err(|err| Error::Server(format!("flush replica after Phase 2 switch: {err}")))?;
  Ok(true)
}
