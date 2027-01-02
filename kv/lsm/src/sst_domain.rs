//! Enforce declared SST key domains before exposing a manifest or publishing a compaction.

use anydb_kv_format::{
  DEFAULT_MAX_RAW_LEN, FOOTER_LEN, FilterKeyDomain, FormatErr, SstFilterRef, SstFooter, SstMeta,
  VersionEdit, join_bounded,
};
use anydb_spi_cache::BlockCache;
use anydb_spi_obj::{CodecKind, ObjErr, ObjKey, ObjStore, PutCond, RangeSpec};
use anydb_spi_type::Epoch;
use hio_ctrl::{ExpBackoff, retry_cas_with};
use ihash::{HashSet, HashSetExt};

use crate::{
  config::LsmCfg,
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  keys::{manifest_edit_key, map_obj_err, sst_obj_key},
  level_view::{ManifestHead, SST_ID_RESERVE_BATCH},
  persist::{LoadedManifest, load_manifest, persist_open_epoch_if_needed},
};

pub(crate) struct OpenedManifest {
  pub(crate) loaded: LoadedManifest,
  pub(crate) reserved_start: u64,
}

const VERIFY_CONCURRENCY: usize = 4;
const FLOOR_CAS_RETRY_LIMIT: u32 = 32;

fn domain_mismatch(id: u64, expected: FilterKeyDomain) -> LsmErr {
  LsmErr::InvalidCfg(
    format!("SST {id} key domain differs from {expected:?}; rebuild it in the requested order")
      .into(),
  )
}

async fn verify_tables<O: ObjStore>(obj: &O, cfg: &LsmCfg, tables: &[SstMeta]) -> LsmResult<()> {
  join_bounded(tables, VERIFY_CONCURRENCY, |meta| {
    let key = sst_obj_key(cfg.shard_id, meta);
    let id = meta.sst_id;
    let size = meta.size_byte;
    async move {
      let key = key?;
      let off = size
        .checked_sub(FOOTER_LEN as u64)
        .ok_or(FormatErr::Truncated)?;
      let tail = obj
        .range_read(
          &key,
          RangeSpec {
            off,
            len: FOOTER_LEN as u32,
          },
        )
        .await
        .map_err(map_obj_err)?;
      let footer = SstFooter::decode(&tail)?;
      if footer.index_off.checked_add(u64::from(footer.index_len)) != Some(off) {
        return Err(FormatErr::Truncated.into());
      }
      let len = footer.filter_len as usize;
      if len > DEFAULT_MAX_RAW_LEN {
        return Err(
          FormatErr::PayloadTooLarge {
            len,
            limit: DEFAULT_MAX_RAW_LEN,
          }
          .into(),
        );
      }
      // An omitted filter still has an AFLT header and CRC. Verify both before trusting the tag.
      let bytes = obj
        .range_read(
          &key,
          RangeSpec {
            off: footer.filter_off,
            len: footer.filter_len,
          },
        )
        .await
        .map_err(map_obj_err)?;
      if bytes.len() != len {
        return Err(FormatErr::Truncated.into());
      }
      if SstFilterRef::decode(&bytes)?.key_domain() != cfg.filter_key_domain {
        return Err(domain_mismatch(id, cfg.filter_key_domain));
      }
      Ok(())
    }
  })
  .await?;
  Ok(())
}

pub(crate) struct CompactionBase<'a> {
  pub(crate) head: &'a ManifestHead,
  pub(crate) live_sst_ids: &'a HashSet<u64>,
  pub(crate) in_flight_gen_ids: &'a [u64],
  pub(crate) cur_ver: u64,
  pub(crate) epoch: u64,
}

pub(crate) fn build_compaction_edit(
  base: CompactionBase<'_>,
  input_sst_id_li: &[u64],
  output_sst_li: Vec<SstMeta>,
) -> LsmResult<VersionEdit> {
  let CompactionBase {
    head,
    live_sst_ids,
    in_flight_gen_ids,
    cur_ver,
    epoch,
  } = base;
  let mut input_set = HashSet::with_capacity(input_sst_id_li.len());
  for &id in input_sst_id_li {
    if !live_sst_ids.contains(&id) || !input_set.insert(id) {
      return Err(LsmErr::ManifestConflict { version: cur_ver });
    }
  }
  let mut output_set = HashSet::with_capacity(output_sst_li.len());
  let mut max_out_id = 0_u64;
  for out in &output_sst_li {
    let in_flight_conflict = in_flight_gen_ids.contains(&out.sst_id);
    if in_flight_conflict
      || !output_set.insert(out.sst_id)
      || (!input_set.contains(&out.sst_id) && live_sst_ids.contains(&out.sst_id))
    {
      return Err(LsmErr::ManifestConflict { version: cur_ver });
    }
    max_out_id = max_out_id.max(out.sst_id);
  }
  let mut edit = head.new_edit(epoch)?;
  head.record_sst_output(&mut edit, max_out_id, !in_flight_gen_ids.is_empty())?;
  edit.add_sst_li = output_sst_li;
  edit.del_sst_id_li = input_sst_id_li.to_vec();
  Ok(edit)
}

pub(crate) async fn verify_compaction_domain<O: ObjStore>(
  obj: &O,
  cfg: &LsmCfg,
  tables: &mut [SstMeta],
) -> LsmResult<()> {
  // Compaction metadata is external. Never trust a bit copied from an input SST.
  for meta in tables.iter() {
    if meta.key_domain()? != cfg.filter_key_domain {
      return Err(domain_mismatch(meta.sst_id, cfg.filter_key_domain));
    }
  }
  verify_tables(obj, cfg, tables).await?;
  Ok(())
}

fn verify_open_domain(cfg: &LsmCfg, tables: &[SstMeta]) -> LsmResult<()> {
  let domain = cfg.filter_key_domain;
  for meta in tables {
    if meta.key_domain()? != domain {
      return Err(domain_mismatch(meta.sst_id, domain));
    }
  }
  Ok(())
}

/// Reserves a compaction output SST ID batch start above the shared `.compactions` counter.
///
/// A missing `compactions/{shard_id}/next_sst_id` object leaves the store untouched so pure LSM
/// engines never create compaction metadata; a present counter is CAS-advanced to
/// `start + batch_len` and its previous next value bounds the returned range start.
pub(crate) async fn reserve_compaction_sst_floor<O: ObjStore>(
  obj: &O,
  shard_id: u64,
  scope: &str,
  epoch: Epoch,
  min_start: u64,
  batch_len: u64,
) -> LsmResult<u64> {
  let floor = min_start.max(1);
  let key = ObjKey::parse(&format!("compactions/{shard_id}/next_sst_id")).map_err(map_obj_err)?;
  let key_ref = &key;
  let out = retry_cas_with(
    FLOOR_CAS_RETRY_LIMIT,
    ExpBackoff::cas(),
    |err: &LsmErr| matches!(err, LsmErr::ManifestConflict { .. }),
    move |_| {
      let obj = obj;
      let key = key_ref;
      let floor = floor;
      let batch_len = batch_len;
      async move {
        let raw = match obj.get(key).await {
          Ok(raw) => raw,
          Err(ObjErr::NotFound) => return Ok(floor),
          Err(err) => return Err(map_obj_err(err)),
        };
        let bytes = <[u8; 8]>::try_from(raw.data.as_slice())
          .map_err(|_| FormatErr::InvalidBlock("compaction sst floor width".into()))?;
        let start = floor.max(u64::from_be_bytes(bytes)).max(1);
        let next = start
          .checked_add(batch_len.max(1))
          .ok_or_else(|| FormatErr::InvalidBlock("next_sst_id u64 overflow".into()))?;
        match obj
          .put(
            key,
            &next.to_be_bytes(),
            PutCond::if_version(raw.meta.version)
              .with_fence(scope, epoch)
              .with_codec(CodecKind::Raw),
          )
          .await
        {
          Ok(_) => Ok(start),
          Err(ObjErr::AlreadyExists | ObjErr::VersionConflict { .. }) => {
            Err(LsmErr::ManifestConflict { version: floor })
          }
          Err(err) => Err(map_obj_err(err)),
        }
      }
    },
  )
  .await?;
  out.ok_or(LsmErr::ManifestConflict { version: floor })
}

pub(crate) async fn open_manifest<O: ObjStore>(obj: &O, cfg: &LsmCfg) -> LsmResult<OpenedManifest> {
  // Reject a misconfigured key domain before fencing the shard epoch.
  let before = load_manifest(obj, cfg).await?.manifest;
  verify_open_domain(cfg, &before.sst_li)?;
  obj
    .fence_epoch(&cfg.scope, cfg.epoch)
    .await
    .map_err(map_obj_err)?;
  let mut loaded = load_manifest(obj, cfg).await?;
  // After fencing, the edit sequence cannot advance or regress. Check the
  // successor directly before a takeover can checkpoint a stale listing.
  if loaded.manifest.edit_seq < before.edit_seq {
    return Err(LsmErr::Format(FormatErr::InvalidBlock(
      "manifest regressed after fencing".into(),
    )));
  }
  if let Some(next) = loaded.manifest.edit_seq.checked_add(1) {
    let key = manifest_edit_key(cfg.shard_id, next)?;
    match obj.head(&key).await {
      Ok(_) => {
        return Err(LsmErr::Format(FormatErr::InvalidBlock(
          format!("manifest listing omitted edit {next}").into(),
        )));
      }
      Err(ObjErr::NotFound) => {}
      Err(err) => return Err(map_obj_err(err)),
    }
  }
  if before.sst_li != loaded.manifest.sst_li {
    verify_open_domain(cfg, &loaded.manifest.sst_li)?;
  }
  let reserved_start = loaded.manifest.next_sst_id.max(1);
  if loaded.is_initial || loaded.manifest.epoch < cfg.epoch.0 {
    let floor_start = reserve_compaction_sst_floor(
      obj,
      cfg.shard_id,
      &cfg.scope,
      cfg.epoch,
      reserved_start,
      SST_ID_RESERVE_BATCH,
    )
    .await?;
    loaded.manifest.next_sst_id = floor_start
      .checked_add(SST_ID_RESERVE_BATCH)
      .ok_or_else(|| FormatErr::InvalidBlock("next_sst_id u64 overflow".into()))?;
    loaded.manifest.reserved_sst_floor = loaded.manifest.reserved_sst_floor.max(floor_start);
    persist_open_epoch_if_needed(obj, cfg, &mut loaded).await?;
    return Ok(OpenedManifest {
      loaded,
      reserved_start: floor_start,
    });
  }
  persist_open_epoch_if_needed(obj, cfg, &mut loaded).await?;
  Ok(OpenedManifest {
    loaded,
    reserved_start,
  })
}

impl<O: ObjStore, D, C: BlockCache> LsmEngine<O, D, C> {
  /// Persists the next flush SST ID batch after any remote compaction output floor.
  ///
  /// Callers hold the engine flush gate, so the reservation stays serialized with flush and
  /// compaction publication while still skipping remote IDs already handed to workers.
  pub(crate) async fn reserve_flush_sst_batch(&self) -> LsmResult<()> {
    let epoch = self.inner.cfg.epoch.0;
    let (min_start, pending_flush) = {
      let st = self.inner.state.borrow();
      (
        st.manifest_head.next_sst_id.max(1),
        st.in_flight_flush.is_some(),
      )
    };
    let floor_start = reserve_compaction_sst_floor(
      &self.inner.obj,
      self.inner.cfg.shard_id,
      &self.inner.cfg.scope,
      self.inner.cfg.epoch,
      min_start,
      SST_ID_RESERVE_BATCH,
    )
    .await?;
    let (reserve_start, reserve_edit) = {
      let st = self.inner.state.borrow();
      st.manifest_head.build_reserve_sst_id_edit(
        epoch,
        SST_ID_RESERVE_BATCH,
        floor_start,
        pending_flush,
      )?
    };
    let _ = self.commit_version_edit_locked(reserve_edit).await?;
    self
      .inner
      .state
      .borrow_mut()
      .manifest_head
      .grant_reserved_range(reserve_start);
    Ok(())
  }

  /// Returns `manifest_head.next_sst_id` once every in-flight flush or publish has settled.
  pub async fn stable_next_sst_id(&self) -> u64 {
    let _flush_guard = self.inner.flush_gate.lock().await;
    self.inner.state.borrow().manifest_head.next_sst_id
  }
}
