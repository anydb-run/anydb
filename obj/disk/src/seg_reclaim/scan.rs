//! Victim segment scanning and single-pass ordered LSM merge lookup for reclamation.

use core::cmp::Ordering;
use std::{collections::BTreeMap, rc::Rc};

use anydb_spi_obj::{ObjKey, ObjResult, VolStore};
use hio_fs::{IoClass, IoOpKind};

use super::corrupt;
use crate::{
  catalog::{CatalogCursor, CatalogEntry, CatalogScanStats, DeltaOp, SegMetaEntry},
  seal::SEAL_FOOTER_LEN,
  seg_io::{SEGMENT_HEADER_LEN, read_vol_exact, seg_base_offset},
  seg_proto::SealFooter,
  seg_scan::{ScannedFrameKind, SegScanReq, scan_segment_frames},
  store::DiskObjStore,
};

async fn resolve_sealed_committed_end<V: VolStore>(
  vol: &V,
  seg_id: u32,
  seg_gen: u64,
  recorded_end: Option<(u64, u64)>,
  seg_bytes: u64,
) -> ObjResult<u64> {
  if let Some((recorded_gen, end_off)) = recorded_end {
    if recorded_gen != seg_gen {
      return Err(corrupt(seg_gen, recorded_gen));
    }
    if end_off < SEGMENT_HEADER_LEN || end_off > seg_bytes {
      return Err(corrupt(seg_bytes, end_off));
    }
    return Ok(end_off);
  }

  let seg_u64 = u64::from(seg_id);
  let base = seg_base_offset(seg_u64, seg_bytes)?;
  let footer_rel = seg_bytes
    .checked_sub(SEAL_FOOTER_LEN as u64)
    .ok_or_else(|| corrupt(SEAL_FOOTER_LEN as u64, seg_bytes))?;
  let footer_bytes = read_vol_exact(vol, base + footer_rel, SEAL_FOOTER_LEN).await?;
  let footer = SealFooter::decode(&footer_bytes).map_err(|_| corrupt(1, 0))?;
  if footer.seg_id.get() != seg_u64 {
    return Err(corrupt(seg_u64, footer.seg_id.get()));
  }
  if footer.seg_gen.get() != seg_gen {
    return Err(corrupt(seg_gen, footer.seg_gen.get()));
  }
  let (meta_start, _) = footer
    .validate_bounds(seg_bytes)
    .map_err(|_| corrupt(seg_bytes, 0))?;
  let committed_end = footer.committed_end.get();
  if committed_end < SEGMENT_HEADER_LEN || committed_end > meta_start {
    return Err(corrupt(meta_start, committed_end));
  }
  Ok(committed_end)
}

pub(super) async fn collect_victim_live_items<V: VolStore>(
  store: &DiskObjStore<V>,
  victim: SegMetaEntry,
  seg_bytes: u64,
) -> ObjResult<Vec<(String, CatalogEntry)>> {
  let (recorded_end, lsm) = {
    let cat = store.catalog.borrow();
    (
      cat
        .seg_lsm
        .sealed_committed_end
        .get(&victim.seg_id)
        .copied(),
      cat.lsm.clone(),
    )
  };
  let committed_end = resolve_sealed_committed_end(
    &store.vol,
    victim.seg_id,
    victim.seg_gen,
    recorded_end,
    seg_bytes,
  )
  .await?;
  let _permit = store
    .io_sched
    .acquire(IoClass::BACKGROUND, IoOpKind::Read, seg_bytes as usize)
    .await;
  let scan = scan_segment_frames(
    &store.vol,
    SegScanReq {
      seg_id: u64::from(victim.seg_id),
      expected_gen: victim.seg_gen,
      seg_bytes,
      start_off: SEGMENT_HEADER_LEN,
      committed_end,
    },
  )
  .await?;

  let mut obj_frames: Vec<_> = scan
    .frame_li
    .into_iter()
    .filter(|frame| frame.kind == ScannedFrameKind::Object)
    .collect();
  if obj_frames.is_empty() {
    return Ok(Vec::new());
  }
  obj_frames.sort_unstable_by(|a, b| a.obj_key.cmp(&b.obj_key).then(a.offset.cmp(&b.offset)));

  let target_vol_id = u64::from(victim.seg_id).saturating_add(1);
  let mut live_items = Vec::new();
  let mut lsm_queries = Vec::new();

  {
    let cat = store.catalog.borrow();
    for (idx, frame) in obj_frames.iter().enumerate() {
      match cat.overlay.get(&frame.obj_key).copied() {
        Some(DeltaOp::Put(entry)) => {
          if entry.vol_id == target_vol_id && entry.offset == frame.offset {
            if entry.key_len != frame.key_len
              || entry.stored_len != frame.stored_len
              || entry.codec != frame.codec
              || entry.size_byte != u64::from(frame.raw_len)
            {
              return Err(corrupt(
                u64::from(entry.stored_len),
                u64::from(frame.stored_len),
              ));
            }
            live_items.push((frame.obj_key.clone(), entry));
          }
        }
        Some(DeltaOp::Tombstone { .. }) => {}
        None if !lsm.is_empty() => lsm_queries.push(idx),
        None => {}
      }
    }
  }

  if !lsm_queries.is_empty() {
    let mut stats = CatalogScanStats::default();
    if lsm_queries.len() <= 8 {
      for idx in lsm_queries {
        let frame = &obj_frames[idx];
        let Some(entry) = lsm.get(frame.obj_key.as_bytes(), &mut stats).await? else {
          continue;
        };
        if entry.vol_id != target_vol_id || entry.offset != frame.offset {
          continue;
        }
        if entry.key_len != frame.key_len
          || entry.stored_len != frame.stored_len
          || entry.codec != frame.codec
          || entry.size_byte != u64::from(frame.raw_len)
        {
          return Err(corrupt(
            u64::from(entry.stored_len),
            u64::from(frame.stored_len),
          ));
        }
        live_items.push((frame.obj_key.clone(), entry));
      }
    } else {
      // Single ordered merge scan across overlapping LSM segments eliminates N+1 point lookups.
      let first_key = obj_frames[lsm_queries[0]].obj_key.as_bytes();
      let last_key = obj_frames[lsm_queries[lsm_queries.len() - 1]]
        .obj_key
        .as_bytes();
      let mut cursor = CatalogCursor::new(lsm.segments_newest_first(), Rc::new(BTreeMap::new()));
      cursor.seek_range(first_key, last_key).await?;
      let mut cur: Option<(ObjKey, CatalogEntry)> = cursor.next_entry().await?;
      for idx in lsm_queries {
        let frame = &obj_frames[idx];
        while let Some((ref cur_key, _)) = cur {
          match cur_key.as_str().cmp(frame.obj_key.as_str()) {
            Ordering::Less => cur = cursor.next_entry().await?,
            Ordering::Equal | Ordering::Greater => break,
          }
        }
        let Some((ref cur_key, entry)) = cur else {
          break;
        };
        if cur_key.as_str() != frame.obj_key.as_str() {
          continue;
        }
        if entry.vol_id != target_vol_id || entry.offset != frame.offset {
          continue;
        }
        if entry.key_len != frame.key_len
          || entry.stored_len != frame.stored_len
          || entry.codec != frame.codec
          || entry.size_byte != u64::from(frame.raw_len)
        {
          return Err(corrupt(
            u64::from(entry.stored_len),
            u64::from(frame.stored_len),
          ));
        }
        live_items.push((frame.obj_key.clone(), entry));
      }
    }
  }
  Ok(live_items)
}
