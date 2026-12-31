//! Offline active-segment entry collector used by recovery and verification paths.

use std::{collections::BTreeMap, rc::Rc};

use anydb_spi_obj::ObjResult;
use ihash::HashMap;

use crate::{
  catalog::{CatalogCursor, CatalogEntry, CatalogLsm, DeltaOp},
  seg_io::FRAME_HEADER_LEN,
};

/// Explicit offline active-segment collector scanning the full catalog.
/// Never invoked on normal `ST1_13` mount or reload paths.
pub(crate) async fn collect_active_seg_entries(
  lsm: &CatalogLsm,
  overlay: &Rc<BTreeMap<String, DeltaOp>>,
  active_seg_id: u64,
) -> ObjResult<(HashMap<String, u64>, Option<u64>)> {
  let target_vol_id = active_seg_id + 1;
  let mut active_entries = HashMap::default();
  let mut max_end: Option<u64> = None;

  let mut visit = |key: &str, entry: &CatalogEntry| {
    if entry.vol_id == 0 || entry.vol_id != target_vol_id {
      return;
    }
    let frame_len = FRAME_HEADER_LEN
      .saturating_add(u64::from(entry.key_len))
      .saturating_add(u64::from(entry.stored_len));
    let end = entry.offset.saturating_add(frame_len);
    max_end = Some(max_end.unwrap_or(0).max(end));
    active_entries.insert(key.to_owned(), entry.offset);
  };

  if !lsm.is_empty() {
    let mut cursor = CatalogCursor::new(lsm.segments_newest_first(), Rc::clone(overlay));
    cursor.seek_prefix("").await?;
    while let Some((key, entry)) = cursor.next_entry().await? {
      visit(key.as_str(), &entry);
    }
  } else {
    for (k, op) in overlay.iter() {
      if let DeltaOp::Put(entry) = op {
        visit(k, entry);
      }
    }
  }

  Ok((active_entries, max_end))
}
