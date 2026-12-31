use super::{
  exists::{ExistsKey, exists_key_from_buf},
  plan::ScalarAggKey,
  *,
};
use crate::eq_key::{EqKeyBuf, append_eq_key_owned};

/// Hash bucket map for O(1) per-group generic payload deduplication.
type ExistsDedupMap = HashMap<(usize, u64), SmallVec<[usize; 1]>>;

/// Deduplicated payload rows grouped by correlation key.
pub struct ExistsGeneric {
  pub(super) width: usize,
  pub(super) group_map: HashMap<ExistsKey, ExistsGroup>,
  pub(super) payload: Vec<OwnedDatum>,
  /// Per-group payload hash buckets `(group_id, eq_hash) -> payload row indices`,
  /// populated lazily once a group receives more than one distinct row.
  pub(super) dedup: ExistsDedupMap,
}

impl ExistsGeneric {
  /// Builds an empty generic payload table for rows of `width` columns.
  pub(super) fn new(width: usize) -> Self {
    Self {
      width,
      group_map: HashMap::default(),
      payload: Vec::new(),
      dedup: HashMap::default(),
    }
  }
}

/// Payload row indices owned by one group inside the flat arena.
pub(super) struct ExistsGroup {
  pub(super) id: usize,
  pub(super) row_li: SmallVec<[usize; 1]>,
}

/// Encodes one payload slice into `eq_buf` and returns its 64-bit hash.
#[inline]
fn payload_eq_hash(payload: &[OwnedDatum], eq_buf: &mut SmallVec<[u8; 64]>) -> Result<u64> {
  eq_buf.clear_key();
  for datum in payload {
    append_eq_key_owned(datum, eq_buf)?;
  }
  Ok(ihash::hash64(eq_buf.as_slice()))
}

/// Inserts one payload row into the generic flat-arena table, deduplicating
/// only inside the same correlation key in amortized O(1) time and moving
/// unique `OwnedDatum` values without secondary clones.
pub(super) fn insert_exists_generic(
  table: &mut ExistsGeneric,
  key: &ScalarAggKey,
  payload: &mut Vec<OwnedDatum>,
  eq_buf: &mut SmallVec<[u8; 64]>,
) -> Result<usize> {
  let width = table.width;
  if width == 0 || payload.len() != width {
    payload.clear();
    return Ok(0);
  }
  let row_byte = row_work_mem_byte(payload).saturating_add(size_of::<usize>());
  let dedup_entry_byte = size_of::<(usize, u64)>()
    .saturating_add(size_of::<SmallVec<[usize; 1]>>())
    .saturating_add(32);
  if let Some(group) = table.group_map.get_mut(key.as_slice()) {
    if group.row_li.len() == 1 {
      let first_row = group.row_li[0];
      let first_start = first_row.saturating_mul(width);
      let Some(first_saved) = table
        .payload
        .get(first_start..first_start.saturating_add(width))
      else {
        payload.clear();
        return Ok(0);
      };
      if first_saved == payload.as_slice() {
        payload.clear();
        return Ok(0);
      }
      let first_hash = payload_eq_hash(first_saved, eq_buf)?;
      let new_hash = payload_eq_hash(payload, eq_buf)?;
      let new_row = table.payload.len() / width;
      table.payload.append(payload);
      group.row_li.push(new_row);
      table
        .dedup
        .entry((group.id, first_hash))
        .or_default()
        .push(first_row);
      let first_cost = dedup_entry_byte;
      let bucket = table.dedup.entry((group.id, new_hash)).or_default();
      let second_cost = if bucket.is_empty() {
        dedup_entry_byte
      } else {
        size_of::<usize>()
      };
      bucket.push(new_row);
      return Ok(
        row_byte
          .saturating_add(first_cost)
          .saturating_add(second_cost),
      );
    }
    let hash = payload_eq_hash(payload, eq_buf)?;
    if let Some(bucket) = table.dedup.get(&(group.id, hash)) {
      let duplicate = bucket.iter().any(|&row| {
        let start = row.saturating_mul(width);
        table
          .payload
          .get(start..start.saturating_add(width))
          .is_some_and(|saved| saved == payload.as_slice())
      });
      if duplicate {
        payload.clear();
        return Ok(0);
      }
    }
    let row = table.payload.len() / width;
    table.payload.append(payload);
    group.row_li.push(row);
    let bucket = table.dedup.entry((group.id, hash)).or_default();
    let bucket_cost = if bucket.is_empty() {
      dedup_entry_byte
    } else {
      size_of::<usize>()
    };
    bucket.push(row);
    Ok(row_byte.saturating_add(bucket_cost))
  } else {
    let id = table.group_map.len();
    let row = table.payload.len() / width;
    table.payload.append(payload);
    let mut row_li = SmallVec::new();
    row_li.push(row);
    let byte = key
      .len()
      .saturating_add(size_of::<ExistsKey>())
      .saturating_add(32)
      .saturating_add(row_byte);
    table
      .group_map
      .insert(exists_key_from_buf(key), ExistsGroup { id, row_li });
    Ok(byte)
  }
}
