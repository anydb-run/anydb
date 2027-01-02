//! Slot deduplication, expansion, and response mapping helpers for batch KV reads.

use ihash::{HashMap, HashMapExt};

use crate::{
  KvRpcErr,
  proto::{KvTxnBatchGetItem, KvTxnBatchGetLock},
};

const LINEAR_DEDUP_LIMIT: usize = 16;

pub(super) type BatchKeyGroup<'a> = Vec<(usize, &'a [u8])>;
pub(super) type InitialBatchResp =
  Result<(Vec<KvTxnBatchGetItem>, Vec<KvTxnBatchGetLock>), KvRpcErr>;
pub(super) type MultiShardSlotLi = Vec<(usize, Option<Vec<u8>>)>;

pub(super) fn batch_internal(msg: &'static str) -> KvRpcErr {
  KvRpcErr::Internal(Box::from(msg))
}

/// Deduplicates batch request keys while preserving original slot order.
pub(super) fn dedup_batch_keys<'a>(key_li: &[&'a [u8]]) -> (Vec<usize>, Vec<&'a [u8]>) {
  if key_li.len() <= 1 {
    return (vec![0; key_li.len()], key_li.to_vec());
  }
  let mut slot_uid = Vec::with_capacity(key_li.len());
  let mut unique_key_li = Vec::with_capacity(key_li.len());
  let mut unique_map =
    (key_li.len() > LINEAR_DEDUP_LIMIT).then(|| HashMap::with_capacity(key_li.len()));
  for &key in key_li {
    let existing = if let Some(map) = &unique_map {
      map.get(key).copied()
    } else {
      unique_key_li.iter().position(|&k| k == key)
    };
    if let Some(uid) = existing {
      slot_uid.push(uid);
      continue;
    }
    let uid = unique_key_li.len();
    if let Some(map) = &mut unique_map {
      map.insert(key, uid);
    }
    unique_key_li.push(key);
    slot_uid.push(uid);
  }
  (slot_uid, unique_key_li)
}

/// Expands single-shard unique-key results into original slot order without cloning
/// values on the last (or sole) occurrence of each unique key.
pub(super) fn expand_batch_slots(
  slot_uid: &[usize],
  unique_val_li: Vec<Option<Vec<u8>>>,
) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
  if slot_uid.len() == unique_val_li.len() {
    return Ok(unique_val_li);
  }
  fill_batch_slots(slot_uid, unique_val_li.into_iter().map(Some).collect())
}

/// Expands unique-key results back into the original request slot order without
/// cloning values on the last (or sole) occurrence of each unique key.
pub(super) fn fill_batch_slots(
  slot_uid: &[usize],
  mut unique_val_li: Vec<Option<Option<Vec<u8>>>>,
) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
  let mut out = Vec::with_capacity(slot_uid.len());
  if slot_uid.len() == unique_val_li.len() {
    for &uid in slot_uid {
      let val = unique_val_li
        .get_mut(uid)
        .and_then(Option::take)
        .ok_or_else(|| batch_internal("batch_get missing result slot"))?;
      out.push(val);
    }
    return Ok(out);
  }
  let mut rem_li = vec![0_usize; unique_val_li.len()];
  for &uid in slot_uid {
    let cnt = rem_li
      .get_mut(uid)
      .ok_or_else(|| batch_internal("batch_get missing result slot"))?;
    *cnt = cnt.saturating_add(1);
  }
  for &uid in slot_uid {
    let cnt = rem_li
      .get_mut(uid)
      .ok_or_else(|| batch_internal("batch_get missing result slot"))?;
    if *cnt == 0 {
      return Err(batch_internal("batch_get missing result slot"));
    }
    *cnt -= 1;
    let slot = unique_val_li
      .get_mut(uid)
      .ok_or_else(|| batch_internal("batch_get missing result slot"))?;
    let val = if *cnt == 0 { slot.take() } else { slot.clone() }
      .ok_or_else(|| batch_internal("batch_get missing result slot"))?;
    out.push(val);
  }
  Ok(out)
}

pub(super) fn mark_batch_slot(
  use_all: bool,
  pending: &[usize],
  seen: &mut [bool],
  raw_idx: u32,
) -> Result<usize, KvRpcErr> {
  let slot =
    usize::try_from(raw_idx).map_err(|_| batch_internal("batch_get response index overflow"))?;
  let uid = if use_all {
    if slot >= seen.len() {
      return Err(batch_internal("batch_get response index out of range"));
    }
    slot
  } else {
    let Some(&uid) = pending.get(slot) else {
      return Err(batch_internal("batch_get response index out of range"));
    };
    uid
  };
  let Some(flag) = seen.get_mut(slot) else {
    return Err(batch_internal("batch_get response slot out of range"));
  };
  if *flag {
    return Err(batch_internal("batch_get duplicate response slot"));
  }
  *flag = true;
  Ok(uid)
}

pub(super) fn apply_batch_shard_pairs(
  unique_val_li: &mut [Option<Option<Vec<u8>>>],
  pairs: MultiShardSlotLi,
) -> Result<(), KvRpcErr> {
  for (uid, val) in pairs {
    let Some(slot) = unique_val_li.get_mut(uid) else {
      return Err(batch_internal("batch_get slot index out of range"));
    };
    if slot.is_some() {
      return Err(batch_internal("batch_get duplicate slot result"));
    }
    *slot = Some(val);
  }
  Ok(())
}

pub(super) fn apply_multi_shard_ok(
  key_group: &BatchKeyGroup<'_>,
  item_li: Vec<KvTxnBatchGetItem>,
) -> Result<MultiShardSlotLi, KvRpcErr> {
  if item_li.len() != key_group.len() {
    return Err(batch_internal("batch_get response slot count mismatch"));
  }
  let mut out = vec![None; key_group.len()];
  for item in item_li {
    let slot =
      usize::try_from(item.idx).map_err(|_| batch_internal("batch_get response index overflow"))?;
    let Some(dst) = out.get_mut(slot) else {
      return Err(batch_internal("batch_get response index out of range"));
    };
    if dst.is_some() {
      return Err(batch_internal("batch_get duplicate response slot"));
    }
    *dst = Some((key_group[slot].0, item.found.then_some(item.val)));
  }
  out
    .into_iter()
    .map(|slot| slot.ok_or_else(|| batch_internal("batch_get response missing slot")))
    .collect()
}
