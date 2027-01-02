//! Container body decoding of the RDB v10/v11 and Valkey 9 (80/81) reader.
//!
//! The parser in [`super::decode`] commits one top-level item at a time; this
//! module decodes the container body of one key record, rejecting every length,
//! element count or stream identifier that does not fit the configured bound.

use core::{mem::size_of, str::from_utf8};
use std::collections::BTreeMap;

use crate::{
  error::{Error, Result},
  rdb::{
    decode::{Decoded, PREALLOC_CAP, RdbLimit, slice_at},
    listpack::{decode_intset, decode_listpack, decode_stream_listpack_with_limit},
    model::{
      HashField, PathHashPath, SnapshotValue, StreamConsumer, StreamGroup, StreamId,
      StreamListpack, StreamPending, StreamRecord, ZSetItem,
    },
    str_codec::{Attempt, DecodeBudget, element_cnt, plain_len, read_string, read_string_cow},
    write::{
      EXPIRY_NONE, RDB_MODULE_OPCODE_EOF, RDB_MODULE_OPCODE_STRING, RDB_TYPE_HASH, RDB_TYPE_HASH_2,
      RDB_TYPE_HASH_LISTPACK, RDB_TYPE_LIST, RDB_TYPE_LIST_QUICKLIST_2, RDB_TYPE_MODULE_2,
      RDB_TYPE_PATH_HASH, RDB_TYPE_SET, RDB_TYPE_SET_INTSET, RDB_TYPE_SET_LISTPACK,
      RDB_TYPE_STREAM_LISTPACKS_2, RDB_TYPE_STREAM_LISTPACKS_3, RDB_TYPE_STRING, RDB_TYPE_ZSET_2,
      RDB_TYPE_ZSET_LISTPACK, RdbVersion, read_le_u64,
    },
  },
};

fn ensure_unique_by<T>(items: &[T], key: impl Fn(&T) -> &[u8]) -> Result<()> {
  if items.len() <= 1 {
    return Ok(());
  }
  let mut order: Vec<usize> = (0..items.len()).collect();
  order.sort_unstable_by(|&a, &b| key(&items[a]).cmp(key(&items[b])));
  for pair in order.windows(2) {
    if key(&items[pair[0]]) == key(&items[pair[1]]) {
      return Err(Error::Corrupt);
    }
  }
  Ok(())
}

/// Decodes the body of one key record.
pub(super) fn read_body(
  raw: &[u8],
  at: usize,
  value_type: u8,
  version: RdbVersion,
  limit: &RdbLimit,
  budget: &mut DecodeBudget,
) -> Attempt<SnapshotValue> {
  if matches!(
    value_type,
    RDB_TYPE_SET_LISTPACK | RDB_TYPE_STREAM_LISTPACKS_3
  ) && version.number() < 11
  {
    return Err(Error::Corrupt);
  }
  // `RDB_TYPE_HASH_2` is a Valkey-defined type, so a Redis-magic file that
  // declares it is corrupt rather than silently misread.
  if value_type == RDB_TYPE_HASH_2 && !version.is_valkey_magic() {
    return Err(Error::Corrupt);
  }
  if value_type == RDB_TYPE_PATH_HASH && !version.supports_path_hash() {
    return Err(Error::Corrupt);
  }
  match value_type {
    RDB_TYPE_STRING => match read_string(raw, at, limit, budget)? {
      Decoded::Done(value, next) => Ok(Decoded::Done(SnapshotValue::String(value), next)),
      Decoded::Incomplete => Ok(Decoded::Incomplete),
    },
    RDB_TYPE_LIST => read_string_list(raw, at, limit, budget, false),
    RDB_TYPE_SET => read_string_list(raw, at, limit, budget, true),
    RDB_TYPE_HASH => read_hash(raw, at, limit, budget, false),
    RDB_TYPE_HASH_2 => read_hash(raw, at, limit, budget, true),
    RDB_TYPE_ZSET_2 => read_zset(raw, at, limit, budget),
    RDB_TYPE_SET_INTSET => read_intset(raw, at, limit, budget),
    RDB_TYPE_HASH_LISTPACK => read_hash_listpack(raw, at, limit, budget),
    RDB_TYPE_ZSET_LISTPACK => read_zset_listpack(raw, at, limit, budget),
    RDB_TYPE_LIST_QUICKLIST_2 => read_quicklist2(raw, at, limit, budget),
    RDB_TYPE_SET_LISTPACK => read_set_listpack(raw, at, limit, budget),
    RDB_TYPE_STREAM_LISTPACKS_2 => read_stream(raw, at, limit, budget, false),
    RDB_TYPE_STREAM_LISTPACKS_3 => read_stream(raw, at, limit, budget, true),
    RDB_TYPE_PATH_HASH => read_path_hash(raw, at, limit, budget),
    _ => Err(Error::Corrupt),
  }
}

/// Decodes one module record carrying a single string payload.
pub(super) fn read_module_string(
  raw: &[u8],
  at: usize,
  value_type: u8,
  limit: &RdbLimit,
  budget: &mut DecodeBudget,
) -> Attempt<(u64, Vec<u8>)> {
  if value_type != RDB_TYPE_MODULE_2 {
    return Err(Error::Corrupt);
  }
  let Decoded::Done((module_id, mut cursor), _) = plain_len(raw, at)? else {
    return Ok(Decoded::Incomplete);
  };
  let Some(&opcode) = raw.get(cursor) else {
    return Ok(Decoded::Incomplete);
  };
  if opcode != RDB_MODULE_OPCODE_STRING {
    return Err(Error::Corrupt);
  }
  cursor += 1;
  let Decoded::Done(payload, next) = read_string(raw, cursor, limit, budget)? else {
    return Ok(Decoded::Incomplete);
  };
  match raw.get(next) {
    None => Ok(Decoded::Incomplete),
    Some(&RDB_MODULE_OPCODE_EOF) => Ok(Decoded::Done((module_id, payload), next + 1)),
    Some(_) => Err(Error::Corrupt),
  }
}

/// Decodes one compact intset body.
fn read_intset(
  raw: &[u8],
  at: usize,
  limit: &RdbLimit,
  budget: &mut DecodeBudget,
) -> Attempt<SnapshotValue> {
  let Decoded::Done(blob, next) = read_string_cow(raw, at, limit, budget)? else {
    return Ok(Decoded::Incomplete);
  };
  Ok(Decoded::Done(
    SnapshotValue::Set(decode_intset(&blob, limit.element_cnt, budget)?),
    next,
  ))
}

/// Decodes one hash stored as a flat listpack of field/value pairs.
fn read_hash_listpack(
  raw: &[u8],
  at: usize,
  limit: &RdbLimit,
  budget: &mut DecodeBudget,
) -> Attempt<SnapshotValue> {
  let Decoded::Done(blob, next) = read_string_cow(raw, at, limit, budget)? else {
    return Ok(Decoded::Incomplete);
  };
  let item_li = decode_listpack(&blob, limit.element_cnt, budget)?;
  if item_li.is_empty() || !item_li.len().is_multiple_of(2) {
    return Err(Error::Corrupt);
  }
  let mut field_li = Vec::with_capacity(item_li.len() / 2);
  let mut iter = item_li.into_iter();
  while let (Some(field), Some(value)) = (iter.next(), iter.next()) {
    budget.charge(size_of::<HashField>() + size_of::<usize>())?;
    field_li.push(HashField {
      field,
      value,
      expire_at_ms: None,
    });
  }
  ensure_unique_by(&field_li, |entry| &entry.field)?;
  Ok(Decoded::Done(SnapshotValue::Hash(field_li), next))
}

/// Decodes one sorted set stored as a flat listpack of member/score pairs.
fn read_zset_listpack(
  raw: &[u8],
  at: usize,
  limit: &RdbLimit,
  budget: &mut DecodeBudget,
) -> Attempt<SnapshotValue> {
  let Decoded::Done(blob, next) = read_string_cow(raw, at, limit, budget)? else {
    return Ok(Decoded::Incomplete);
  };
  let item_li = decode_listpack(&blob, limit.element_cnt, budget)?;
  if item_li.is_empty() || !item_li.len().is_multiple_of(2) {
    return Err(Error::Corrupt);
  }
  let mut zset_li = Vec::with_capacity(item_li.len() / 2);
  let mut iter = item_li.into_iter();
  while let (Some(member), Some(score_raw)) = (iter.next(), iter.next()) {
    budget.charge(size_of::<ZSetItem>() + size_of::<usize>())?;
    zset_li.push(ZSetItem {
      member,
      score: parse_score(&score_raw)?,
    });
  }
  ensure_unique_by(&zset_li, |entry| &entry.member)?;
  Ok(Decoded::Done(SnapshotValue::ZSet(zset_li), next))
}

/// Decodes one set stored as a flat listpack of members.
fn read_set_listpack(
  raw: &[u8],
  at: usize,
  limit: &RdbLimit,
  budget: &mut DecodeBudget,
) -> Attempt<SnapshotValue> {
  let Decoded::Done(blob, next) = read_string_cow(raw, at, limit, budget)? else {
    return Ok(Decoded::Incomplete);
  };
  let member_li = decode_listpack(&blob, limit.element_cnt, budget)?;
  if member_li.is_empty() {
    return Err(Error::Corrupt);
  }
  let index_bytes = member_li
    .len()
    .checked_mul(size_of::<usize>())
    .ok_or(Error::Corrupt)?;
  budget.charge(index_bytes)?;
  ensure_unique_by(&member_li, Vec::as_slice)?;
  Ok(Decoded::Done(SnapshotValue::Set(member_li), next))
}

/// Decodes one quicklist of plain or listpack nodes.
fn read_quicklist2(
  raw: &[u8],
  at: usize,
  limit: &RdbLimit,
  budget: &mut DecodeBudget,
) -> Attempt<SnapshotValue> {
  let Decoded::Done((node_cnt, mut cursor), _) = element_cnt(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let mut element_li = Vec::with_capacity(node_cnt.min(PREALLOC_CAP));
  let mut total_cnt = 0_u64;
  for _ in 0..node_cnt {
    let Decoded::Done((container, body_at), _) = plain_len(raw, cursor)? else {
      return Ok(Decoded::Incomplete);
    };
    let Decoded::Done(node, next) = read_string_cow(raw, body_at, limit, budget)? else {
      return Ok(Decoded::Incomplete);
    };
    cursor = next;
    let added = match container {
      // A plain node carries one raw element.
      1 => {
        budget.charge(size_of::<Vec<u8>>())?;
        element_li.push(node.into_owned());
        1
      }
      // A packed node carries a listpack of elements. Only the remaining
      // cross-node budget is in scope, so one oversized node cannot pass the
      // per-listpack check and then overflow the container limit.
      2 => {
        let remain = limit
          .element_cnt
          .checked_sub(total_cnt)
          .ok_or(Error::Corrupt)?;
        let item_li = decode_listpack(&node, remain, budget)?;
        let added = u64::try_from(item_li.len()).map_err(|_| Error::Corrupt)?;
        element_li.extend(item_li);
        added
      }
      _ => return Err(Error::Corrupt),
    };
    // The cross-node total must stay bounded even when every node is legal.
    total_cnt = total_cnt.checked_add(added).ok_or(Error::Corrupt)?;
    if total_cnt > limit.element_cnt {
      return Err(Error::Corrupt);
    }
  }
  Ok(Decoded::Done(SnapshotValue::List(element_li), cursor))
}

/// Parses one textual sorted-set score.
fn parse_score(raw: &[u8]) -> Result<f64> {
  let text = from_utf8(raw).map_err(|_| Error::Corrupt)?;
  let score = text.parse::<f64>().map_err(|_| Error::Corrupt)?;
  if score.is_nan() {
    return Err(Error::Corrupt);
  }
  Ok(score)
}

/// Decodes one list or set body.
fn read_string_list(
  raw: &[u8],
  at: usize,
  limit: &RdbLimit,
  budget: &mut DecodeBudget,
  as_set: bool,
) -> Attempt<SnapshotValue> {
  let Decoded::Done((cnt, mut cursor), _) = element_cnt(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let mut item_li = Vec::with_capacity(cnt.min(PREALLOC_CAP));
  let per_item = size_of::<Vec<u8>>() + if as_set { size_of::<usize>() } else { 0 };
  for _ in 0..cnt {
    let Decoded::Done(item, next) = read_string(raw, cursor, limit, budget)? else {
      return Ok(Decoded::Incomplete);
    };
    budget.charge(per_item)?;
    item_li.push(item);
    cursor = next;
  }
  let value = if as_set {
    ensure_unique_by(&item_li, Vec::as_slice)?;
    SnapshotValue::Set(item_li)
  } else {
    SnapshotValue::List(item_li)
  };
  Ok(Decoded::Done(value, cursor))
}

/// Decodes one hash body, including the per-field deadlines of `HASH_2`.
fn read_hash(
  raw: &[u8],
  at: usize,
  limit: &RdbLimit,
  budget: &mut DecodeBudget,
  field_ttl: bool,
) -> Attempt<SnapshotValue> {
  let Decoded::Done((cnt, mut cursor), _) = element_cnt(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let mut field_li = Vec::with_capacity(cnt.min(PREALLOC_CAP));
  for _ in 0..cnt {
    let Decoded::Done(field, field_next) = read_string(raw, cursor, limit, budget)? else {
      return Ok(Decoded::Incomplete);
    };
    let Decoded::Done(value, value_next) = read_string(raw, field_next, limit, budget)? else {
      return Ok(Decoded::Incomplete);
    };
    cursor = value_next;
    let expire_at_ms = if field_ttl {
      let Some(rest) = raw.get(cursor..) else {
        return Ok(Decoded::Incomplete);
      };
      let Some((expire_at_ms, width)) = read_le_u64(rest) else {
        return Ok(Decoded::Incomplete);
      };
      cursor += width;
      // Valkey writes -1 for a persistent field; every smaller negative value
      // is out of range and would be read as an enormous absolute deadline.
      if expire_at_ms == EXPIRY_NONE {
        None
      } else if expire_at_ms > i64::MAX as u64 {
        return Err(Error::Corrupt);
      } else {
        Some(expire_at_ms)
      }
    } else {
      None
    };
    budget.charge(size_of::<HashField>() + size_of::<usize>())?;
    field_li.push(HashField {
      field,
      value,
      expire_at_ms,
    });
  }
  ensure_unique_by(&field_li, |entry| &entry.field)?;
  Ok(Decoded::Done(SnapshotValue::Hash(field_li), cursor))
}

/// Decodes one binary-double sorted set body.
fn read_zset(
  raw: &[u8],
  at: usize,
  limit: &RdbLimit,
  budget: &mut DecodeBudget,
) -> Attempt<SnapshotValue> {
  let Decoded::Done((cnt, mut cursor), _) = element_cnt(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let mut item_li = Vec::with_capacity(cnt.min(PREALLOC_CAP));
  for _ in 0..cnt {
    let Decoded::Done(member, member_next) = read_string(raw, cursor, limit, budget)? else {
      return Ok(Decoded::Incomplete);
    };
    let Some(rest) = raw.get(member_next..) else {
      return Ok(Decoded::Incomplete);
    };
    let Some((score, width)) = read_le_u64(rest) else {
      return Ok(Decoded::Incomplete);
    };
    let score = f64::from_bits(score);
    if score.is_nan() {
      return Err(Error::Corrupt);
    }
    cursor = member_next + width;
    budget.charge(size_of::<ZSetItem>() + size_of::<usize>())?;
    item_li.push(ZSetItem { member, score });
  }
  ensure_unique_by(&item_li, |entry| &entry.member)?;
  Ok(Decoded::Done(SnapshotValue::ZSet(item_li), cursor))
}

/// Decodes one Valkey 9.2 `RDB_TYPE_PATH_HASH` body, rejecting empty or duplicate paths/fields.
fn read_path_hash(
  raw: &[u8],
  at: usize,
  limit: &RdbLimit,
  budget: &mut DecodeBudget,
) -> Attempt<SnapshotValue> {
  let Decoded::Done((path_cnt, mut cursor), _) = element_cnt(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  if path_cnt == 0 {
    return Err(Error::Corrupt);
  }
  let mut path_li = Vec::with_capacity(path_cnt.min(PREALLOC_CAP));
  for _ in 0..path_cnt {
    let Decoded::Done(path, path_next) = read_string(raw, cursor, limit, budget)? else {
      return Ok(Decoded::Incomplete);
    };
    let Decoded::Done((field_cnt, field_next), _) = element_cnt(raw, path_next, limit)? else {
      return Ok(Decoded::Incomplete);
    };
    if field_cnt == 0 {
      return Err(Error::Corrupt);
    }
    cursor = field_next;
    let mut field_li = Vec::with_capacity(field_cnt.min(PREALLOC_CAP));
    for _ in 0..field_cnt {
      let Decoded::Done(field, f_next) = read_string(raw, cursor, limit, budget)? else {
        return Ok(Decoded::Incomplete);
      };
      let Decoded::Done(value, v_next) = read_string(raw, f_next, limit, budget)? else {
        return Ok(Decoded::Incomplete);
      };
      cursor = v_next;
      budget.charge(size_of::<(Vec<u8>, Vec<u8>)>() + size_of::<usize>())?;
      field_li.push((field, value));
    }
    ensure_unique_by(&field_li, |(field, _)| field)?;
    budget.charge(size_of::<PathHashPath>() + size_of::<usize>())?;
    path_li.push(PathHashPath { path, field_li });
  }
  ensure_unique_by(&path_li, |entry| &entry.path)?;
  Ok(Decoded::Done(SnapshotValue::PathHash(path_li), cursor))
}

struct StreamGroupBudget {
  pending_rem: u64,
  consumer_rem: u64,
  pel_rem: u64,
  group_pel_rem: usize,
}

impl StreamGroupBudget {
  const fn new(element_cnt: u64) -> Self {
    Self {
      pending_rem: element_cnt,
      consumer_rem: element_cnt,
      pel_rem: element_cnt,
      group_pel_rem: 0,
    }
  }

  fn begin_group(&mut self, pending_cnt: usize) -> Result<()> {
    let n = u64::try_from(pending_cnt).map_err(|_| Error::Corrupt)?;
    self.pending_rem = self.pending_rem.checked_sub(n).ok_or(Error::Corrupt)?;
    self.group_pel_rem = pending_cnt;
    Ok(())
  }

  fn take_consumers(&mut self, count: usize) -> Result<()> {
    let n = u64::try_from(count).map_err(|_| Error::Corrupt)?;
    self.consumer_rem = self.consumer_rem.checked_sub(n).ok_or(Error::Corrupt)?;
    Ok(())
  }

  fn take_pel_ids(&mut self, count: usize) -> Result<()> {
    let n = u64::try_from(count).map_err(|_| Error::Corrupt)?;
    self.pel_rem = self.pel_rem.checked_sub(n).ok_or(Error::Corrupt)?;
    self.group_pel_rem = self
      .group_pel_rem
      .checked_sub(count)
      .ok_or(Error::Corrupt)?;
    Ok(())
  }
}

/// Decodes one stream body and validates listpacks, counts, uniqueness, and PEL bijection.
fn read_stream(
  raw: &[u8],
  at: usize,
  limit: &RdbLimit,
  budget: &mut DecodeBudget,
  active_time: bool,
) -> Attempt<SnapshotValue> {
  let Decoded::Done((listpack_cnt, mut cursor), _) = element_cnt(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let mut listpack_li = Vec::with_capacity(listpack_cnt.min(PREALLOC_CAP));
  let mut total_live = 0_u64;
  for _ in 0..listpack_cnt {
    let Decoded::Done(id, id_next) = read_string_cow(raw, cursor, limit, budget)? else {
      return Ok(Decoded::Incomplete);
    };
    let lp_id: [u8; 16] = id.as_ref().try_into().map_err(|_| Error::Corrupt)?;
    let Decoded::Done(body, body_next) = read_string(raw, id_next, limit, budget)? else {
      return Ok(Decoded::Incomplete);
    };
    if body.is_empty() {
      return Err(Error::Corrupt);
    }
    let entries = decode_stream_listpack_with_limit(&lp_id, &body, limit.decompressed_bytes)?;
    total_live = total_live
      .checked_add(u64::try_from(entries.len()).map_err(|_| Error::Corrupt)?)
      .ok_or(Error::Corrupt)?;
    if total_live > limit.element_cnt {
      return Err(Error::Corrupt);
    }
    cursor = body_next;
    budget.charge(size_of::<StreamListpack>() + size_of::<usize>())?;
    listpack_li.push(StreamListpack { id: lp_id, body });
  }
  ensure_unique_by(&listpack_li, |entry| &entry.id)?;
  let Decoded::Done((length, length_next), _) = element_cnt(raw, cursor, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let length = u64::try_from(length).map_err(|_| Error::Corrupt)?;
  if length != total_live || (length > 0 && listpack_li.is_empty()) {
    return Err(Error::Corrupt);
  }
  cursor = length_next;
  let Decoded::Done((last_id, first_id, max_deleted_id, id_next), _) =
    read_stream_id_triple(raw, cursor)?
  else {
    return Ok(Decoded::Incomplete);
  };
  cursor = id_next;
  let Decoded::Done((entries_added, added_next), _) = plain_len(raw, cursor)? else {
    return Ok(Decoded::Incomplete);
  };
  cursor = added_next;
  let Decoded::Done((group_cnt, group_next), _) = element_cnt(raw, cursor, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  cursor = group_next;
  let mut group_li = Vec::with_capacity(group_cnt.min(PREALLOC_CAP));
  let mut stream_budget = StreamGroupBudget::new(limit.element_cnt);
  for _ in 0..group_cnt {
    budget.charge(size_of::<StreamGroup>() + size_of::<usize>())?;
    let Decoded::Done((group, group_end), _) =
      read_stream_group(raw, cursor, limit, budget, &mut stream_budget, active_time)?
    else {
      return Ok(Decoded::Incomplete);
    };
    group_li.push(group);
    cursor = group_end;
  }
  ensure_unique_by(&group_li, |entry| &entry.name)?;
  Ok(Decoded::Done(
    SnapshotValue::Stream(Box::new(StreamRecord {
      listpack_li,
      length,
      last_id,
      first_id,
      max_deleted_id,
      entries_added,
      group_li,
    })),
    cursor,
  ))
}

/// Reads the three stream identifiers that follow the live entry count.
fn read_stream_id_triple(raw: &[u8], at: usize) -> Attempt<(StreamId, StreamId, StreamId, usize)> {
  let Decoded::Done((last_id, last_next), _) = read_stream_id(raw, at)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((first_id, first_next), _) = read_stream_id(raw, last_next)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((max_deleted_id, deleted_next), _) = read_stream_id(raw, first_next)? else {
    return Ok(Decoded::Incomplete);
  };
  Ok(Decoded::Done(
    (last_id, first_id, max_deleted_id, deleted_next),
    deleted_next,
  ))
}

/// Reads one 128-bit stream identifier stored as two plain lengths.
fn read_stream_id(raw: &[u8], at: usize) -> Attempt<(StreamId, usize)> {
  let Decoded::Done((ms, ms_next), _) = plain_len(raw, at)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((seq, seq_next), _) = plain_len(raw, ms_next)? else {
    return Ok(Decoded::Incomplete);
  };
  Ok(Decoded::Done((StreamId::new(ms, seq), seq_next), seq_next))
}

/// Decodes one consumer group with its pending list, consumers, and PEL bijection.
fn read_stream_group(
  raw: &[u8],
  at: usize,
  limit: &RdbLimit,
  budget: &mut DecodeBudget,
  stream_budget: &mut StreamGroupBudget,
  active_time: bool,
) -> Attempt<(StreamGroup, usize)> {
  let Decoded::Done(name, mut cursor) = read_string(raw, at, limit, budget)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((last_id, last_next), _) = read_stream_id(raw, cursor)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((entries_read, read_next), _) = plain_len(raw, last_next)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((pending_cnt, pending_next), _) = element_cnt(raw, read_next, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  stream_budget.begin_group(pending_cnt)?;
  cursor = pending_next;
  let mut pending_li = Vec::with_capacity(pending_cnt.min(PREALLOC_CAP));
  let mut pel_owners = BTreeMap::new();
  for _ in 0..pending_cnt {
    let Some(raw_id) = slice_at(raw, cursor, 16) else {
      return Ok(Decoded::Incomplete);
    };
    let Some(rest) = raw.get(cursor + 16..) else {
      return Ok(Decoded::Incomplete);
    };
    let Some((delivery_time_ms, width)) = read_le_u64(rest) else {
      return Ok(Decoded::Incomplete);
    };
    cursor += 16 + width;
    let Decoded::Done((delivery_count, count_next), _) = plain_len(raw, cursor)? else {
      return Ok(Decoded::Incomplete);
    };
    cursor = count_next;
    let id = stream_id_of(raw_id)?;
    budget.charge(size_of::<StreamPending>() + size_of::<StreamId>())?;
    if pel_owners.insert(id, false).is_some() {
      return Err(Error::Corrupt);
    }
    pending_li.push(StreamPending {
      id,
      delivery_time_ms,
      delivery_count,
    });
  }
  let Decoded::Done((consumer_cnt, consumer_next), _) = element_cnt(raw, cursor, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  stream_budget.take_consumers(consumer_cnt)?;
  cursor = consumer_next;
  let mut consumer_li = Vec::with_capacity(consumer_cnt.min(PREALLOC_CAP));
  for _ in 0..consumer_cnt {
    let Decoded::Done((consumer, consumer_end), _) =
      read_stream_consumer(raw, cursor, limit, budget, stream_budget, active_time)?
    else {
      return Ok(Decoded::Incomplete);
    };
    for &id in &consumer.pel_id_li {
      let Some(assigned) = pel_owners.get_mut(&id) else {
        return Err(Error::Corrupt);
      };
      if *assigned {
        return Err(Error::Corrupt);
      }
      *assigned = true;
    }
    consumer_li.push(consumer);
    cursor = consumer_end;
  }
  ensure_unique_by(&consumer_li, |entry| &entry.name)?;
  if pel_owners.values().any(|&owned| !owned) {
    return Err(Error::Corrupt);
  }
  Ok(Decoded::Done(
    (
      StreamGroup {
        name,
        last_id,
        entries_read,
        pending_li,
        consumer_li,
      },
      cursor,
    ),
    cursor,
  ))
}

/// Decodes one stream consumer with its pending identifier list.
fn read_stream_consumer(
  raw: &[u8],
  at: usize,
  limit: &RdbLimit,
  budget: &mut DecodeBudget,
  stream_budget: &mut StreamGroupBudget,
  active_time: bool,
) -> Attempt<(StreamConsumer, usize)> {
  let Decoded::Done(name, mut cursor) = read_string(raw, at, limit, budget)? else {
    return Ok(Decoded::Incomplete);
  };
  let Some(rest) = raw.get(cursor..) else {
    return Ok(Decoded::Incomplete);
  };
  let Some((seen_time_ms, width)) = read_le_u64(rest) else {
    return Ok(Decoded::Incomplete);
  };
  cursor += width;
  let active_time_ms = if active_time {
    let Some(rest) = raw.get(cursor..) else {
      return Ok(Decoded::Incomplete);
    };
    let Some((active_time_ms, width)) = read_le_u64(rest) else {
      return Ok(Decoded::Incomplete);
    };
    cursor += width;
    active_time_ms
  } else {
    0
  };
  budget.charge(size_of::<StreamConsumer>() + size_of::<usize>())?;
  let Decoded::Done((pel_cnt, pel_next), _) = element_cnt(raw, cursor, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  stream_budget.take_pel_ids(pel_cnt)?;
  cursor = pel_next;
  let mut pel_id_li = Vec::with_capacity(pel_cnt.min(PREALLOC_CAP));
  for _ in 0..pel_cnt {
    let Some(raw_id) = slice_at(raw, cursor, 16) else {
      return Ok(Decoded::Incomplete);
    };
    cursor += 16;
    budget.charge(size_of::<StreamId>())?;
    pel_id_li.push(stream_id_of(raw_id)?);
  }
  Ok(Decoded::Done(
    (
      StreamConsumer {
        name,
        seen_time_ms,
        active_time_ms,
        pel_id_li,
      },
      cursor,
    ),
    cursor,
  ))
}

/// Decodes one 16-byte big-endian stream identifier.
fn stream_id_of(raw: &[u8]) -> Result<StreamId> {
  StreamId::from_wire(raw)
}
