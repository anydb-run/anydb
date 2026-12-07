//! Container body decoding of the RDB v10/v11 reader.
//!
//! The parser in [`super::decode`] commits one top-level item at a time; this
//! module decodes the container body of one key record, rejecting every length,
//! element count or stream identifier that does not fit the configured bound.

use crate::{
  error::{Error, Result},
  rdb::{
    decode::{
      Attempt, Decoded, PREALLOC_CAP, RdbLimit, element_cnt, plain_len, read_string, slice_at,
    },
    model::{
      HashField, SnapshotValue, StreamConsumer, StreamGroup, StreamId, StreamListpack,
      StreamPending, StreamRecord, ZSetItem,
    },
    write::{
      EXPIRY_NONE, RDB_TYPE_HASH, RDB_TYPE_HASH_2, RDB_TYPE_LIST, RDB_TYPE_SET,
      RDB_TYPE_STREAM_LISTPACKS_2, RDB_TYPE_STREAM_LISTPACKS_3, RDB_TYPE_STRING, RDB_TYPE_ZSET_2,
    },
  },
};

/// Decodes the body of one key record.
pub(super) fn read_body(
  raw: &[u8],
  at: usize,
  value_type: u8,
  limit: &RdbLimit,
) -> Attempt<SnapshotValue> {
  match value_type {
    RDB_TYPE_STRING => match read_string(raw, at, limit)? {
      Decoded::Done(value, next) => Ok(Decoded::Done(SnapshotValue::String(value), next)),
      Decoded::Incomplete => Ok(Decoded::Incomplete),
    },
    RDB_TYPE_LIST => read_string_list(raw, at, limit, false),
    RDB_TYPE_SET => read_string_list(raw, at, limit, true),
    RDB_TYPE_HASH => read_hash(raw, at, limit, false),
    RDB_TYPE_HASH_2 => read_hash(raw, at, limit, true),
    RDB_TYPE_ZSET_2 => read_zset(raw, at, limit),
    RDB_TYPE_STREAM_LISTPACKS_2 => read_stream(raw, at, limit, false),
    RDB_TYPE_STREAM_LISTPACKS_3 => read_stream(raw, at, limit, true),
    _ => Err(Error::Corrupt),
  }
}

/// Decodes one list or set body.
fn read_string_list(
  raw: &[u8],
  at: usize,
  limit: &RdbLimit,
  as_set: bool,
) -> Attempt<SnapshotValue> {
  let Decoded::Done((cnt, mut cursor), _) = element_cnt(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let mut item_li = Vec::with_capacity(cnt.min(PREALLOC_CAP));
  for _ in 0..cnt {
    let Decoded::Done(item, next) = read_string(raw, cursor, limit)? else {
      return Ok(Decoded::Incomplete);
    };
    item_li.push(item);
    cursor = next;
  }
  let value = if as_set {
    SnapshotValue::Set(item_li)
  } else {
    SnapshotValue::List(item_li)
  };
  Ok(Decoded::Done(value, cursor))
}

/// Decodes one hash body, including the per-field deadlines of `HASH_2`.
fn read_hash(raw: &[u8], at: usize, limit: &RdbLimit, field_ttl: bool) -> Attempt<SnapshotValue> {
  let Decoded::Done((cnt, mut cursor), _) = element_cnt(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let mut field_li = Vec::with_capacity(cnt.min(PREALLOC_CAP));
  for _ in 0..cnt {
    let Decoded::Done(field, field_next) = read_string(raw, cursor, limit)? else {
      return Ok(Decoded::Incomplete);
    };
    let Decoded::Done(value, value_next) = read_string(raw, field_next, limit)? else {
      return Ok(Decoded::Incomplete);
    };
    cursor = value_next;
    let expire_at_ms = if field_ttl {
      let Some(bytes) = slice_at(raw, cursor, 8) else {
        return Ok(Decoded::Incomplete);
      };
      let expire_at_ms = u64::from_le_bytes(bytes.try_into().map_err(|_| Error::Corrupt)?);
      cursor += 8;
      // Valkey writes -1 for a persistent field.
      (expire_at_ms != EXPIRY_NONE).then_some(expire_at_ms)
    } else {
      None
    };
    field_li.push(HashField {
      field,
      value,
      expire_at_ms,
    });
  }
  Ok(Decoded::Done(SnapshotValue::Hash(field_li), cursor))
}

/// Decodes one binary-double sorted set body.
fn read_zset(raw: &[u8], at: usize, limit: &RdbLimit) -> Attempt<SnapshotValue> {
  let Decoded::Done((cnt, mut cursor), _) = element_cnt(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let mut item_li = Vec::with_capacity(cnt.min(PREALLOC_CAP));
  for _ in 0..cnt {
    let Decoded::Done(member, member_next) = read_string(raw, cursor, limit)? else {
      return Ok(Decoded::Incomplete);
    };
    let Some(bytes) = slice_at(raw, member_next, 8) else {
      return Ok(Decoded::Incomplete);
    };
    let score = f64::from_le_bytes(bytes.try_into().map_err(|_| Error::Corrupt)?);
    cursor = member_next + 8;
    item_li.push(ZSetItem { member, score });
  }
  Ok(Decoded::Done(SnapshotValue::ZSet(item_li), cursor))
}

/// Decodes one stream body and its consumer groups.
fn read_stream(
  raw: &[u8],
  at: usize,
  limit: &RdbLimit,
  active_time: bool,
) -> Attempt<SnapshotValue> {
  let Decoded::Done((listpack_cnt, mut cursor), _) = element_cnt(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let mut listpack_li = Vec::with_capacity(listpack_cnt.min(PREALLOC_CAP));
  for _ in 0..listpack_cnt {
    let Decoded::Done(id, id_next) = read_string(raw, cursor, limit)? else {
      return Ok(Decoded::Incomplete);
    };
    if id.len() != 16 {
      return Err(Error::Corrupt);
    }
    let Decoded::Done(body, body_next) = read_string(raw, id_next, limit)? else {
      return Ok(Decoded::Incomplete);
    };
    cursor = body_next;
    listpack_li.push(StreamListpack {
      id: id.try_into().map_err(|_| Error::Corrupt)?,
      body,
    });
  }
  let Decoded::Done((length, length_next), _) = plain_len(raw, cursor)? else {
    return Ok(Decoded::Incomplete);
  };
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
  for _ in 0..group_cnt {
    let Decoded::Done((group, group_end), _) = read_stream_group(raw, cursor, limit, active_time)?
    else {
      return Ok(Decoded::Incomplete);
    };
    group_li.push(group);
    cursor = group_end;
  }
  Ok(Decoded::Done(
    SnapshotValue::Stream(StreamRecord {
      listpack_li,
      length,
      last_id,
      first_id,
      max_deleted_id,
      entries_added,
      group_li,
    }),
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

/// Decodes one consumer group with its pending list and consumers.
fn read_stream_group(
  raw: &[u8],
  at: usize,
  limit: &RdbLimit,
  active_time: bool,
) -> Attempt<(StreamGroup, usize)> {
  let Decoded::Done(name, mut cursor) = read_string(raw, at, limit)? else {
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
  cursor = pending_next;
  let mut pending_li = Vec::with_capacity(pending_cnt.min(PREALLOC_CAP));
  for _ in 0..pending_cnt {
    let Some(raw_id) = slice_at(raw, cursor, 16) else {
      return Ok(Decoded::Incomplete);
    };
    let Some(time) = slice_at(raw, cursor + 16, 8) else {
      return Ok(Decoded::Incomplete);
    };
    let delivery_time_ms = u64::from_le_bytes(time.try_into().map_err(|_| Error::Corrupt)?);
    cursor += 24;
    let Decoded::Done((delivery_count, count_next), _) = plain_len(raw, cursor)? else {
      return Ok(Decoded::Incomplete);
    };
    cursor = count_next;
    pending_li.push(StreamPending {
      id: stream_id_of(raw_id)?,
      delivery_time_ms,
      delivery_count,
    });
  }
  let Decoded::Done((consumer_cnt, consumer_next), _) = element_cnt(raw, cursor, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  cursor = consumer_next;
  let mut consumer_li = Vec::with_capacity(consumer_cnt.min(PREALLOC_CAP));
  for _ in 0..consumer_cnt {
    let Decoded::Done((consumer, consumer_end), _) =
      read_stream_consumer(raw, cursor, limit, active_time)?
    else {
      return Ok(Decoded::Incomplete);
    };
    consumer_li.push(consumer);
    cursor = consumer_end;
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
  active_time: bool,
) -> Attempt<(StreamConsumer, usize)> {
  let Decoded::Done(name, mut cursor) = read_string(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let Some(seen) = slice_at(raw, cursor, 8) else {
    return Ok(Decoded::Incomplete);
  };
  let seen_time_ms = u64::from_le_bytes(seen.try_into().map_err(|_| Error::Corrupt)?);
  cursor += 8;
  let active_time_ms = if active_time {
    let Some(active) = slice_at(raw, cursor, 8) else {
      return Ok(Decoded::Incomplete);
    };
    cursor += 8;
    u64::from_le_bytes(active.try_into().map_err(|_| Error::Corrupt)?)
  } else {
    0
  };
  let Decoded::Done((pel_cnt, pel_next), _) = element_cnt(raw, cursor, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  cursor = pel_next;
  let mut pel_id_li = Vec::with_capacity(pel_cnt.min(PREALLOC_CAP));
  for _ in 0..pel_cnt {
    let Some(raw_id) = slice_at(raw, cursor, 16) else {
      return Ok(Decoded::Incomplete);
    };
    cursor += 16;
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
  let ms = u64::from_be_bytes(raw[..8].try_into().map_err(|_| Error::Corrupt)?);
  let seq = u64::from_be_bytes(raw[8..].try_into().map_err(|_| Error::Corrupt)?);
  Ok(StreamId::new(ms, seq))
}
