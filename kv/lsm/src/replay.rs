//! Cursor-based and paginated sequence-continuous WAL replay without unbounded listing.

use anydb_kv_format::{FormatErr, WAL_OP_DELETE, WAL_OP_PUT, WalOp, decode_wal_stream};
use anydb_spi_obj::{ListCursor, ListPageReq, ObjErr, ObjKey, ObjStore};

use crate::{
  error::{LsmErr, LsmResult},
  keys::{
    WAL_LIST_PAGE_SIZE, map_obj_err, parse_wal_seq, wal_key, wal_key_str, wal_prefix, wal_tail_key,
  },
  memtable::ArenaMemTable,
};

pub(crate) type MemTable = ArenaMemTable;

pub(crate) struct ReplayOut {
  pub(crate) active: MemTable,
  pub(crate) active_byte: usize,
  pub(crate) last_seq: u64,
}

pub(crate) fn apply_wal_to_mem(
  mem: &mut MemTable,
  byte_acc: &mut usize,
  op_li: &[WalOp],
) -> LsmResult<()> {
  for op in op_li {
    if op.kind == WAL_OP_PUT {
      *byte_acc = byte_acc.saturating_add(op.key.len() + op.val.len());
      mem.try_insert(&op.key, Some(&op.val))?;
    } else if op.kind == WAL_OP_DELETE {
      *byte_acc = byte_acc.saturating_add(op.key.len());
      mem.try_insert(&op.key, None)?;
    }
  }
  Ok(())
}

fn apply_segment(
  raw: &[u8],
  allow_truncated_tail: bool,
  cursor_seq: &mut u64,
  active: &mut MemTable,
  active_byte: &mut usize,
) -> LsmResult<()> {
  let recovered = decode_wal_stream(raw)?;
  if !allow_truncated_tail && recovered.truncated_tail {
    return Err(LsmErr::Format(FormatErr::Truncated));
  }
  if !allow_truncated_tail && recovered.record_li.is_empty() {
    return Err(LsmErr::Format(FormatErr::Truncated));
  }
  for rec in recovered.record_li {
    if rec.seq != *cursor_seq {
      return Err(LsmErr::WalSequence {
        expected: *cursor_seq,
        actual: rec.seq,
      });
    }
    apply_wal_to_mem(active, active_byte, rec.op_li())?;
    *cursor_seq = cursor_seq.saturating_add(1);
  }
  Ok(())
}

async fn replay_unsealed_tail<O: ObjStore>(
  obj: &O,
  shard_id: u64,
  cursor_seq: &mut u64,
  active: &mut MemTable,
  active_byte: &mut usize,
) -> LsmResult<()> {
  let tail_key = wal_tail_key(shard_id, *cursor_seq)?;
  match obj.get(&tail_key).await {
    Ok(obj_data) => apply_segment(&obj_data.data, true, cursor_seq, active, active_byte),
    Err(ObjErr::NotFound) => Ok(()),
    Err(e) => Err(map_obj_err(e)),
  }
}

async fn replay_straddling_prefix<O: ObjStore>(
  obj: &O,
  shard_id: u64,
  wal_flushed_seq: u64,
  cursor_seq: &mut u64,
  active: &mut MemTable,
  active_byte: &mut usize,
) -> LsmResult<()> {
  if wal_flushed_seq == 0 {
    return Ok(());
  }
  let prefix = wal_prefix(shard_id);
  let mut start_after = None;
  let mut candidate: Option<(u64, ObjKey)> = None;
  'scan: loop {
    let req = ListPageReq {
      prefix: prefix.clone().into_boxed_str(),
      start_after,
      limit: WAL_LIST_PAGE_SIZE,
    };
    let page = obj.list_page(&req).await.map_err(map_obj_err)?;
    for meta in page.item_li {
      let first_seq = parse_wal_seq(&prefix, meta.key.as_str())?;
      if first_seq > wal_flushed_seq {
        break 'scan;
      }
      candidate = Some((first_seq, meta.key));
    }
    if !page.truncated {
      break;
    }
    let Some(next) = page.next_cursor else {
      break;
    };
    start_after = Some(next);
  }
  let Some((seg_first_seq, key)) = candidate else {
    return Ok(());
  };
  let obj_data = match obj.get(&key).await {
    Ok(d) => d,
    Err(ObjErr::NotFound) => return Ok(()),
    Err(e) => return Err(map_obj_err(e)),
  };
  let recovered = decode_wal_stream(&obj_data.data)?;
  if recovered.truncated_tail || recovered.record_li.is_empty() {
    return Err(LsmErr::Format(FormatErr::Truncated));
  }
  let mut expected = seg_first_seq;
  for rec in recovered.record_li {
    if rec.seq != expected {
      return Err(LsmErr::WalSequence {
        expected,
        actual: rec.seq,
      });
    }
    expected = expected.saturating_add(1);
    if rec.seq < *cursor_seq {
      continue;
    }
    if rec.seq != *cursor_seq {
      return Err(LsmErr::WalSequence {
        expected: *cursor_seq,
        actual: rec.seq,
      });
    }
    apply_wal_to_mem(active, active_byte, rec.op_li())?;
    *cursor_seq = cursor_seq.saturating_add(1);
  }
  Ok(())
}

/// Replays contiguous sealed WAL segments by direct cursor lookup plus optional unsealed tail.
pub(crate) async fn replay_wal_cursor<O: ObjStore>(
  obj: &O,
  shard_id: u64,
  wal_flushed_seq: u64,
) -> LsmResult<ReplayOut> {
  let mut active = MemTable::new();
  let mut active_byte = 0_usize;
  let mut cursor_seq = wal_flushed_seq.saturating_add(1);
  let mut checked_straddle = false;

  loop {
    let key = wal_key(shard_id, cursor_seq)?;
    match obj.get(&key).await {
      Ok(obj_data) => apply_segment(
        &obj_data.data,
        false,
        &mut cursor_seq,
        &mut active,
        &mut active_byte,
      )?,
      Err(ObjErr::NotFound) => {
        if !checked_straddle && cursor_seq == wal_flushed_seq.saturating_add(1) {
          checked_straddle = true;
          replay_straddling_prefix(
            obj,
            shard_id,
            wal_flushed_seq,
            &mut cursor_seq,
            &mut active,
            &mut active_byte,
          )
          .await?;
          if cursor_seq > wal_flushed_seq.saturating_add(1) {
            continue;
          }
        }
        break;
      }
      Err(e) => return Err(map_obj_err(e)),
    }
  }
  replay_unsealed_tail(
    obj,
    shard_id,
    &mut cursor_seq,
    &mut active,
    &mut active_byte,
  )
  .await?;
  Ok(ReplayOut {
    active,
    active_byte,
    last_seq: cursor_seq.saturating_sub(1),
  })
}

/// Replays sealed WAL segments via bounded paginated listing, rejecting any sequence gap.
pub(crate) async fn replay_wal_paginated<O: ObjStore>(
  obj: &O,
  shard_id: u64,
  wal_flushed_seq: u64,
) -> LsmResult<ReplayOut> {
  let mut active = MemTable::new();
  let mut active_byte = 0_usize;
  let prefix = wal_prefix(shard_id);
  let mut cursor_seq = wal_flushed_seq.saturating_add(1);
  let mut start_after = Some(ListCursor::new(wal_key_str(shard_id, wal_flushed_seq)));
  let mut checked_straddle = false;

  loop {
    let req = ListPageReq {
      prefix: prefix.clone().into_boxed_str(),
      start_after,
      limit: WAL_LIST_PAGE_SIZE,
    };
    let page = obj.list_page(&req).await.map_err(map_obj_err)?;
    if page.item_li.is_empty() && !checked_straddle {
      checked_straddle = true;
      replay_straddling_prefix(
        obj,
        shard_id,
        wal_flushed_seq,
        &mut cursor_seq,
        &mut active,
        &mut active_byte,
      )
      .await?;
    }
    for meta in page.item_li {
      let seg_first_seq = parse_wal_seq(&prefix, meta.key.as_str())?;
      if seg_first_seq != cursor_seq && !checked_straddle {
        checked_straddle = true;
        replay_straddling_prefix(
          obj,
          shard_id,
          wal_flushed_seq,
          &mut cursor_seq,
          &mut active,
          &mut active_byte,
        )
        .await?;
      }
      if seg_first_seq != cursor_seq {
        return Err(LsmErr::WalSequence {
          expected: cursor_seq,
          actual: seg_first_seq,
        });
      }
      let obj_data = obj.get(&meta.key).await.map_err(map_obj_err)?;
      apply_segment(
        &obj_data.data,
        false,
        &mut cursor_seq,
        &mut active,
        &mut active_byte,
      )?;
    }
    if !page.truncated {
      break;
    }
    let Some(next) = page.next_cursor else {
      break;
    };
    start_after = Some(next);
  }
  replay_unsealed_tail(
    obj,
    shard_id,
    &mut cursor_seq,
    &mut active,
    &mut active_byte,
  )
  .await?;
  Ok(ReplayOut {
    active,
    active_byte,
    last_seq: cursor_seq.saturating_sub(1),
  })
}
