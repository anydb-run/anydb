//! Sequence-continuous WAL replay via bounded cursor pagination.

use anydb_kv_format::{
  FilterKeyDomain, FormatErr, WAL_OP_DELETE, WAL_OP_PUT, WalOp, decode_wal_stream,
};
use anydb_spi_obj::{ListCursor, ListPageReq, ObjData, ObjErr, ObjKey, ObjStore};
use arena_btree::{ArenaBTree, ArenaErr, ArenaRangeIter};
use hio_exec::join_wave;

use crate::{
  error::{LsmErr, LsmResult},
  keys::{
    DomainKeyCmp, WAL_LIST_PAGE_SIZE, checked_list_page, map_obj_err, parse_wal_seq, wal_key,
    wal_key_str, wal_prefix,
  },
};

/// Ordered in-memory table holding every unflushed shard write.
pub(crate) type MemTable = ArenaBTree<DomainKeyCmp>;

/// Zero-copy bidirectional cursor over a [`MemTable`].
pub(crate) type MemRangeIter<'a> = ArenaRangeIter<'a, DomainKeyCmp>;

/// Creates an empty arena-backed MemTable ordered according to `domain`.
pub(crate) fn new_memtable(domain: FilterKeyDomain) -> MemTable {
  ArenaBTree::with_cmp(DomainKeyCmp::new(domain))
}

/// Maps arena B+tree entry limit failures into configuration errors.
fn map_arena_err(err: ArenaErr) -> LsmErr {
  LsmErr::InvalidCfg(match err {
    ArenaErr::OffsetOverflow => Box::from("memtable arena offset exceeds u32 capacity"),
    ArenaErr::SliceTooLarge => Box::from("memtable slice length exceeds arena entry limit"),
  })
}

pub(crate) struct ReplayOut {
  pub(crate) active: MemTable,
  pub(crate) active_byte: usize,
  pub(crate) last_seq: u64,
  pub(crate) wal_spans: Vec<(u64, u64)>,
}

pub(crate) fn apply_wal_to_mem(
  mem: &mut MemTable,
  byte_acc: &mut usize,
  op_li: &[WalOp],
) -> LsmResult<()> {
  for op in op_li {
    if op.kind == WAL_OP_PUT {
      *byte_acc = byte_acc.saturating_add(op.key.len() + op.val.len());
      mem
        .try_insert(&op.key, Some(&op.val))
        .map_err(map_arena_err)?;
    } else if op.kind == WAL_OP_DELETE {
      *byte_acc = byte_acc.saturating_add(op.key.len());
      mem.try_insert(&op.key, None).map_err(map_arena_err)?;
    }
  }
  Ok(())
}

fn apply_segment(
  raw: &[u8],
  cursor_seq: &mut u64,
  active: &mut MemTable,
  active_byte: &mut usize,
) -> LsmResult<u64> {
  let recovered = decode_wal_stream(raw)?;
  if recovered.truncated_tail || recovered.record_li.is_empty() {
    return Err(LsmErr::Format(FormatErr::Truncated));
  }
  let mut last_seq = 0_u64;
  for rec in recovered.record_li {
    if rec.seq != *cursor_seq {
      return Err(LsmErr::WalSequence {
        expected: *cursor_seq,
        actual: rec.seq,
      });
    }
    apply_wal_to_mem(active, active_byte, rec.op_li())?;
    last_seq = rec.seq;
    *cursor_seq = cursor_seq.saturating_add(1);
  }
  Ok(last_seq)
}

fn apply_straddling_segment(
  raw: &[u8],
  seg_first_seq: u64,
  cursor_seq: &mut u64,
  active: &mut MemTable,
  active_byte: &mut usize,
) -> LsmResult<u64> {
  let recovered = decode_wal_stream(raw)?;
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
  Ok(expected.saturating_sub(1))
}

// Check a single continuity boundary, not each entry returned by the listing.
async fn verify_absent<O: ObjStore>(obj: &O, shard_id: u64, first_seq: u64) -> LsmResult<()> {
  match obj.head(&wal_key(shard_id, first_seq)?).await {
    Err(ObjErr::NotFound) => Ok(()),
    Err(err) => Err(map_obj_err(err)),
    Ok(_) => Err(LsmErr::Format(FormatErr::InvalidBlock(
      format!("sealed WAL listing omitted sequence {first_seq}").into(),
    ))),
  }
}

// After truncation the next surviving segment need not begin at sequence 1
// or at the end of an older retained segment. Confirm the whole suffix once.
async fn verify_truncated<O: ObjStore>(
  obj: &O,
  prefix: &str,
  start_after: Option<&ListCursor>,
) -> LsmResult<()> {
  if !obj
    .prefix_empty(prefix, start_after)
    .await
    .map_err(map_obj_err)?
  {
    return Err(LsmErr::Format(FormatErr::InvalidBlock(
      "sealed WAL listing omitted a retained segment".into(),
    )));
  }
  Ok(())
}

async fn check_short_straddle_tail<O: ObjStore>(
  obj: &O,
  shard_id: u64,
  prefix: &str,
  low_watermark_seq: u64,
  key_str: &str,
  next_seq: u64,
) -> LsmResult<()> {
  if low_watermark_seq > 1 {
    let cursor = ListCursor::new(key_str);
    return verify_truncated(obj, prefix, Some(&cursor)).await;
  }
  verify_absent(obj, shard_id, next_seq).await
}

struct StraddleDirectCtx<'a> {
  shard_id: u64,
  prefix: &'a str,
  replay_start: u64,
  wal_flushed_seq: u64,
  low_watermark_seq: u64,
  cursor_seq: &'a mut u64,
  active: &'a mut MemTable,
  active_byte: &'a mut usize,
  wal_spans: &'a mut Vec<(u64, u64)>,
}

async fn resolve_straddle_direct<O: ObjStore>(
  obj: &O,
  ctx: StraddleDirectCtx<'_>,
) -> LsmResult<()> {
  let StraddleDirectCtx {
    shard_id,
    prefix,
    replay_start,
    wal_flushed_seq,
    low_watermark_seq,
    cursor_seq,
    active,
    active_byte,
    wal_spans,
  } = ctx;
  let key = wal_key(shard_id, replay_start)?;
  let obj_data = match obj.get(&key).await {
    Ok(data) => data,
    Err(ObjErr::NotFound) => {
      return Err(LsmErr::Format(FormatErr::InvalidBlock(
        format!("missing straddling WAL segment {replay_start}").into(),
      )));
    }
    Err(err) => return Err(map_obj_err(err)),
  };
  let seg_last = apply_straddling_segment(
    &obj_data.data,
    replay_start,
    cursor_seq,
    active,
    active_byte,
  )?;
  wal_spans.push((replay_start, seg_last));
  if seg_last < wal_flushed_seq {
    check_short_straddle_tail(
      obj,
      shard_id,
      prefix,
      low_watermark_seq,
      key.as_str(),
      seg_last.saturating_add(1),
    )
    .await?;
  }
  Ok(())
}

/// Maximum number of sealed WAL segments fetched concurrently per replay page.
const WAL_FETCH_WINDOW: usize = 16;

async fn fetch_wal_segment<O: ObjStore>(
  obj: &O,
  key: &ObjKey,
  seg_first_seq: u64,
) -> LsmResult<ObjData> {
  match obj.get(key).await {
    Ok(data) => Ok(data),
    Err(ObjErr::NotFound) => Err(LsmErr::Format(FormatErr::InvalidBlock(
      format!("listed WAL segment {seg_first_seq} disappeared during replay").into(),
    ))),
    Err(err) => Err(map_obj_err(err)),
  }
}

/// Replays sealed WAL segments directly from the manifest recovery start, rejecting any gap.
pub(crate) async fn replay_wal<O: ObjStore>(
  obj: &O,
  shard_id: u64,
  wal_flushed_seq: u64,
  wal_replay_start_seq: u64,
  low_watermark_seq: u64,
  domain: FilterKeyDomain,
) -> LsmResult<ReplayOut> {
  let mut active = new_memtable(domain);
  let mut active_byte = 0_usize;
  let mut wal_spans = Vec::new();
  let prefix = wal_prefix(shard_id);
  let mut cursor_seq = wal_flushed_seq.saturating_add(1);
  let replay_start = wal_replay_start_seq.max(1).min(cursor_seq);
  let mut start_after = replay_start
    .checked_sub(1)
    .filter(|&seq| seq > 0)
    .map(|seq| ListCursor::new(wal_key_str(shard_id, seq)));
  let initial_cursor = start_after.clone();
  let mut pending_straddle = replay_start < cursor_seq;
  let mut saw_listed_seg = false;

  loop {
    let req = ListPageReq {
      prefix: prefix.clone().into_boxed_str(),
      start_after,
      limit: WAL_LIST_PAGE_SIZE,
    };
    let page = checked_list_page(obj, &req).await?;
    let mut items = page.item_li.into_iter();
    if pending_straddle && let Some(meta) = items.next() {
      saw_listed_seg = true;
      pending_straddle = false;
      let seg_first_seq = parse_wal_seq(&prefix, meta.key.as_str())?;
      if seg_first_seq == replay_start {
        let obj_data = fetch_wal_segment(obj, &meta.key, seg_first_seq).await?;
        let seg_last = apply_straddling_segment(
          &obj_data.data,
          replay_start,
          &mut cursor_seq,
          &mut active,
          &mut active_byte,
        )?;
        wal_spans.push((replay_start, seg_last));
        if seg_last < wal_flushed_seq {
          check_short_straddle_tail(
            obj,
            shard_id,
            &prefix,
            low_watermark_seq,
            meta.key.as_str(),
            seg_last.saturating_add(1),
          )
          .await?;
        }
      } else {
        resolve_straddle_direct(
          obj,
          StraddleDirectCtx {
            shard_id,
            prefix: &prefix,
            replay_start,
            wal_flushed_seq,
            low_watermark_seq,
            cursor_seq: &mut cursor_seq,
            active: &mut active,
            active_byte: &mut active_byte,
            wal_spans: &mut wal_spans,
          },
        )
        .await?;
        if seg_first_seq != cursor_seq {
          return Err(LsmErr::WalSequence {
            expected: cursor_seq,
            actual: seg_first_seq,
          });
        }
        let obj_data = fetch_wal_segment(obj, &meta.key, seg_first_seq).await?;
        let seg_last = apply_segment(
          &obj_data.data,
          &mut cursor_seq,
          &mut active,
          &mut active_byte,
        )?;
        wal_spans.push((seg_first_seq, seg_last));
      }
    }

    let remaining: Vec<_> = items.collect();
    if !remaining.is_empty() {
      saw_listed_seg = true;
      let first_seq = parse_wal_seq(&prefix, remaining[0].key.as_str())?;
      if first_seq != cursor_seq {
        return Err(LsmErr::WalSequence {
          expected: cursor_seq,
          actual: first_seq,
        });
      }
      // Fetch a bounded window concurrently, then apply decoded segments in ascending sequence order.
      let fetched = join_wave(
        remaining.iter().map(|meta| obj.get(&meta.key)),
        WAL_FETCH_WINDOW,
      )
      .await;
      for (meta, fetch_res) in remaining.into_iter().zip(fetched) {
        let seg_first_seq = parse_wal_seq(&prefix, meta.key.as_str())?;
        if seg_first_seq != cursor_seq {
          return Err(LsmErr::WalSequence {
            expected: cursor_seq,
            actual: seg_first_seq,
          });
        }
        let obj_data = match fetch_res {
          Ok(data) => data,
          Err(ObjErr::NotFound) => {
            return Err(LsmErr::Format(FormatErr::InvalidBlock(
              format!("listed WAL segment {seg_first_seq} disappeared during replay").into(),
            )));
          }
          Err(err) => return Err(map_obj_err(err)),
        };
        let seg_last = apply_segment(
          &obj_data.data,
          &mut cursor_seq,
          &mut active,
          &mut active_byte,
        )?;
        wal_spans.push((seg_first_seq, seg_last));
      }
    }
    match page.next_cursor {
      Some(next) => start_after = Some(next),
      None => break,
    }
  }
  if pending_straddle {
    resolve_straddle_direct(
      obj,
      StraddleDirectCtx {
        shard_id,
        prefix: &prefix,
        replay_start,
        wal_flushed_seq,
        low_watermark_seq,
        cursor_seq: &mut cursor_seq,
        active: &mut active,
        active_byte: &mut active_byte,
        wal_spans: &mut wal_spans,
      },
    )
    .await?;
  }
  // A missing last page looks contiguous. Do not open for writes if the
  // first supposedly absent sealed segment still exists at its canonical key.
  if !saw_listed_seg && low_watermark_seq > 1 && replay_start == wal_flushed_seq.saturating_add(1) {
    verify_truncated(obj, &prefix, initial_cursor.as_ref()).await?;
  } else {
    verify_absent(obj, shard_id, cursor_seq).await?;
  }
  Ok(ReplayOut {
    active,
    active_byte,
    last_seq: cursor_seq.saturating_sub(1),
    wal_spans,
  })
}
