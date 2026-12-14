//! Chunk row access of chunked lists.
//!
//! Every helper here touches one boundary chunk or one explicit chunk sequence,
//! so a head or tail mutation stays O(1) in the number of stored chunks.

use std::collections::VecDeque;

use anydb_kv::{KvClient, MutationEntry};
use anydb_valkey_store::ValkeyMeta;
use hio::r#trait::RemoteWake;

use crate::{
  cfg::{chunk_seq_of, chunk_start_of, list_chunk_key},
  chunk::{ListChunk, decode_list_chunk, encode_list_chunk},
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  list::ListSide,
  list_ext::chunk_width,
};

/// Inclusive head and exclusive tail positions of one chunked list.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ChunkBound {
  /// First live position.
  pub head: i64,
  /// Past-the-end live position.
  pub tail: i64,
  /// Persisted width of every chunk in this list.
  pub width: i64,
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// Removes one boundary element of a chunked list without rewriting meta.
  ///
  /// Returns the element and the new bounds. The caller writes the metadata row
  /// once it knows whether the source list survived, so a move never rewrites
  /// the interior chunks or allocates a new version.
  pub(crate) async fn list_chunk_pop_one(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    bound: ChunkBound,
    side: ListSide,
  ) -> Result<(Vec<u8>, ChunkBound)> {
    let ChunkBound { head, tail, width } = bound;
    if head >= tail {
      return Err(Error::CorruptList);
    }
    let pos = match side {
      ListSide::Left => head,
      ListSide::Right => tail - 1,
    };
    let seq = chunk_seq_of(pos, width);
    let cstart = chunk_start_of(seq, width);
    let mut chunk = self
      .list_read_chunk(ctx, version, seq)
      .await?
      .ok_or(Error::CorruptList)?;
    let (item, new_head, new_tail) = match side {
      ListSide::Left => {
        let off = usize::try_from(pos - cstart).map_err(|_| Error::CorruptList)?;
        if usize::from(chunk.start_off) != off || chunk.item_li.is_empty() {
          return Err(Error::CorruptList);
        }
        let item = chunk.item_li.pop_front().ok_or(Error::CorruptList)?;
        (item, head + 1, tail)
      }
      ListSide::Right => {
        let item = chunk.item_li.pop_back().ok_or(Error::CorruptList)?;
        (item, head, tail - 1)
      }
    };
    if chunk.item_li.is_empty() {
      self.list_delete_chunk(ctx, version, seq);
    } else {
      if side.is_left() {
        chunk.start_off = chunk.start_off.saturating_add(1);
      }
      self.list_write_chunk(ctx, version, seq, &chunk)?;
    }
    Ok((
      item,
      ChunkBound {
        head: new_head,
        tail: new_tail,
        width,
      },
    ))
  }

  /// Appends one boundary element of a chunked list without rewriting meta.
  pub(crate) async fn list_chunk_push_one(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    bound: ChunkBound,
    side: ListSide,
    item: &[u8],
  ) -> Result<ChunkBound> {
    let item_li = [item.to_vec()];
    let width = bound.width;
    match side {
      ListSide::Left => {
        let new_head = bound.head.checked_sub(1).ok_or(Error::BadCount)?;
        self
          .list_lpush_chunk_li(ctx, version, width, bound.head, &item_li)
          .await?;
        Ok(ChunkBound {
          head: new_head,
          tail: bound.tail,
          width,
        })
      }
      ListSide::Right => {
        let new_tail = bound.tail.checked_add(1).ok_or(Error::BadCount)?;
        self
          .list_rpush_chunk_li(ctx, version, width, bound.tail, &item_li)
          .await?;
        Ok(ChunkBound {
          head: bound.head,
          tail: new_tail,
          width,
        })
      }
    }
  }

  /// Reads absolute positions `[begin, end)` of a chunked list.
  pub(crate) async fn list_read_range_i64(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    begin: i64,
    end: i64,
  ) -> Result<Vec<Vec<u8>>> {
    if begin >= end {
      return Ok(Vec::new());
    }
    let width = chunk_width(meta)?;
    let first_seq = chunk_seq_of(begin, width);
    let last_seq = chunk_seq_of(end - 1, width);
    let mut key_li = Vec::new();
    let mut seq = first_seq;
    while seq <= last_seq {
      key_li.push(list_chunk_key(
        self.tenant_id(),
        self.phys_db(),
        meta.version,
        seq,
      ));
      seq += 1;
    }
    let value_li = self.store.view_get_li(&ctx.view(), key_li).await?;
    let mut out = Vec::new();
    for (offset, value) in value_li.into_iter().enumerate() {
      let seq = first_seq + i64::try_from(offset).map_err(|_| Error::CorruptList)?;
      let Some(raw) = value else {
        return Err(Error::CorruptList);
      };
      let chunk = decode_list_chunk(&raw)?;
      let cstart = chunk_start_of(seq, width);
      let chunk_begin = cstart + i64::from(chunk.start_off);
      for (idx, item) in chunk.item_li.into_iter().enumerate() {
        let pos = chunk_begin + i64::try_from(idx).map_err(|_| Error::CorruptList)?;
        if pos >= begin && pos < end {
          out.push(item);
        }
      }
    }
    Ok(out)
  }

  /// Reads one absolute position through a chunk row.
  pub(crate) async fn list_chunk_get(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    width: i64,
    pos: i64,
  ) -> Result<Option<Vec<u8>>> {
    let seq = chunk_seq_of(pos, width);
    let Some(chunk) = self.list_read_chunk(ctx, version, seq).await? else {
      return Ok(None);
    };
    let cstart = chunk_start_of(seq, width);
    let off = usize::try_from(pos - cstart)
      .ok()
      .and_then(|off| off.checked_sub(usize::from(chunk.start_off)));
    Ok(off.and_then(|off| chunk.item_li.get(off).cloned()))
  }

  pub(crate) async fn list_rpush_chunk_li(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    width: i64,
    tail: i64,
    item_li: &[Vec<u8>],
  ) -> Result<()> {
    let width_usize = usize::try_from(width).map_err(|_| Error::CorruptList)?;
    let mut pos = tail;
    let mut idx = 0_usize;
    while idx < item_li.len() {
      let seq = chunk_seq_of(pos, width);
      let cstart = chunk_start_of(seq, width);
      let off = usize::try_from(pos - cstart).map_err(|_| Error::CorruptList)?;
      let mut chunk = match self.list_read_chunk(ctx, version, seq).await? {
        Some(chunk) => chunk,
        None => ListChunk {
          start_off: u8::try_from(off).map_err(|_| Error::CorruptList)?,
          item_li: VecDeque::new(),
        },
      };
      let used = usize::from(chunk.start_off) + chunk.item_li.len();
      if used != off {
        return Err(Error::CorruptList);
      }
      let room = width_usize.saturating_sub(off);
      let take = room.min(item_li.len() - idx);
      chunk
        .item_li
        .extend(item_li[idx..idx + take].iter().cloned());
      self.list_write_chunk(ctx, version, seq, &chunk)?;
      pos += i64::try_from(take).map_err(|_| Error::CorruptList)?;
      idx += take;
    }
    Ok(())
  }

  pub(crate) async fn list_lpush_chunk_li(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    width: i64,
    head: i64,
    item_li: &[Vec<u8>],
  ) -> Result<()> {
    let cnt = i64::try_from(item_li.len()).map_err(|_| Error::BadCount)?;
    let new_head = head.checked_sub(cnt).ok_or(Error::BadCount)?;
    let final_li: Vec<Vec<u8>> = item_li.iter().rev().cloned().collect();
    let mut seq = chunk_seq_of(new_head, width);
    let last_seq = chunk_seq_of(head - 1, width);
    while seq <= last_seq {
      let cstart = chunk_start_of(seq, width);
      let seg_start = new_head.max(cstart);
      let seg_end = head.min(cstart + width);
      if seg_start >= seg_end {
        seq += 1;
        continue;
      }
      let first = usize::try_from(seg_start - new_head).map_err(|_| Error::CorruptList)?;
      let take = usize::try_from(seg_end - seg_start).map_err(|_| Error::CorruptList)?;
      let new_item_li: VecDeque<Vec<u8>> = final_li
        .get(first..first + take)
        .ok_or(Error::CorruptList)?
        .iter()
        .cloned()
        .collect();
      let start_off = u8::try_from(seg_start - cstart).map_err(|_| Error::CorruptList)?;
      let overlap = seg_end == head && head.rem_euclid(width) != 0;
      let chunk = if overlap {
        match self.list_read_chunk(ctx, version, seq).await? {
          Some(mut old) => {
            let mut merged_item_li = new_item_li;
            merged_item_li.append(&mut old.item_li);
            ListChunk {
              start_off,
              item_li: merged_item_li,
            }
          }
          None => ListChunk {
            start_off,
            item_li: new_item_li,
          },
        }
      } else {
        ListChunk {
          start_off,
          item_li: new_item_li,
        }
      };
      self.list_write_chunk(ctx, version, seq, &chunk)?;
      seq += 1;
    }
    Ok(())
  }

  pub(crate) async fn list_read_chunk(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    seq: i64,
  ) -> Result<Option<ListChunk>> {
    let key = list_chunk_key(self.tenant_id(), self.phys_db(), version, seq);
    let mut value_li = self.store.view_get_li(&ctx.view(), vec![key]).await?;
    match value_li.pop().flatten() {
      Some(raw) => Ok(Some(decode_list_chunk(&raw)?)),
      None => Ok(None),
    }
  }

  pub(crate) fn list_write_chunk(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    seq: i64,
    chunk: &ListChunk,
  ) -> Result<()> {
    let key = list_chunk_key(self.tenant_id(), self.phys_db(), version, seq);
    let raw = encode_list_chunk(chunk)?;
    ctx.mutation_li.push(MutationEntry::put(&key, &raw));
    Ok(())
  }

  pub(crate) fn list_delete_chunk(&self, ctx: &mut TxnCtx<'_, B>, version: u64, seq: i64) {
    let key = list_chunk_key(self.tenant_id(), self.phys_db(), version, seq);
    ctx.mutation_li.push(MutationEntry::delete(&key));
  }

  pub(crate) fn write_chunk_li(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    width: i64,
    item_li: &[Vec<u8>],
  ) -> Result<()> {
    let width = usize::try_from(width).map_err(|_| Error::CorruptList)?;
    for (idx, group) in item_li.chunks(width).enumerate() {
      let seq = i64::try_from(idx).map_err(|_| Error::BadCount)?;
      let chunk = ListChunk {
        start_off: 0,
        item_li: group.iter().cloned().collect(),
      };
      self.list_write_chunk(ctx, version, seq, &chunk)?;
    }
    Ok(())
  }
}
