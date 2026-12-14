//! Interval trimming of a chunked list under the O(1) head/tail cursor.
//!
//! A small trim moves the cursor and rewrites only the two boundary chunks, so
//! `LTRIM` costs O(dropped chunks) instead of rewriting the surviving range. A
//! large trim rewrites the survivors into a fresh version and hands the old
//! version to the single `SYS_VALKEY_GC` queue, so dropping a large prefix or
//! suffix never issues one delete per row.

use anydb_kv::KvClient;
use anydb_valkey_store::{ValkeyMeta, ValkeyType};
use hio::r#trait::RemoteWake;

use crate::{
  cfg::{LIST_ENC_AUTOID, LIST_ENC_CHUNKED, LIST_ENC_INLINE, chunk_seq_of, chunk_start_of},
  chunk::decode_inline_item_li,
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  list::normalize_range,
  list_ext::{chunk_width, head_tail, set_head_tail},
};

/// Chunks that may be deleted one by one before the survivors are rewritten.
const TRIM_INPLACE_CHUNK_MAX: i64 = 64;

/// Survivors below which a large trim rewrites the list under a fresh version.
///
/// Rewriting is only cheap when almost nothing survives; a large trim that
/// keeps a large list instead deletes the boundary chunks in place, so one
/// `LTRIM` never copies a whole billion-element list.
const TRIM_REWRITE_KEEP_MAX: usize = 64;

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// `LTRIM`: keeps the inclusive range and discards everything else.
  pub(crate) async fn list_trim_txn(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    start: i64,
    stop: i64,
  ) -> Result<()> {
    match meta.encoding_tag() {
      LIST_ENC_INLINE => {
        let item_li = decode_inline_item_li(&meta.ext_header)?;
        let kept = normalize_keep(&item_li, start, stop);
        self.list_rewrite_txn(ctx, key, meta, &kept).await?;
        Ok(())
      }
      LIST_ENC_CHUNKED => self.list_trim_chunked(ctx, key, meta, start, stop).await,
      LIST_ENC_AUTOID => self.auto_trim_txn(ctx, key, meta, start, stop).await,
      _ => Err(Error::CorruptList),
    }
  }

  async fn list_trim_chunked(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    start: i64,
    stop: i64,
  ) -> Result<()> {
    let (head, tail) = head_tail(meta)?;
    let len = usize::try_from(tail.saturating_sub(head)).map_err(|_| Error::CorruptList)?;
    let Some((begin, end)) = normalize_range(start, stop, len) else {
      self.store.push_drop(key, meta, ctx.mutation_li).await?;
      self.forget_append(key);
      return Ok(());
    };
    if begin == 0 && end == len {
      return Ok(());
    }
    let new_head = head
      .checked_add(i64::try_from(begin).map_err(|_| Error::CorruptList)?)
      .ok_or(Error::CorruptList)?;
    let new_tail = head
      .checked_add(i64::try_from(end).map_err(|_| Error::CorruptList)?)
      .ok_or(Error::CorruptList)?;
    let width = chunk_width(meta)?;
    let old_first = chunk_seq_of(head, width);
    let old_last = chunk_seq_of(tail - 1, width);
    let first_seq = chunk_seq_of(new_head, width);
    let last_seq = chunk_seq_of(new_tail - 1, width);
    let trimmed_chunks = first_seq
      .saturating_sub(old_first)
      .saturating_add(old_last.saturating_sub(last_seq));
    let kept = end.saturating_sub(begin);
    if trimmed_chunks > TRIM_INPLACE_CHUNK_MAX && kept <= TRIM_REWRITE_KEEP_MAX {
      // Only a nearly empty survivor set is cheaper to rewrite under a fresh
      // version and hand to the shared GC queue.
      let item_li = self.list_read_range(ctx, meta, begin, end).await?;
      self.list_rewrite_txn(ctx, key, meta, &item_li).await?;
      return Ok(());
    }
    let mut seq = old_first;
    while seq < first_seq {
      self.list_delete_chunk(ctx, meta.version, seq);
      seq += 1;
    }
    let mut seq = last_seq.saturating_add(1);
    while seq <= old_last {
      self.list_delete_chunk(ctx, meta.version, seq);
      seq += 1;
    }
    if first_seq == last_seq {
      self
        .trim_one_chunk(ctx, meta, first_seq, width, (new_head, new_tail))
        .await?;
    } else {
      self
        .trim_one_chunk(ctx, meta, first_seq, width, (new_head, i64::MAX))
        .await?;
      self
        .trim_one_chunk(ctx, meta, last_seq, width, (i64::MIN, new_tail))
        .await?;
    }
    let span = new_tail.saturating_sub(new_head);
    let mut next = meta.clone();
    next.kind = ValkeyType::List;
    next.exact_len = span;
    set_head_tail(&mut next, new_head, new_tail, width)?;
    self.store.push_meta(key, &next, ctx.mutation_li)?;
    Ok(())
  }

  /// Keeps `[keep_begin, keep_end)` inside one boundary chunk.
  async fn trim_one_chunk(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    seq: i64,
    width: i64,
    keep: (i64, i64),
  ) -> Result<()> {
    let (keep_begin, keep_end) = keep;
    let Some(mut chunk) = self.list_read_chunk(ctx, meta.version, seq).await? else {
      return Err(Error::CorruptList);
    };
    let cstart = chunk_start_of(seq, width);
    let first = cstart
      .checked_add(i64::from(chunk.start_off))
      .ok_or(Error::CorruptList)?;
    let drop_head = keep_begin.saturating_sub(first).max(0);
    let drop_head = usize::try_from(drop_head).map_err(|_| Error::CorruptList)?;
    if drop_head > 0 {
      if drop_head >= chunk.item_li.len() {
        self.list_delete_chunk(ctx, meta.version, seq);
        return Ok(());
      }
      chunk.item_li.drain(..drop_head);
      chunk.start_off = chunk
        .start_off
        .saturating_add(u8::try_from(drop_head).map_err(|_| Error::CorruptList)?);
    }
    let first = cstart
      .checked_add(i64::from(chunk.start_off))
      .ok_or(Error::CorruptList)?;
    let keep = keep_end.saturating_sub(first).max(0);
    let keep = usize::try_from(keep).map_err(|_| Error::CorruptList)?;
    if keep < chunk.item_li.len() {
      chunk.item_li.truncate(keep);
    }
    if chunk.item_li.is_empty() {
      self.list_delete_chunk(ctx, meta.version, seq);
      return Ok(());
    }
    self.list_write_chunk(ctx, meta.version, seq, &chunk)
  }
}

fn normalize_keep(item_li: &[Vec<u8>], start: i64, stop: i64) -> Vec<Vec<u8>> {
  match normalize_range(start, stop, item_li.len()) {
    Some((begin, end)) => item_li
      .get(begin..end)
      .map(<[Vec<u8>]>::to_vec)
      .unwrap_or_default(),
    None => Vec::new(),
  }
}
