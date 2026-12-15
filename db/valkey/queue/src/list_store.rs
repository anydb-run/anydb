//! Physical list row access: inline metadata, chunk rows and boundary updates.
//!
//! A chunked list keeps its live positions in `[head, tail)`. The head chunk
//! starts at the head position and the tail chunk ends at the tail position, so
//! a head or tail mutation touches exactly one chunk row. Interior chunks stay
//! full at the configured width and never carry a hole.

use anydb_base::cpu;
use anydb_kv::KvClient;
use anydb_valkey_store::{ValkeyMeta, ValkeyType, key_hash8};
use hio::r#trait::RemoteWake;

use crate::{
  cfg::{
    LIST_ENC_AUTOID, LIST_ENC_CHUNKED, LIST_ENC_INLINE, LIST_LEN_MODE_SHARDED, chunk_seq_of,
    chunk_start_of,
  },
  chunk::{decode_inline_item_li, encode_inline_item_li},
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  list::{ListPop, ListSide, inline_fits, list_check},
  list_ext::{chunk_width, head_tail, set_autoid_width, set_head_tail},
};

/// Largest number of keys whose append count stays resident.
pub(crate) const MAX_APPEND_TRACK_KEY: usize = 1 << 14;

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// Loads one list metadata row and drops it when it already expired.
  pub(crate) async fn list_load_meta(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
  ) -> Result<Option<ValkeyMeta>> {
    let (mut meta_li, expired_li) = self
      .store
      .load_meta_view(&ctx.view(), &[key.to_vec()])
      .await?;
    self.drop_expired(ctx, &expired_li).await?;
    let meta = meta_li.pop().flatten();
    if let Some(meta) = &meta {
      list_check(meta)?;
    }
    Ok(meta)
  }

  /// Number of live elements under the stored encoding.
  pub(crate) async fn list_len_view(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
  ) -> Result<usize> {
    match meta.encoding_tag() {
      LIST_ENC_INLINE => Ok(decode_inline_item_li(&meta.ext_header)?.len()),
      LIST_ENC_CHUNKED => {
        let (head, tail) = head_tail(meta)?;
        let span = tail.checked_sub(head).ok_or(Error::CorruptList)?;
        usize::try_from(span).map_err(|_| Error::CorruptList)
      }
      LIST_ENC_AUTOID => self.auto_len(ctx, meta).await,
      _ => Err(Error::CorruptList),
    }
  }

  /// Reads every live element of one list.
  pub(crate) async fn list_read_all(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
  ) -> Result<Vec<Vec<u8>>> {
    match meta.encoding_tag() {
      LIST_ENC_INLINE => decode_inline_item_li(&meta.ext_header),
      LIST_ENC_CHUNKED => {
        let (head, tail) = head_tail(meta)?;
        self.list_read_range_i64(ctx, meta, head, tail).await
      }
      LIST_ENC_AUTOID => self.auto_read_all(ctx, meta).await,
      _ => Err(Error::CorruptList),
    }
  }

  /// Reads positions `[begin, end)` of one list.
  pub(crate) async fn list_read_range(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    begin: usize,
    end: usize,
  ) -> Result<Vec<Vec<u8>>> {
    match meta.encoding_tag() {
      LIST_ENC_INLINE => {
        let item_li = decode_inline_item_li(&meta.ext_header)?;
        Ok(item_li.get(begin..end).ok_or(Error::BadIndex)?.to_vec())
      }
      LIST_ENC_CHUNKED => {
        let (head, _tail) = head_tail(meta)?;
        let begin = head
          .checked_add(i64::try_from(begin).map_err(|_| Error::BadIndex)?)
          .ok_or(Error::BadIndex)?;
        let end = head
          .checked_add(i64::try_from(end).map_err(|_| Error::BadIndex)?)
          .ok_or(Error::BadIndex)?;
        self.list_read_range_i64(ctx, meta, begin, end).await
      }
      LIST_ENC_AUTOID => Ok(self.auto_read_range(ctx, meta, begin, end).await?),
      _ => Err(Error::CorruptList),
    }
  }

  /// Reads one position of one list.
  pub(crate) async fn list_get(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    index: usize,
  ) -> Result<Option<Vec<u8>>> {
    match meta.encoding_tag() {
      LIST_ENC_INLINE => Ok(decode_inline_item_li(&meta.ext_header)?.get(index).cloned()),
      LIST_ENC_CHUNKED => {
        let (head, _tail) = head_tail(meta)?;
        let pos = head
          .checked_add(i64::try_from(index).map_err(|_| Error::BadIndex)?)
          .ok_or(Error::BadIndex)?;
        self
          .list_chunk_get(ctx, meta.version, chunk_width(meta)?, pos)
          .await
      }
      LIST_ENC_AUTOID => {
        let len = self.auto_len(ctx, meta).await?;
        if index >= len {
          return Ok(None);
        }
        let (_, chunk, off) = self.auto_locate_chunk(ctx, meta, index, len).await?;
        Ok(chunk.item_li.get(off).cloned())
      }
      _ => Err(Error::CorruptList),
    }
  }

  /// Overwrites one position.
  pub(crate) async fn list_set(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    index: usize,
    value: &[u8],
  ) -> Result<()> {
    match meta.encoding_tag() {
      LIST_ENC_INLINE => {
        let mut item_li = decode_inline_item_li(&meta.ext_header)?;
        let slot = item_li.get_mut(index).ok_or(Error::BadIndex)?;
        *slot = value.to_vec();
        // A larger replacement can push the payload past the inline ceiling;
        // migrate to chunk rows instead of writing an oversized metadata row.
        if !inline_fits(&item_li, self.inline_max(), self.chunk()) {
          return self
            .list_rewrite_txn(ctx, key, meta, &item_li)
            .await
            .map(|_| ());
        }
        let mut next = meta.clone();
        next.kind = ValkeyType::List;
        next.encoding = LIST_ENC_INLINE;
        next.len_mode = 0;
        next.exact_len = i64::try_from(item_li.len()).map_err(|_| Error::BadCount)?;
        next.ext_header = encode_inline_item_li(&item_li)?;
        self.store.push_meta(key, &next, ctx.mutation_li)?;
        Ok(())
      }
      LIST_ENC_CHUNKED => {
        let (head, _tail) = head_tail(meta)?;
        let pos = head
          .checked_add(i64::try_from(index).map_err(|_| Error::BadIndex)?)
          .ok_or(Error::BadIndex)?;
        let width = chunk_width(meta)?;
        let seq = chunk_seq_of(pos, width);
        let cstart = chunk_start_of(seq, width);
        let mut chunk = self
          .list_read_chunk(ctx, meta.version, seq)
          .await?
          .ok_or(Error::CorruptList)?;
        let slot = usize::try_from(pos - cstart)
          .ok()
          .and_then(|off| off.checked_sub(usize::from(chunk.start_off)))
          .and_then(|off| chunk.item_li.get_mut(off))
          .ok_or(Error::CorruptList)?;
        *slot = value.to_vec();
        self.store.share_meta(key, ctx.mutation_li);
        self.list_write_chunk(ctx, meta.version, seq, &chunk)
      }
      LIST_ENC_AUTOID => {
        let len = self.auto_len(ctx, meta).await?;
        if index >= len {
          return Err(Error::BadIndex);
        }
        let (seq, mut chunk, off) = self.auto_locate_chunk(ctx, meta, index, len).await?;
        let slot = chunk.item_li.get_mut(off).ok_or(Error::CorruptList)?;
        *slot = value.to_vec();
        // The rewrite touches one chunk row without changing the length, so
        // the metadata row only needs its shared lock against a concurrent
        // delete instead of a full rewrite under a fresh version.
        self.store.share_meta(key, ctx.mutation_li);
        self.list_write_chunk(ctx, meta.version, seq, &chunk)
      }
      _ => Err(Error::CorruptList),
    }
  }

  /// Rewrites a list under the best fitting encoding.
  pub(crate) async fn list_rewrite_txn(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    old: &ValkeyMeta,
    item_li: &[Vec<u8>],
  ) -> Result<usize> {
    self.list_store_txn(ctx, key, Some(old), item_li).await
  }

  /// Creates or rewrites a list from an optional previous container.
  pub(crate) async fn list_store_txn(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    old: Option<&ValkeyMeta>,
    item_li: &[Vec<u8>],
  ) -> Result<usize> {
    let len = item_li.len();
    if len == 0 {
      if let Some(old) = old {
        self.store.push_drop(key, old, ctx.mutation_li).await?;
        self.forget_append(key);
      }
      return Ok(0);
    }
    if let Some(old_meta) = old
      && old_meta.encoding_tag() == LIST_ENC_AUTOID
    {
      return self
        .list_rewrite_autoid_txn(ctx, key, old_meta, item_li)
        .await;
    }
    let expire_at_ms = old.map_or(0, |meta| meta.expire_at_ms);
    let chunk = self.chunk();
    if inline_fits(item_li, self.inline_max(), chunk) {
      let ext_header = encode_inline_item_li(item_li)?;
      let same_version = old.is_some_and(|meta| meta.encoding_tag() == LIST_ENC_INLINE);
      if same_version {
        let mut next = old.ok_or(Error::CorruptList)?.clone();
        next.kind = ValkeyType::List;
        next.encoding = LIST_ENC_INLINE;
        next.len_mode = 0;
        next.exact_len = i64::try_from(len).map_err(|_| Error::BadCount)?;
        next.ext_header = ext_header;
        self.store.push_meta(key, &next, ctx.mutation_li)?;
        return Ok(len);
      }
      let version = self.alloc_version(ctx, old).await?;
      let mut meta = ValkeyMeta::new(ValkeyType::List, version);
      meta.expire_at_ms = expire_at_ms;
      meta.encoding = LIST_ENC_INLINE;
      meta.exact_len = i64::try_from(len).map_err(|_| Error::BadCount)?;
      meta.ext_header = ext_header;
      self.store.push_meta(key, &meta, ctx.mutation_li)?;
      if let Some(old) = old {
        self.push_version_gc(old, self.gc_ms(ctx), ctx.mutation_li)?;
      }
      return Ok(len);
    }
    let version = self.alloc_version(ctx, old).await?;
    let mut meta = ValkeyMeta::new(ValkeyType::List, version);
    meta.expire_at_ms = expire_at_ms;
    meta.encoding = LIST_ENC_CHUNKED;
    meta.exact_len = i64::try_from(len).map_err(|_| Error::BadCount)?;
    let chunk = self.chunk();
    set_head_tail(
      &mut meta,
      0,
      i64::try_from(len).map_err(|_| Error::BadCount)?,
      chunk,
    )?;
    self.write_chunk_li(ctx, version, chunk, item_li)?;
    self.store.push_meta(key, &meta, ctx.mutation_li)?;
    if let Some(old) = old {
      self.push_version_gc(old, self.gc_ms(ctx), ctx.mutation_li)?;
    }
    Ok(len)
  }

  /// Rewrites an AutoID list without leaving the lock-free append mode.
  async fn list_rewrite_autoid_txn(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    old: &ValkeyMeta,
    item_li: &[Vec<u8>],
  ) -> Result<usize> {
    let len = item_li.len();
    let version = self.alloc_version(ctx, Some(old)).await?;
    let mut meta = ValkeyMeta::new(ValkeyType::List, version);
    meta.expire_at_ms = old.expire_at_ms;
    meta.encoding = LIST_ENC_AUTOID;
    meta.len_mode = LIST_LEN_MODE_SHARDED;
    meta.exact_len = -1;
    set_autoid_width(&mut meta, self.chunk())?;
    self.store.push_meta(key, &meta, ctx.mutation_li)?;
    self.push_version_gc(old, self.gc_ms(ctx), ctx.mutation_li)?;
    self
      .auto_push_txn(ctx, key, &meta, ListSide::Right, item_li)
      .await?;
    Ok(len)
  }

  /// Appends or prepends elements and returns the new length.
  pub(crate) async fn list_push(
    &self,
    key: &[u8],
    side: ListSide,
    item_li: &[Vec<u8>],
    only_existing: bool,
  ) -> Result<u64> {
    if item_li.len() > self.cfg.max_item_cnt {
      return Err(Error::BadCount);
    }
    if item_li.is_empty() {
      return self.llen(key).await;
    }
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let meta = self.list_load_meta(&mut ctx, key).await?;
    let len = match meta {
      None if only_existing => {
        self.store.finish_txn(txn, mutation_li).await?;
        return Ok(0);
      }
      None => {
        self.tick_append(key);
        let all_item_li = ordered_push(Vec::new(), side, item_li);
        self
          .list_store_txn(&mut ctx, key, None, &all_item_li)
          .await?;
        all_item_li.len()
      }
      Some(meta) => match meta.encoding_tag() {
        LIST_ENC_AUTOID => {
          self
            .auto_push_txn(&mut ctx, key, &meta, side, item_li)
            .await?
        }
        LIST_ENC_INLINE | LIST_ENC_CHUNKED => {
          if self.tick_append(key) >= self.cfg.autoid_promote_append_cnt {
            let old_item_li = self.list_read_all(&mut ctx, &meta).await?;
            let all_item_li = ordered_push(old_item_li, side, item_li);
            let len = all_item_li.len();
            self
              .auto_promote_txn(&mut ctx, key, &meta, &all_item_li)
              .await?;
            len
          } else {
            self
              .list_push_existing_txn(&mut ctx, key, &meta, side, item_li)
              .await?
          }
        }
        _ => return Err(Error::CorruptList),
      },
    };
    self.store.finish_txn(txn, mutation_li).await?;
    self.dispatch_key(key, item_li.len())?;
    Ok(u64::try_from(len).unwrap_or(u64::MAX))
  }

  /// Appends or prepends to an inline or chunked list.
  async fn list_push_existing_txn(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    side: ListSide,
    item_li: &[Vec<u8>],
  ) -> Result<usize> {
    if meta.encoding_tag() == LIST_ENC_INLINE {
      let merged_item_li = ordered_push(decode_inline_item_li(&meta.ext_header)?, side, item_li);
      return self
        .list_store_txn(ctx, key, Some(meta), &merged_item_li)
        .await;
    }
    self
      .list_push_chunked_txn(ctx, key, meta, side, item_li)
      .await
  }

  async fn list_push_chunked_txn(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    side: ListSide,
    item_li: &[Vec<u8>],
  ) -> Result<usize> {
    let (head, tail) = head_tail(meta)?;
    let width = chunk_width(meta)?;
    let cnt = i64::try_from(item_li.len()).map_err(|_| Error::BadCount)?;
    let (new_head, new_tail) = match side {
      ListSide::Left => (head.checked_sub(cnt).ok_or(Error::BadCount)?, tail),
      ListSide::Right => (head, tail.checked_add(cnt).ok_or(Error::BadCount)?),
    };
    match side {
      ListSide::Right => {
        self
          .list_rpush_chunk_li(ctx, meta.version, width, tail, item_li)
          .await?;
      }
      ListSide::Left => {
        self
          .list_lpush_chunk_li(ctx, meta.version, width, head, item_li)
          .await?;
      }
    }
    let span = new_tail.checked_sub(new_head).ok_or(Error::BadCount)?;
    let mut next = meta.clone();
    next.kind = ValkeyType::List;
    next.exact_len = span;
    set_head_tail(&mut next, new_head, new_tail, width)?;
    self.store.push_meta(key, &next, ctx.mutation_li)?;
    Ok(usize::try_from(span).unwrap_or(usize::MAX))
  }

  /// Removes up to `count` elements from one side.
  pub(crate) async fn list_pop(
    &self,
    key: &[u8],
    side: ListSide,
    count: u64,
  ) -> Result<Vec<Vec<u8>>> {
    if count == 0 {
      return Ok(Vec::new());
    }
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.list_load_meta(&mut ctx, key).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(Vec::new());
    };
    let take = usize::try_from(count).unwrap_or(usize::MAX);
    let out = match meta.encoding_tag() {
      LIST_ENC_INLINE => {
        let mut rest_item_li = decode_inline_item_li(&meta.ext_header)?;
        let take = take.min(rest_item_li.len());
        let out = if side.is_left() {
          rest_item_li.drain(..take).collect()
        } else {
          let split = rest_item_li.len() - take;
          let mut popped = rest_item_li.split_off(split);
          popped.reverse();
          popped
        };
        if rest_item_li.is_empty() {
          self.store.push_drop(key, &meta, ctx.mutation_li).await?;
          self.forget_append(key);
        } else {
          let mut next = meta.clone();
          next.exact_len = i64::try_from(rest_item_li.len()).map_err(|_| Error::BadCount)?;
          next.ext_header = encode_inline_item_li(&rest_item_li)?;
          self.store.push_meta(key, &next, ctx.mutation_li)?;
        }
        out
      }
      LIST_ENC_CHUNKED => {
        self
          .list_pop_chunked(&mut ctx, key, &meta, side, take)
          .await?
      }
      LIST_ENC_AUTOID => self.auto_pop_txn(&mut ctx, key, &meta, side, take).await?,
      _ => return Err(Error::CorruptList),
    };
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// Pops from the first non-empty key in argument order.
  pub(crate) async fn list_pop_any(
    &self,
    key_li: &[Vec<u8>],
    side: ListSide,
    count: u64,
  ) -> Result<Option<ListPop>> {
    for key in key_li {
      cpu::checkpoint()?;
      let item_li = self.list_pop(key, side, count).await?;
      if !item_li.is_empty() {
        return Ok(Some(ListPop {
          key: key.clone(),
          item_li,
        }));
      }
    }
    Ok(None)
  }

  async fn list_pop_chunked(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    side: ListSide,
    count: usize,
  ) -> Result<Vec<Vec<u8>>> {
    let width = chunk_width(meta)?;
    let (mut head, mut tail) = head_tail(meta)?;
    let mut out = Vec::new();
    while out.len() < count && head < tail {
      let pos = match side {
        ListSide::Left => head,
        ListSide::Right => tail - 1,
      };
      let seq = chunk_seq_of(pos, width);
      let cstart = chunk_start_of(seq, width);
      let Some(mut chunk) = self.list_read_chunk(ctx, meta.version, seq).await? else {
        return Err(Error::CorruptList);
      };
      match side {
        ListSide::Left => {
          let off = usize::try_from(pos - cstart).map_err(|_| Error::CorruptList)?;
          if usize::from(chunk.start_off) != off {
            return Err(Error::CorruptList);
          }
          let take = (count - out.len()).min(chunk.item_li.len());
          out.extend(chunk.item_li.drain(..take));
          head += i64::try_from(take).map_err(|_| Error::CorruptList)?;
          if chunk.item_li.is_empty() {
            self.list_delete_chunk(ctx, meta.version, seq);
          } else {
            chunk.start_off = chunk
              .start_off
              .saturating_add(u8::try_from(take).map_err(|_| Error::CorruptList)?);
            self.list_write_chunk(ctx, meta.version, seq, &chunk)?;
          }
        }
        ListSide::Right => {
          let take = (count - out.len()).min(chunk.item_li.len());
          let split = chunk.item_li.len() - take;
          out.extend(chunk.item_li.drain(split..).rev());
          tail -= i64::try_from(take).map_err(|_| Error::CorruptList)?;
          if chunk.item_li.is_empty() {
            self.list_delete_chunk(ctx, meta.version, seq);
          } else {
            self.list_write_chunk(ctx, meta.version, seq, &chunk)?;
          }
        }
      }
    }
    if head >= tail {
      self.store.push_drop(key, meta, ctx.mutation_li).await?;
      self.forget_append(key);
    } else {
      let span = tail.checked_sub(head).ok_or(Error::CorruptList)?;
      let mut next = meta.clone();
      next.exact_len = span;
      set_head_tail(&mut next, head, tail, width)?;
      self.store.push_meta(key, &next, ctx.mutation_li)?;
    }
    Ok(out)
  }

  /// Increments the append counter of one key and returns the new value.
  pub(crate) fn tick_append(&self, key: &[u8]) -> u64 {
    let hash = key_hash8(key);
    let mut map = self.append_cnt.borrow_mut();
    if !map.contains_key(&hash)
      && map.len() >= MAX_APPEND_TRACK_KEY
      && let Some(victim) = map.keys().next().copied()
    {
      map.remove(&victim);
    }
    let cnt = map.entry(hash).or_insert(0);
    *cnt = cnt.saturating_add(1);
    *cnt
  }

  /// Drops the append counter of one key once its container is gone.
  pub(crate) fn forget_append(&self, key: &[u8]) {
    self.append_cnt.borrow_mut().remove(&key_hash8(key));
  }
}

fn ordered_push(mut base: Vec<Vec<u8>>, side: ListSide, item_li: &[Vec<u8>]) -> Vec<Vec<u8>> {
  match side {
    ListSide::Right => {
      base.extend_from_slice(item_li);
      base
    }
    ListSide::Left => {
      let mut out = Vec::with_capacity(base.len().saturating_add(item_li.len()));
      out.extend(item_li.iter().rev().cloned());
      out.append(&mut base);
      out
    }
  }
}
