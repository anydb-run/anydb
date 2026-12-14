//! Chunked signed-sequence lists over inline metadata and versioned chunks.
//!
//! Positions are signed `i64`: a chunk covers `[seq * width, seq * width +
//! width)` and its key carries the order-preserving [`crate::encode_i64`] of
//! `seq`. Small lists stay inline in the metadata row; a larger list promotes
//! once to versioned chunk rows. Every mutation reads and writes through one
//! optimistic transaction, so a concurrent writer of the same key conflicts
//! instead of losing an update.

use std::collections::VecDeque;

use anydb_kv::KvClient;
use anydb_valkey_store::{ValkeyMeta, ValkeyType};
use hio::r#trait::RemoteWake;

use crate::{
  cfg::{LIST_ENC_AUTOID, LIST_ENC_CHUNKED, LIST_ENC_INLINE, chunk_seq_of},
  chunk::{decode_inline_item_li, encode_inline_item_li},
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  list_chunk_row::ChunkBound,
  list_ext::{chunk_width, head_tail, set_head_tail},
};

/// Source and destination sides of one list move.
#[derive(Debug, Clone, Copy)]
struct MoveSide {
  /// Side popped from the source.
  from: ListSide,
  /// Side pushed onto the destination.
  to: ListSide,
}

/// Side of a list one command reads or appends from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListSide {
  /// Head of the list, the `L` side.
  Left,
  /// Tail of the list, the `R` side.
  Right,
}

impl ListSide {
  /// Whether this side is the head.
  #[inline]
  #[must_use]
  pub const fn is_left(self) -> bool {
    matches!(self, Self::Left)
  }
}

/// One list population result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListPop {
  /// Key that produced the elements.
  pub key: Vec<u8>,
  /// Popped elements in pop order.
  pub item_li: Vec<Vec<u8>>,
}

/// Whether one list metadata row uses a supported encoding.
pub(crate) fn list_check(meta: &ValkeyMeta) -> Result<()> {
  if meta.kind != ValkeyType::List {
    return Err(Error::WrongType);
  }
  match meta.encoding_tag() {
    LIST_ENC_INLINE | LIST_ENC_CHUNKED | LIST_ENC_AUTOID => Ok(()),
    _ => Err(Error::CorruptList),
  }
}

/// Serialized byte count of one inline list payload.
pub(crate) fn inline_len(item_li: &[Vec<u8>]) -> usize {
  item_li.iter().fold(4_usize, |acc, item| {
    acc.saturating_add(4).saturating_add(item.len())
  })
}

/// Whether one list still fits inline.
pub(crate) fn inline_fits(item_li: &[Vec<u8>], inline_max: usize, chunk: i64) -> bool {
  // `chunk` comes from `cfg.chunk_item_max`, validated to `1..=64`.
  item_li.len() <= chunk as usize && inline_len(item_li) <= inline_max
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// `LPUSH`: prepends elements and returns the new length.
  pub async fn lpush(&self, key: &[u8], item_li: &[Vec<u8>]) -> Result<u64> {
    self.list_push(key, ListSide::Left, item_li, false).await
  }

  /// `LPUSHX`: prepends elements only when the key exists.
  pub async fn lpushx(&self, key: &[u8], item_li: &[Vec<u8>]) -> Result<u64> {
    self.list_push(key, ListSide::Left, item_li, true).await
  }

  /// `RPUSH`: appends elements and returns the new length.
  pub async fn rpush(&self, key: &[u8], item_li: &[Vec<u8>]) -> Result<u64> {
    self.list_push(key, ListSide::Right, item_li, false).await
  }

  /// `RPUSHX`: appends elements only when the key exists.
  pub async fn rpushx(&self, key: &[u8], item_li: &[Vec<u8>]) -> Result<u64> {
    self.list_push(key, ListSide::Right, item_li, true).await
  }

  /// `LPOP`: removes up to `count` elements from the head.
  pub async fn lpop(&self, key: &[u8], count: u64) -> Result<Vec<Vec<u8>>> {
    self.list_pop(key, ListSide::Left, count).await
  }

  /// `RPOP`: removes up to `count` elements from the tail.
  pub async fn rpop(&self, key: &[u8], count: u64) -> Result<Vec<Vec<u8>>> {
    self.list_pop(key, ListSide::Right, count).await
  }

  /// `LLEN`: number of live elements.
  pub async fn llen(&self, key: &[u8]) -> Result<u64> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let meta = self.list_load_meta(&mut ctx, key).await?;
    let len = match &meta {
      Some(meta) => self.list_len_view(&mut ctx, meta).await?,
      None => 0,
    };
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(u64::try_from(len).unwrap_or(u64::MAX))
  }

  /// `LINDEX`: element at a positive or negative index.
  pub async fn lindex(&self, key: &[u8], index: i64) -> Result<Option<Vec<u8>>> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let meta = self.list_load_meta(&mut ctx, key).await?;
    let out = match &meta {
      None => None,
      Some(meta) => {
        let len = self.list_len_view(&mut ctx, meta).await?;
        match normalize_index(index, len) {
          Some(idx) => self.list_get(&mut ctx, meta, idx).await?,
          None => None,
        }
      }
    };
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// `LRANGE`: inclusive range with negative index support.
  pub async fn lrange(&self, key: &[u8], start: i64, stop: i64) -> Result<Vec<Vec<u8>>> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let meta = self.list_load_meta(&mut ctx, key).await?;
    let out = match &meta {
      None => Vec::new(),
      Some(meta) => {
        let len = self.list_len_view(&mut ctx, meta).await?;
        match normalize_range(start, stop, len) {
          Some((begin, end)) => self.list_read_range(&mut ctx, meta, begin, end).await?,
          None => Vec::new(),
        }
      }
    };
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// `LSET`: overwrites one element.
  pub async fn lset(&self, key: &[u8], index: i64, value: &[u8]) -> Result<bool> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.list_load_meta(&mut ctx, key).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    };
    let len = self.list_len_view(&mut ctx, &meta).await?;
    let Some(idx) = normalize_index(index, len) else {
      return Err(Error::BadIndex);
    };
    self.list_set(&mut ctx, key, &meta, idx, value).await?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(true)
  }

  /// `LTRIM`: keeps the inclusive range and discards everything else.
  pub async fn ltrim(&self, key: &[u8], start: i64, stop: i64) -> Result<()> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.list_load_meta(&mut ctx, key).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(());
    };
    self
      .list_trim_txn(&mut ctx, key, &meta, start, stop)
      .await?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(())
  }

  /// `LINSERT`: inserts before or after the first pivot occurrence.
  pub async fn linsert(&self, key: &[u8], before: bool, pivot: &[u8], value: &[u8]) -> Result<i64> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.list_load_meta(&mut ctx, key).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    let mut item_li = self.list_read_all(&mut ctx, &meta).await?;
    let Some(pos) = item_li.iter().position(|item| item.as_slice() == pivot) else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(-1);
    };
    let at = if before { pos } else { pos + 1 };
    item_li.insert(at, value.to_vec());
    let len = self
      .list_rewrite_txn(&mut ctx, key, &meta, &item_li)
      .await?;
    self.store.finish_txn(txn, mutation_li).await?;
    self.dispatch_key(key, 1)?;
    Ok(i64::try_from(len).unwrap_or(i64::MAX))
  }

  /// `LREM`: removes matching elements and returns the removed count.
  pub async fn lrem(&self, key: &[u8], count: i64, element: &[u8]) -> Result<u64> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.list_load_meta(&mut ctx, key).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    let item_li = self.list_read_all(&mut ctx, &meta).await?;
    let removed = remove_match_li(item_li, count, element);
    if removed.cnt == 0 {
      // No element matched, so the container stays untouched and no rewrite
      // mutation is staged at all.
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    }
    self
      .list_rewrite_txn(&mut ctx, key, &meta, &removed.item_li)
      .await?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(removed.cnt)
  }

  /// `LPOS`: positions of matching elements under `RANK`/`COUNT`/`MAXLEN`.
  pub async fn lpos(
    &self,
    key: &[u8],
    element: &[u8],
    rank: i64,
    count: Option<usize>,
    maxlen: usize,
  ) -> Result<Vec<usize>> {
    if rank == 0 {
      return Err(Error::BadOption);
    }
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.list_load_meta(&mut ctx, key).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(Vec::new());
    };
    let out = if meta.encoding_tag() == LIST_ENC_INLINE {
      let item_li = self.list_read_all(&mut ctx, &meta).await?;
      lpos_scan(&item_li, element, rank, count, maxlen)
    } else {
      self
        .lpos_paged(
          &mut ctx,
          &meta,
          LposArgs {
            element,
            rank,
            count,
            maxlen,
          },
        )
        .await?
    };
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// `LPOS` over chunked or auto-id storage without materializing the list.
  ///
  /// Only one bounded page is resident at a time, and `MAXLEN` counts the
  /// elements actually visited rather than the whole list.
  async fn lpos_paged(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    args: LposArgs<'_>,
  ) -> Result<Vec<usize>> {
    const PAGE_LEN: usize = 256;
    let LposArgs {
      element,
      rank,
      count,
      maxlen,
    } = args;
    let len = self.list_len_view(ctx, meta).await?;
    if len == 0 {
      return Ok(Vec::new());
    }
    let all = count == Some(0);
    let want = count.unwrap_or(1);
    let mut skip = usize::try_from(rank.unsigned_abs())
      .unwrap_or(usize::MAX)
      .saturating_sub(1);
    let mut scanned = 0_usize;
    let mut out = Vec::new();
    if rank > 0 {
      let mut begin = 0_usize;
      while begin < len {
        if maxlen != 0 && scanned >= maxlen {
          break;
        }
        let end = begin.saturating_add(PAGE_LEN).min(len);
        let page = self.list_read_range(ctx, meta, begin, end).await?;
        for (offset, item) in page.iter().enumerate() {
          if maxlen != 0 && scanned >= maxlen {
            break;
          }
          scanned = scanned.saturating_add(1);
          if item.as_slice() != element {
            continue;
          }
          if skip > 0 {
            skip -= 1;
            continue;
          }
          out.push(begin.saturating_add(offset));
          if !all && out.len() >= want {
            return Ok(out);
          }
        }
        begin = end;
      }
    } else {
      let mut end = len;
      while end > 0 {
        if maxlen != 0 && scanned >= maxlen {
          break;
        }
        let begin = end.saturating_sub(PAGE_LEN);
        let page = self.list_read_range(ctx, meta, begin, end).await?;
        for offset in (0..page.len()).rev() {
          if maxlen != 0 && scanned >= maxlen {
            break;
          }
          scanned = scanned.saturating_add(1);
          if page[offset].as_slice() != element {
            continue;
          }
          if skip > 0 {
            skip -= 1;
            continue;
          }
          out.push(begin.saturating_add(offset));
          if !all && out.len() >= want {
            return Ok(out);
          }
        }
        end = begin;
      }
    }
    Ok(out)
  }

  /// `LMOVE`: atomically moves one element between two lists.
  ///
  /// A chunked source or destination only reads and rewrites its boundary
  /// chunk and keeps its version, so moving one element of a huge list never
  /// materializes the interior chunks.
  pub async fn lmove(
    &self,
    src: &[u8],
    dst: &[u8],
    from_left: bool,
    to_left: bool,
  ) -> Result<Option<Vec<u8>>> {
    let side_from = if from_left {
      ListSide::Left
    } else {
      ListSide::Right
    };
    let side_to = if to_left {
      ListSide::Left
    } else {
      ListSide::Right
    };
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let key_li = if src == dst {
      vec![src.to_vec()]
    } else {
      vec![src.to_vec(), dst.to_vec()]
    };
    let (meta_li, expired_li) = self.store.load_meta_view(&ctx.view(), &key_li).await?;
    self.drop_expired(&mut ctx, &expired_li).await?;
    let src_meta = meta_li.first().cloned().flatten();
    let dst_meta = if src == dst {
      src_meta.clone()
    } else {
      meta_li.get(1).cloned().flatten()
    };
    let Some(src_meta) = src_meta else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(None);
    };
    list_check(&src_meta)?;
    if let Some(dst_meta) = &dst_meta {
      list_check(dst_meta)?;
    }
    let src_len = self.list_len_view(&mut ctx, &src_meta).await?;
    if src_len == 0 {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(None);
    }
    let item = if src == dst {
      let move_side = MoveSide {
        from: side_from,
        to: side_to,
      };
      self
        .lmove_self(&mut ctx, src, &src_meta, src_len, move_side)
        .await?
    } else {
      let item = self.lmove_pop(&mut ctx, src, &src_meta, side_from).await?;
      self
        .lmove_push(&mut ctx, dst, dst_meta.as_ref(), side_to, &item)
        .await?;
      item
    };
    self.store.finish_txn(txn, mutation_li).await?;
    self.dispatch_key(dst, 1)?;
    Ok(Some(item))
  }

  /// Rotates one element inside a single list.
  async fn lmove_self(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    len: usize,
    move_side: MoveSide,
  ) -> Result<Vec<u8>> {
    let MoveSide {
      from: side_from,
      to: side_to,
    } = move_side;
    // A same-side move is a no-op and a single element rotates to itself, so
    // both forms are carried by this peek short-circuit; `auto_spin_txn` only
    // takes lists holding two or more elements.
    if side_from == side_to || len == 1 {
      return self.list_peek_one(ctx, meta, side_from).await;
    }
    match meta.encoding_tag() {
      LIST_ENC_CHUNKED => {
        let (head, tail) = head_tail(meta)?;
        let width = chunk_width(meta)?;
        if chunk_seq_of(head, width) == chunk_seq_of(tail - 1, width) {
          let seq = chunk_seq_of(head, width);
          let mut chunk = self
            .list_read_chunk(ctx, meta.version, seq)
            .await?
            .ok_or(Error::CorruptList)?;
          let item = match side_from {
            ListSide::Left => {
              let item = chunk.item_li.pop_front().ok_or(Error::CorruptList)?;
              chunk.item_li.push_back(item.clone());
              item
            }
            ListSide::Right => {
              let item = chunk.item_li.pop_back().ok_or(Error::CorruptList)?;
              chunk.item_li.push_front(item.clone());
              item
            }
          };
          // The rotation rewrites a chunk row without touching the metadata
          // row, so it has to share-lock it against a concurrent `DEL`.
          self.store.share_meta(key, ctx.mutation_li);
          self.list_write_chunk(ctx, meta.version, seq, &chunk)?;
          return Ok(item);
        }
        let (item, bound) = self
          .list_chunk_pop_one(
            ctx,
            meta.version,
            ChunkBound { head, tail, width },
            side_from,
          )
          .await?;
        let bound = self
          .list_chunk_push_one(ctx, meta.version, bound, side_to, &item)
          .await?;
        self.write_list_bounds(ctx, key, meta, bound)?;
        Ok(item)
      }
      LIST_ENC_INLINE => {
        let mut item_li = VecDeque::from(decode_inline_item_li(&meta.ext_header)?);
        let item = match side_from {
          ListSide::Left => {
            let item = item_li.pop_front().ok_or(Error::CorruptList)?;
            item_li.push_back(item.clone());
            item
          }
          ListSide::Right => {
            let item = item_li.pop_back().ok_or(Error::CorruptList)?;
            item_li.push_front(item.clone());
            item
          }
        };
        // `VecDeque` keeps both ends O(1); the rewrite only needs a slice.
        self
          .list_rewrite_txn(ctx, key, meta, item_li.make_contiguous())
          .await?;
        Ok(item)
      }
      LIST_ENC_AUTOID => {
        // Rotate in place: the pop and the push merge their counter deltas into
        // one write and never drop the container, so a same-key `LMOVE` keeps
        // the data and the reported length exact even for a single element.
        self.auto_spin_txn(ctx, key, meta, side_from, side_to).await
      }
      _ => Err(Error::CorruptList),
    }
  }

  /// Removes one element from the source list.
  async fn lmove_pop(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    side: ListSide,
  ) -> Result<Vec<u8>> {
    match meta.encoding_tag() {
      LIST_ENC_CHUNKED => {
        let (head, tail) = head_tail(meta)?;
        let width = chunk_width(meta)?;
        let (item, bound) = self
          .list_chunk_pop_one(ctx, meta.version, ChunkBound { head, tail, width }, side)
          .await?;
        if bound.head >= bound.tail {
          self.store.push_drop(key, meta, ctx.mutation_li).await?;
          self.forget_append(key);
        } else {
          self.write_list_bounds(ctx, key, meta, bound)?;
        }
        Ok(item)
      }
      LIST_ENC_INLINE => {
        let mut item_li = VecDeque::from(decode_inline_item_li(&meta.ext_header)?);
        let item = if side.is_left() {
          item_li.pop_front().ok_or(Error::CorruptList)?
        } else {
          item_li.pop_back().ok_or(Error::CorruptList)?
        };
        if item_li.is_empty() {
          self.store.push_drop(key, meta, ctx.mutation_li).await?;
          self.forget_append(key);
        } else {
          let mut next = meta.clone();
          next.kind = ValkeyType::List;
          next.encoding = LIST_ENC_INLINE;
          next.len_mode = 0;
          next.exact_len = i64::try_from(item_li.len()).map_err(|_| Error::BadCount)?;
          next.ext_header = encode_inline_item_li(item_li.make_contiguous())?;
          self.store.push_meta(key, &next, ctx.mutation_li)?;
        }
        Ok(item)
      }
      LIST_ENC_AUTOID => {
        let mut out = self.auto_pop_txn(ctx, key, meta, side, 1).await?;
        out.pop().ok_or(Error::CorruptList)
      }
      _ => Err(Error::CorruptList),
    }
  }

  /// Appends one element to the destination list.
  async fn lmove_push(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: Option<&ValkeyMeta>,
    side: ListSide,
    item: &[u8],
  ) -> Result<()> {
    let Some(meta) = meta else {
      return self
        .list_store_txn(ctx, key, None, &[item.to_vec()])
        .await
        .map(|_| ());
    };
    match meta.encoding_tag() {
      LIST_ENC_CHUNKED => {
        let (head, tail) = head_tail(meta)?;
        let width = chunk_width(meta)?;
        let bound = self
          .list_chunk_push_one(
            ctx,
            meta.version,
            ChunkBound { head, tail, width },
            side,
            item,
          )
          .await?;
        self.write_list_bounds(ctx, key, meta, bound)
      }
      LIST_ENC_INLINE => {
        let mut item_li = VecDeque::from(decode_inline_item_li(&meta.ext_header)?);
        if side.is_left() {
          item_li.push_front(item.to_vec());
        } else {
          item_li.push_back(item.to_vec());
        }
        let item_slice = item_li.make_contiguous();
        if inline_fits(item_slice, self.inline_max(), self.chunk()) {
          let mut next = meta.clone();
          next.kind = ValkeyType::List;
          next.encoding = LIST_ENC_INLINE;
          next.len_mode = 0;
          next.exact_len = i64::try_from(item_slice.len()).map_err(|_| Error::BadCount)?;
          next.ext_header = encode_inline_item_li(item_slice)?;
          self.store.push_meta(key, &next, ctx.mutation_li)?;
          Ok(())
        } else {
          self
            .list_store_txn(ctx, key, Some(meta), item_slice)
            .await
            .map(|_| ())
        }
      }
      LIST_ENC_AUTOID => self
        .auto_push_txn(ctx, key, meta, side, &[item.to_vec()])
        .await
        .map(|_| ()),
      _ => Err(Error::CorruptList),
    }
  }

  /// Writes the head/tail cursor of a surviving chunked list.
  fn write_list_bounds(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    bound: ChunkBound,
  ) -> Result<()> {
    let span = bound
      .tail
      .checked_sub(bound.head)
      .ok_or(Error::CorruptList)?;
    let mut next = meta.clone();
    next.kind = ValkeyType::List;
    next.exact_len = span;
    set_head_tail(&mut next, bound.head, bound.tail, bound.width)?;
    self.store.push_meta(key, &next, ctx.mutation_li)?;
    Ok(())
  }

  /// Reads the element at one boundary of a list.
  async fn list_peek_one(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    side: ListSide,
  ) -> Result<Vec<u8>> {
    match meta.encoding_tag() {
      LIST_ENC_CHUNKED => {
        let (head, tail) = head_tail(meta)?;
        let width = chunk_width(meta)?;
        let pos = if side.is_left() { head } else { tail - 1 };
        let seq = chunk_seq_of(pos, width);
        let chunk = self
          .list_read_chunk(ctx, meta.version, seq)
          .await?
          .ok_or(Error::CorruptList)?;
        if side.is_left() {
          chunk.item_li.into_iter().next()
        } else {
          chunk.item_li.into_iter().next_back()
        }
        .ok_or(Error::CorruptList)
      }
      LIST_ENC_INLINE => {
        let item_li = decode_inline_item_li(&meta.ext_header)?;
        if side.is_left() {
          item_li.into_iter().next()
        } else {
          item_li.into_iter().next_back()
        }
        .ok_or(Error::CorruptList)
      }
      LIST_ENC_AUTOID => self
        .auto_peek_one(ctx, meta, side)
        .await?
        .ok_or(Error::CorruptList),
      _ => Err(Error::CorruptList),
    }
  }

  /// `LMPOP`: pops from the first non-empty key in argument order.
  pub async fn lmpop(
    &self,
    key_li: &[Vec<u8>],
    from_left: bool,
    count: u64,
  ) -> Result<Option<ListPop>> {
    if count == 0 {
      return Err(Error::BadOption);
    }
    let side = if from_left {
      ListSide::Left
    } else {
      ListSide::Right
    };
    self.list_pop_any(key_li, side, count).await
  }
}

/// Normalizes one index against the current length.
pub(crate) fn normalize_index(index: i64, len: usize) -> Option<usize> {
  let len_i = i64::try_from(len).ok()?;
  let idx = if index < 0 {
    len_i.checked_add(index)?
  } else {
    index
  };
  if idx < 0 || idx >= len_i {
    return None;
  }
  usize::try_from(idx).ok()
}

/// Normalizes an inclusive range to a half-open position pair.
pub(crate) fn normalize_range(start: i64, stop: i64, len: usize) -> Option<(usize, usize)> {
  let len_i = i64::try_from(len).ok()?;
  if len_i == 0 {
    return None;
  }
  let mut begin = if start < 0 { len_i + start } else { start };
  let mut end = if stop < 0 { len_i + stop } else { stop };
  begin = begin.max(0);
  end = end.min(len_i - 1);
  if begin > end || begin >= len_i {
    return None;
  }
  Some((usize::try_from(begin).ok()?, usize::try_from(end + 1).ok()?))
}

struct Removed {
  item_li: Vec<Vec<u8>>,
  cnt: u64,
}

fn remove_match_li(item_li: Vec<Vec<u8>>, count: i64, element: &[u8]) -> Removed {
  let limit = if count == 0 {
    usize::MAX
  } else {
    usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX)
  };
  let from_left = count >= 0;
  let mut kept_li = Vec::with_capacity(item_li.len());
  let mut removed = 0_usize;
  if from_left {
    for item in item_li {
      if removed < limit && item.as_slice() == element {
        removed += 1;
      } else {
        kept_li.push(item);
      }
    }
  } else {
    for item in item_li.into_iter().rev() {
      if removed < limit && item.as_slice() == element {
        removed += 1;
      } else {
        kept_li.push(item);
      }
    }
    kept_li.reverse();
  }
  Removed {
    item_li: kept_li,
    cnt: u64::try_from(removed).unwrap_or(u64::MAX),
  }
}

/// Options of one paged `LPOS` scan.
struct LposArgs<'a> {
  /// Element to match.
  element: &'a [u8],
  /// One-based rank; a negative value scans from the tail.
  rank: i64,
  /// Requested match count; `Some(0)` returns every match.
  count: Option<usize>,
  /// Maximum number of elements to visit; zero means unlimited.
  maxlen: usize,
}

fn lpos_scan(
  item_li: &[Vec<u8>],
  element: &[u8],
  rank: i64,
  count: Option<usize>,
  maxlen: usize,
) -> Vec<usize> {
  let all = count == Some(0);
  let want = count.unwrap_or(1);
  let limit = usize::try_from(rank.unsigned_abs()).unwrap_or(usize::MAX);
  let mut skip = limit.saturating_sub(1);
  let mut seen = 0_usize;
  let mut out = Vec::new();
  let len = item_li.len();
  let step_li: Vec<usize> = if rank > 0 {
    (0..len).collect()
  } else {
    (0..len).rev().collect()
  };
  for (scanned, idx) in step_li.into_iter().enumerate() {
    if maxlen != 0 && scanned >= maxlen {
      break;
    }
    let Some(item) = item_li.get(idx) else {
      continue;
    };
    if item.as_slice() != element {
      continue;
    }
    if skip > 0 {
      skip -= 1;
      continue;
    }
    out.push(idx);
    seen += 1;
    if !all && seen >= want {
      break;
    }
  }
  out
}
