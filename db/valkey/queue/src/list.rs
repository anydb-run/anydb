//! Chunked signed-sequence lists over inline metadata and versioned chunks.
//!
//! Positions are signed `i64`: a chunk covers `[seq * width, seq * width +
//! width)` and its key carries the order-preserving [`crate::encode_i64`] of
//! `seq`. Small lists stay inline in the metadata row; a larger list promotes
//! once to versioned chunk rows. Every mutation reads and writes through one
//! optimistic transaction, so a concurrent writer of the same key conflicts
//! instead of losing an update.

use anydb_kv::KvClient;
use anydb_valkey_store::{ValkeyMeta, ValkeyType};

use crate::{
  cfg::{LIST_ENC_AUTOID, LIST_ENC_CHUNKED, LIST_ENC_INLINE},
  engine::{TxnCtx, ValkeyQueue, View},
  error::{Error, Result},
};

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

/// Position head and tail of one chunked list.
pub(crate) fn head_tail(meta: &ValkeyMeta) -> Result<(i64, i64)> {
  if meta.ext_header.len() != 16 {
    return Err(Error::CorruptList);
  }
  let head = raw_i64(meta.ext_header.get(..8).ok_or(Error::CorruptList)?)?;
  let tail = raw_i64(meta.ext_header.get(8..16).ok_or(Error::CorruptList)?)?;
  if head > tail {
    return Err(Error::CorruptList);
  }
  Ok((head, tail))
}

fn raw_i64(raw: &[u8]) -> Result<i64> {
  let arr: [u8; 8] = raw.try_into().map_err(|_| Error::CorruptList)?;
  Ok(i64::from_be_bytes(arr))
}

/// Stores the head and tail of one chunked list.
pub(crate) fn set_head_tail(meta: &mut ValkeyMeta, head: i64, tail: i64) {
  let mut ext = Vec::with_capacity(16);
  ext.extend_from_slice(&head.to_be_bytes());
  ext.extend_from_slice(&tail.to_be_bytes());
  meta.ext_header = ext;
}

/// Serialized byte count of one inline list payload.
pub(crate) fn inline_len(item_li: &[Vec<u8>]) -> usize {
  item_li.iter().fold(4_usize, |acc, item| {
    acc.saturating_add(4).saturating_add(item.len())
  })
}

/// Whether one list still fits inline.
pub(crate) fn inline_fits(item_li: &[Vec<u8>], inline_max: usize, chunk: i64) -> bool {
  item_li.len() <= usize::try_from(chunk).unwrap_or(0) && inline_len(item_li) <= inline_max
}

impl<B: KvClient + 'static> ValkeyQueue<B> {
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
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let meta = self.list_load_meta(&mut ctx, key).await?;
    let len = match &meta {
      Some(meta) => self.list_len_view(&mut ctx, meta).await?,
      None => 0,
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(u64::try_from(len).unwrap_or(u64::MAX))
  }

  /// `LINDEX`: element at a positive or negative index.
  pub async fn lindex(&self, key: &[u8], index: i64) -> Result<Option<Vec<u8>>> {
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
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
    self.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// `LRANGE`: inclusive range with negative index support.
  pub async fn lrange(&self, key: &[u8], start: i64, stop: i64) -> Result<Vec<Vec<u8>>> {
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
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
    self.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// `LSET`: overwrites one element.
  pub async fn lset(&self, key: &[u8], index: i64, value: &[u8]) -> Result<bool> {
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let Some(meta) = self.list_load_meta(&mut ctx, key).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    };
    let len = self.list_len_view(&mut ctx, &meta).await?;
    let Some(idx) = normalize_index(index, len) else {
      return Err(Error::BadIndex);
    };
    self.list_set(&mut ctx, key, &meta, idx, value).await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(true)
  }

  /// `LTRIM`: keeps the inclusive range and discards everything else.
  pub async fn ltrim(&self, key: &[u8], start: i64, stop: i64) -> Result<()> {
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let Some(meta) = self.list_load_meta(&mut ctx, key).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    };
    let len = self.list_len_view(&mut ctx, &meta).await?;
    let item_li = match normalize_range(start, stop, len) {
      Some((begin, end)) => self.list_read_range(&mut ctx, &meta, begin, end).await?,
      None => Vec::new(),
    };
    self
      .list_rewrite_txn(&mut ctx, key, &meta, &item_li)
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    self.dispatch_key(key, 1);
    Ok(())
  }

  /// `LINSERT`: inserts before or after the first pivot occurrence.
  pub async fn linsert(&self, key: &[u8], before: bool, pivot: &[u8], value: &[u8]) -> Result<i64> {
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let Some(meta) = self.list_load_meta(&mut ctx, key).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(-1);
    };
    let mut item_li = self.list_read_all(&mut ctx, &meta).await?;
    let Some(pos) = item_li.iter().position(|item| item.as_slice() == pivot) else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    let at = if before { pos } else { pos + 1 };
    item_li.insert(at, value.to_vec());
    let len = self
      .list_rewrite_txn(&mut ctx, key, &meta, &item_li)
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    self.dispatch_key(key, 1);
    Ok(i64::try_from(len).unwrap_or(i64::MAX))
  }

  /// `LREM`: removes matching elements and returns the removed count.
  pub async fn lrem(&self, key: &[u8], count: i64, element: &[u8]) -> Result<u64> {
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let Some(meta) = self.list_load_meta(&mut ctx, key).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    let item_li = self.list_read_all(&mut ctx, &meta).await?;
    let removed = remove_matches(item_li, count, element);
    self
      .list_rewrite_txn(&mut ctx, key, &meta, &removed.item_li)
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    self.dispatch_key(key, 1);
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
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let Some(meta) = self.list_load_meta(&mut ctx, key).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(Vec::new());
    };
    let item_li = self.list_read_all(&mut ctx, &meta).await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(lpos_scan(&item_li, element, rank, count, maxlen))
  }

  /// `LMOVE`: atomically moves one element between two lists.
  pub async fn lmove(
    &self,
    src: &[u8],
    dst: &[u8],
    from_left: bool,
    to_left: bool,
  ) -> Result<Option<Vec<u8>>> {
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let key_li = if src == dst {
      vec![src.to_vec()]
    } else {
      vec![src.to_vec(), dst.to_vec()]
    };
    let (meta_li, expired_li) = self.load_meta_view(ctx.view, &key_li).await?;
    self.drop_expired(&expired_li, ctx.mutation_li)?;
    let src_meta = meta_li.first().cloned().flatten();
    let dst_meta = meta_li.get(1).cloned().flatten();
    let Some(src_meta) = src_meta else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(None);
    };
    list_check(&src_meta)?;
    let mut src_item_li = self.list_read_all(&mut ctx, &src_meta).await?;
    if src_item_li.is_empty() {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(None);
    }
    let item = if from_left {
      src_item_li.remove(0)
    } else {
      src_item_li.pop().ok_or(Error::CorruptList)?
    };
    if src == dst {
      let at = if to_left { 0 } else { src_item_li.len() };
      src_item_li.insert(at, item.clone());
      self
        .list_rewrite_txn(&mut ctx, src, &src_meta, &src_item_li)
        .await?;
    } else {
      self
        .list_rewrite_txn(&mut ctx, src, &src_meta, &src_item_li)
        .await?;
      let mut dst_item_li = match &dst_meta {
        Some(meta) => {
          list_check(meta)?;
          self.list_read_all(&mut ctx, meta).await?
        }
        None => Vec::new(),
      };
      let at = if to_left { 0 } else { dst_item_li.len() };
      dst_item_li.insert(at, item.clone());
      self
        .list_store_txn(&mut ctx, dst, dst_meta.as_ref(), &dst_item_li)
        .await?;
    }
    self.finish_txn(txn, mutation_li).await?;
    self.dispatch_key(dst, 1);
    Ok(Some(item))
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

fn remove_matches(item_li: Vec<Vec<u8>>, count: i64, element: &[u8]) -> Removed {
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
