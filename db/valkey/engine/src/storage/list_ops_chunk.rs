//! Outline chunk-level mutation and location helpers for `list_ops`.

use anydb_spi_kv::{KvStore, KvTxn};

use super::{
  Batch, Failure, Result,
  list::{ListHead, can_fit_chunk, chunk_key, decode_chunk, encode_chunk, remaining_payload_bytes},
};

pub(super) type ChunkPos = (u64, Vec<Vec<u8>>, usize);

fn pack_items_into_chunks(items: &[Vec<u8>]) -> Result<Vec<Vec<u8>>> {
  let mut chunks = Vec::new();
  let mut start = 0_usize;
  let mut payload = 0_usize;
  for (i, item) in items.iter().enumerate() {
    let cur_cnt = i - start;
    if cur_cnt > 0 && !can_fit_chunk(cur_cnt, payload, item.len()) {
      let encoded = encode_chunk(cur_cnt, payload, items[start..i].iter().map(Vec::as_slice))?;
      chunks.push(encoded);
      start = i;
      payload = 0;
    }
    payload = payload.checked_add(item.len()).ok_or(Failure::Storage)?;
  }
  if start < items.len() {
    let encoded = encode_chunk(
      items.len() - start,
      payload,
      items[start..].iter().map(Vec::as_slice),
    )?;
    chunks.push(encoded);
  }
  Ok(chunks)
}

fn step_chunk_idx(idx: u64, reverse: bool) -> Result<u64> {
  if reverse {
    idx.checked_sub(1).ok_or(Failure::Storage)
  } else {
    idx.checked_add(1).ok_or(Failure::Storage)
  }
}

pub(super) fn remove_matching(
  items: &mut Vec<Vec<u8>>,
  target: &[u8],
  reverse: bool,
  remaining: &mut Option<u64>,
) -> Result<u64> {
  if reverse {
    items.reverse();
  }
  let mut removed = 0_u64;
  let mut rem = *remaining;
  items.retain(|item| {
    if rem.is_some_and(|r| r == 0) || item.as_slice() != target {
      return true;
    }
    removed += 1;
    if let Some(r) = &mut rem {
      *r -= 1;
    }
    false
  });
  if reverse {
    items.reverse();
  }
  *remaining = rem;
  Ok(removed)
}

pub(super) fn encode_non_empty_chunk(items: &[Vec<u8>]) -> Result<Vec<u8>> {
  let payload = remaining_payload_bytes(items)?;
  encode_chunk(items.len(), payload, items.iter().map(Vec::as_slice))
}

impl<'a, K: KvStore> Batch<'a, K> {
  pub(super) async fn lrem_pass(
    &mut self,
    k: &[u8],
    head: &mut ListHead,
    target: &[u8],
    spec: (bool, Option<u64>),
  ) -> Result<u64> {
    let (reverse, mut remaining) = spec;
    let mut removed = 0_u64;
    let mut kept_range: Option<(u64, u64)> = None;
    let (start_idx, end_idx) = if reverse {
      (head.tail_chunk, head.head_chunk)
    } else {
      (head.head_chunk, head.tail_chunk)
    };
    let mut read_idx = start_idx;
    loop {
      if remaining.is_some_and(|r| r == 0) {
        let Some((first, last)) = kept_range else {
          kept_range = Some(if reverse {
            (end_idx, read_idx)
          } else {
            (read_idx, end_idx)
          });
          break;
        };
        let next = step_chunk_idx(if reverse { first } else { last }, reverse)?;
        if next == read_idx {
          kept_range = Some(if reverse {
            (end_idx, last)
          } else {
            (first, end_idx)
          });
          break;
        }
        let raw = self.load_raw_chunk(k, head.instance, read_idx).await?;
        self.put(chunk_key(k, head.instance, next), raw)?;
        kept_range = Some(if reverse { (next, last) } else { (first, next) });
      } else {
        let raw = self.load_raw_chunk(k, head.instance, read_idx).await?;
        let (mut items, _) = decode_chunk(&raw)?;
        let delta = remove_matching(&mut items, target, reverse, &mut remaining)?;
        removed = removed.checked_add(delta).ok_or(Failure::Storage)?;
        head.len = head.len.checked_sub(delta).ok_or(Failure::Storage)?;
        if !items.is_empty() {
          let dst = match kept_range {
            None => {
              kept_range = Some((read_idx, read_idx));
              read_idx
            }
            Some((first, last)) => {
              let next = step_chunk_idx(if reverse { first } else { last }, reverse)?;
              kept_range = Some(if reverse { (next, last) } else { (first, next) });
              next
            }
          };
          if delta > 0 {
            self.put(
              chunk_key(k, head.instance, dst),
              encode_non_empty_chunk(&items)?,
            )?;
          } else if dst != read_idx {
            self.put(chunk_key(k, head.instance, dst), raw)?;
          }
        }
      }
      if read_idx == end_idx {
        break;
      }
      read_idx = step_chunk_idx(read_idx, reverse)?;
    }
    if removed == 0 {
      return Ok(0);
    }
    self.finalize_compaction(k, head, kept_range)?;
    Ok(removed)
  }

  pub(super) fn finalize_compaction(
    &mut self,
    k: &[u8],
    head: &mut ListHead,
    kept_range: Option<(u64, u64)>,
  ) -> Result<()> {
    if head.len == 0 {
      self.delete_chunk_span(k, head.instance, head.head_chunk, head.tail_chunk)?;
      self.delete_main_key(k.to_vec(), head.expiry)?;
      return Ok(());
    }
    let (new_head, new_tail) = kept_range.ok_or(Failure::Storage)?;
    if new_head > head.head_chunk {
      self.delete_chunk_span(k, head.instance, head.head_chunk, new_head - 1)?;
    }
    if new_tail < head.tail_chunk {
      self.delete_chunk_span(k, head.instance, new_tail + 1, head.tail_chunk)?;
    }
    head.head_chunk = new_head;
    head.tail_chunk = new_tail;
    self.put_list_head(k.to_vec(), head)
  }

  async fn load_raw_chunk(&self, k: &[u8], instance: u128, idx: u64) -> Result<Vec<u8>> {
    let key = chunk_key(k, instance, idx);
    self.txn.get(&key, None).await?.ok_or(Failure::Storage)
  }

  pub(super) fn delete_chunk_span(
    &mut self,
    k: &[u8],
    instance: u128,
    start: u64,
    end: u64,
  ) -> Result<()> {
    let mut idx = start;
    loop {
      self.delete(chunk_key(k, instance, idx))?;
      if idx == end {
        break;
      }
      idx = idx.checked_add(1).ok_or(Failure::Storage)?;
    }
    Ok(())
  }

  pub(super) async fn locate_chunk_pos(
    &self,
    k: &[u8],
    head: &ListHead,
    target: u64,
  ) -> Result<ChunkPos> {
    let tail_dist = head
      .len
      .checked_sub(1)
      .and_then(|last| last.checked_sub(target))
      .ok_or(Failure::Storage)?;
    if target <= tail_dist {
      self.locate_chunk_forward(k, head, target).await
    } else {
      self.locate_chunk_backward(k, head, target).await
    }
  }

  pub(super) async fn locate_chunk_forward(
    &self,
    k: &[u8],
    head: &ListHead,
    target: u64,
  ) -> Result<ChunkPos> {
    let mut offset = 0_u64;
    let mut idx = head.head_chunk;
    loop {
      let (items, _) = self.load_list_chunk(k, head.instance, idx).await?;
      let chunk_end = offset
        .checked_add(items.len() as u64)
        .ok_or(Failure::Storage)?;
      if chunk_end > head.len {
        return Err(Failure::Storage);
      }
      if target < chunk_end {
        let local = usize::try_from(target - offset).map_err(|_| Failure::Storage)?;
        return Ok((idx, items, local));
      }
      offset = chunk_end;
      if idx == head.tail_chunk {
        return Err(Failure::Storage);
      }
      idx = idx.checked_add(1).ok_or(Failure::Storage)?;
    }
  }

  pub(super) async fn locate_chunk_backward(
    &self,
    k: &[u8],
    head: &ListHead,
    target: u64,
  ) -> Result<ChunkPos> {
    let tail_dist = head
      .len
      .checked_sub(1)
      .and_then(|last| last.checked_sub(target))
      .ok_or(Failure::Storage)?;
    let mut tail_skip = 0_u64;
    let mut idx = head.tail_chunk;
    loop {
      let (items, _) = self.load_list_chunk(k, head.instance, idx).await?;
      let chunk_tail_end = tail_skip
        .checked_add(items.len() as u64)
        .ok_or(Failure::Storage)?;
      if chunk_tail_end > head.len {
        return Err(Failure::Storage);
      }
      if tail_dist < chunk_tail_end {
        let chunk_start = head
          .len
          .checked_sub(chunk_tail_end)
          .ok_or(Failure::Storage)?;
        let local = usize::try_from(target - chunk_start).map_err(|_| Failure::Storage)?;
        return Ok((idx, items, local));
      }
      tail_skip = chunk_tail_end;
      if idx == head.head_chunk {
        return Err(Failure::Storage);
      }
      idx = idx.checked_sub(1).ok_or(Failure::Storage)?;
    }
  }

  /// Replaces one chunk's items while preserving chunk size and contiguity invariants.
  ///
  /// Returns `true` when `head.head_chunk` or `head.tail_chunk` changed.
  pub(super) async fn replace_chunk_items(
    &mut self,
    k: &[u8],
    head: &mut ListHead,
    idx: u64,
    items: &[Vec<u8>],
  ) -> Result<bool> {
    let repl = pack_items_into_chunks(items)?;
    let mut iter = repl.into_iter();
    if iter.len() == 1 {
      let bytes = iter.next().ok_or(Failure::Storage)?;
      self.put(chunk_key(k, head.instance, idx), bytes)?;
      return Ok(false);
    }
    let extra = u64::try_from(iter.len().checked_sub(1).ok_or(Failure::Storage)?)
      .map_err(|_| Failure::Storage)?;
    let left_cnt = idx.checked_sub(head.head_chunk).ok_or(Failure::Storage)?;
    let right_cnt = head.tail_chunk.checked_sub(idx).ok_or(Failure::Storage)?;
    let can_left = head.head_chunk.checked_sub(extra).is_some();
    let can_right = head.tail_chunk.checked_add(extra).is_some();
    let shift_left = if can_left && can_right {
      left_cnt <= right_cnt
    } else {
      can_left
    };
    if shift_left {
      let new_head = head.head_chunk.checked_sub(extra).ok_or(Failure::Storage)?;
      let mut c = head.head_chunk;
      while c < idx {
        let raw = self.load_raw_chunk(k, head.instance, c).await?;
        self.put(chunk_key(k, head.instance, c - extra), raw)?;
        c = c.checked_add(1).ok_or(Failure::Storage)?;
      }
      let base = idx.checked_sub(extra).ok_or(Failure::Storage)?;
      for (offset, bytes) in iter.enumerate() {
        let dst = base.checked_add(offset as u64).ok_or(Failure::Storage)?;
        self.put(chunk_key(k, head.instance, dst), bytes)?;
      }
      head.head_chunk = new_head;
      return Ok(true);
    }
    if !can_right {
      return Err(Failure::Storage);
    }
    let new_tail = head.tail_chunk.checked_add(extra).ok_or(Failure::Storage)?;
    let mut c = head.tail_chunk;
    while c > idx {
      let raw = self.load_raw_chunk(k, head.instance, c).await?;
      self.put(chunk_key(k, head.instance, c + extra), raw)?;
      c = c.checked_sub(1).ok_or(Failure::Storage)?;
    }
    for (offset, bytes) in iter.enumerate() {
      let dst = idx.checked_add(offset as u64).ok_or(Failure::Storage)?;
      self.put(chunk_key(k, head.instance, dst), bytes)?;
    }
    head.tail_chunk = new_tail;
    Ok(true)
  }
}
