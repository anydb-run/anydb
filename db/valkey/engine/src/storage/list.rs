//! Bounded-chunk list storage and transactional command execution.

use anydb_spi_kv::{KvStore, KvTxn};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;

use super::{
  Batch, Failure, INSTANCE_ID_LEN, Result, SYNTAX, TAG_LIST, WRONGTYPE,
  collection::ListCmd,
  count_reply,
  expire_index::IndexTarget,
  inline_pack::{
    ENC_INLINE, ENC_OUTLINE, INLINE_MAX_LEN, decode_inline_list, inline_list_pop_many,
    inline_list_pop_one, inline_list_push, try_encode_inline_list,
  },
  inline_state::ListState,
  instance_subkey, number, pack_tag, split,
};

/// Domain byte separating list chunk subkeys from ordinary user keys.
pub(super) const LIST_SUBKEY_TAG: u8 = b'L';
/// Fixed list header body: 1-byte encoding tag, 16-byte instance id, plus length, head, and tail chunk indices.
pub(super) const LIST_HEAD_LEN: usize = 1 + INSTANCE_ID_LEN + 24;
/// Start both ends in the middle of `u64` space so left and right growth never shift indices.
const LIST_HEAD_BASE: u64 = 1_u64 << 63;
/// Maximum elements kept inside one normal list chunk.
const LIST_CHUNK_MAX_ITEMS: usize = 64;
/// Maximum combined element payload bytes kept inside one normal list chunk.
const LIST_CHUNK_MAX_BYTES: usize = 16 * 1024;
/// Length prefix size (bytes) stored before each element in a chunk payload.
const LIST_ITEM_LEN_BYTES: usize = 4;

/// Live metadata for a chunked list stored in the main key value.
#[derive(Clone, Copy)]
pub(super) struct ListHead {
  pub(super) expiry: u64,
  pub(super) instance: u128,
  pub(super) len: u64,
  pub(super) head_chunk: u64,
  pub(super) tail_chunk: u64,
}

pub(super) type ChunkData = (Vec<Vec<u8>>, usize);

fn encode_list_head(head: &ListHead) -> [u8; LIST_HEAD_LEN] {
  let mut out = [0_u8; LIST_HEAD_LEN];
  out[0] = ENC_OUTLINE;
  out[1..17].copy_from_slice(&head.instance.to_le_bytes());
  out[17..25].copy_from_slice(&head.len.to_le_bytes());
  out[25..33].copy_from_slice(&head.head_chunk.to_le_bytes());
  out[33..41].copy_from_slice(&head.tail_chunk.to_le_bytes());
  out
}

fn take_chunk_bytes<const N: usize>(raw: &[u8], at: &mut usize) -> Result<[u8; N]> {
  let end = (*at).checked_add(N).ok_or(Failure::Storage)?;
  let slice = raw.get(*at..end).ok_or(Failure::Storage)?;
  *at = end;
  slice.try_into().map_err(|_| Failure::Storage)
}

pub(super) fn decode_list_head(expiry: u64, body: &[u8]) -> Result<ListHead> {
  if body.len() != LIST_HEAD_LEN || body.first().copied() != Some(ENC_OUTLINE) {
    return Err(Failure::Storage);
  }
  let mut at = 1_usize;
  let instance = u128::from_le_bytes(take_chunk_bytes::<16>(body, &mut at)?);
  let len = u64::from_le_bytes(take_chunk_bytes::<8>(body, &mut at)?);
  let head_chunk = u64::from_le_bytes(take_chunk_bytes::<8>(body, &mut at)?);
  let tail_chunk = u64::from_le_bytes(take_chunk_bytes::<8>(body, &mut at)?);
  if len == 0 || head_chunk > tail_chunk {
    return Err(Failure::Storage);
  }
  Ok(ListHead {
    expiry,
    instance,
    len,
    head_chunk,
    tail_chunk,
  })
}

pub(super) fn chunk_key(key: &[u8], instance: u128, idx: u64) -> Vec<u8> {
  // Encode chunk index big-endian so lexicographic subkey order matches list order.
  instance_subkey(key, LIST_SUBKEY_TAG, instance, &idx.to_be_bytes())
}

pub(super) fn can_fit_chunk(item_cnt: usize, payload_bytes: usize, add_bytes: usize) -> bool {
  // Oversized items exceed `LIST_CHUNK_MAX_BYTES`, so they never join an existing
  // chunk and subsequent items never join an existing oversized chunk.
  item_cnt < LIST_CHUNK_MAX_ITEMS
    && payload_bytes
      .checked_add(add_bytes)
      .is_some_and(|total| total <= LIST_CHUNK_MAX_BYTES)
}

pub(super) fn encode_chunk<'a>(
  count: usize,
  payload_bytes: usize,
  items: impl IntoIterator<Item = &'a [u8]>,
) -> Result<Vec<u8>> {
  if count == 0 {
    return Err(Failure::Storage);
  }
  let count_u32 = u32::try_from(count).map_err(|_| Failure::Storage)?;
  let total = LIST_ITEM_LEN_BYTES
    .checked_add(
      count
        .checked_mul(LIST_ITEM_LEN_BYTES)
        .ok_or(Failure::Storage)?,
    )
    .and_then(|n| n.checked_add(payload_bytes))
    .ok_or(Failure::Storage)?;
  let mut out = Vec::with_capacity(total);
  out.extend_from_slice(&count_u32.to_le_bytes());
  let mut written = 0_usize;
  for item in items {
    let len_u32 = u32::try_from(item.len()).map_err(|_| Failure::Storage)?;
    out.extend_from_slice(&len_u32.to_le_bytes());
    out.extend_from_slice(item);
    written = written.checked_add(1).ok_or(Failure::Storage)?;
  }
  if written != count || out.len() != total {
    return Err(Failure::Storage);
  }
  Ok(out)
}

pub(super) fn decode_chunk(raw: &[u8]) -> Result<ChunkData> {
  let mut at = 0_usize;
  let count = u32::from_le_bytes(take_chunk_bytes::<4>(raw, &mut at)?) as usize;
  if count == 0 || count > raw.len() / LIST_ITEM_LEN_BYTES {
    return Err(Failure::Storage);
  }
  let mut items = Vec::with_capacity(count.min(LIST_CHUNK_MAX_ITEMS));
  let mut payload_bytes = 0_usize;
  for _ in 0..count {
    let len = u32::from_le_bytes(take_chunk_bytes::<4>(raw, &mut at)?) as usize;
    let end = at.checked_add(len).ok_or(Failure::Storage)?;
    let bytes = raw.get(at..end).ok_or(Failure::Storage)?;
    at = end;
    payload_bytes = payload_bytes.checked_add(len).ok_or(Failure::Storage)?;
    items.push(bytes.to_vec());
  }
  if at != raw.len() {
    return Err(Failure::Storage);
  }
  Ok((items, payload_bytes))
}

pub(super) fn list_range_bounds(len: u64, start: i64, stop: i64) -> Option<(u64, u64)> {
  if len == 0 {
    return None;
  }
  let len_i = i64::try_from(len).ok()?;
  let norm = |idx: i64| {
    if idx < 0 {
      len_i.saturating_add(idx)
    } else {
      idx
    }
  };
  let start = norm(start).max(0);
  let stop = norm(stop).min(len_i - 1);
  if start <= stop && start < len_i && stop >= 0 {
    Some((u64::try_from(start).ok()?, u64::try_from(stop).ok()?))
  } else {
    None
  }
}

pub(super) fn remaining_payload_bytes(items: &[Vec<u8>]) -> Result<usize> {
  items.iter().try_fold(0_usize, |acc, item| {
    acc.checked_add(item.len()).ok_or(Failure::Storage)
  })
}

pub(super) fn fresh_list_head(expiry: u64, instance: u128) -> ListHead {
  ListHead {
    expiry,
    instance,
    len: 0,
    head_chunk: LIST_HEAD_BASE,
    tail_chunk: LIST_HEAD_BASE,
  }
}

impl<'a, K: KvStore> Batch<'a, K> {
  pub(super) async fn list(
    &mut self,
    cmd: ListCmd,
    k: Vec<u8>,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    match cmd {
      ListCmd::Lpush | ListCmd::Rpush => {
        self.push_list(k, matches!(cmd, ListCmd::Lpush), args).await
      }
      ListCmd::Lpop | ListCmd::Rpop => {
        self
          .pop_list_fast(k, matches!(cmd, ListCmd::Lpop), args)
          .await
      }
      ListCmd::Lrange => {
        let state = self.load_list_state(&k).await?;
        let start = number::<i64>(args.get(1).ok_or(SYNTAX)?.as_bytes())?;
        let stop = number::<i64>(args.get(2).ok_or(SYNTAX)?.as_bytes())?;
        match state {
          None => Ok(Reply::Array(Vec::new())),
          Some(ListState::Inline { items, .. }) => {
            let Some((start, stop)) = list_range_bounds(items.len() as u64, start, stop) else {
              return Ok(Reply::Array(Vec::new()));
            };
            let lo = usize::try_from(start).map_err(|_| Failure::Storage)?;
            let hi = usize::try_from(stop).map_err(|_| Failure::Storage)?;
            Ok(Reply::Array(
              items
                .into_iter()
                .skip(lo)
                .take(hi - lo + 1)
                .map(Reply::Bulk)
                .collect(),
            ))
          }
          Some(ListState::Outline(head)) => {
            let Some((start, stop)) = list_range_bounds(head.len, start, stop) else {
              return Ok(Reply::Array(Vec::new()));
            };
            self.lrange_list(&k, &head, start, stop).await
          }
        }
      }
      ListCmd::Llen => {
        let len = match self.load_list_state(&k).await? {
          None => 0_u64,
          Some(ListState::Inline { items, .. }) => items.len() as u64,
          Some(ListState::Outline(head)) => head.len,
        };
        Ok(Reply::Integer(
          i64::try_from(len).map_err(|_| Failure::Storage)?,
        ))
      }
    }
  }

  async fn push_list(&mut self, k: Vec<u8>, left: bool, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() < 2 {
      return Err(SYNTAX);
    }
    let raw_opt = self.txn.get(&k, None).await?;
    let live = match raw_opt.as_deref().map(split).transpose()? {
      Some((expiry, ..)) if expiry != 0 && expiry <= self.now => None,
      Some((_, tag, _)) if tag != TAG_LIST => return Err(WRONGTYPE),
      other => other,
    };
    match live {
      None => {
        let iter = args[1..].iter().map(CmdArg::as_bytes);
        if let Some(pushed) = inline_list_push(None, left, iter)? {
          self.put(k, pack_tag(TAG_LIST, &pushed.encoded, 0))?;
          return count_reply(pushed.len);
        }
        let mut head = fresh_list_head(0, self.next_instance_id()?);
        let iter = args[1..].iter().map(CmdArg::as_bytes);
        if left {
          self.push_chunks_left(&k, &mut head, None, iter)?;
        } else {
          self.push_chunks_right(&k, &mut head, None, iter)?;
        }
        self.put_list_head(k, &head)?;
        Ok(Reply::Integer(
          i64::try_from(head.len).map_err(|_| Failure::Storage)?,
        ))
      }
      Some((expiry, _, body)) if body.first().copied() == Some(ENC_INLINE) => {
        let iter = args[1..].iter().map(CmdArg::as_bytes);
        if let Some(pushed) = inline_list_push(Some(body), left, iter)? {
          self.save_inline_body(k, TAG_LIST, expiry, &pushed.encoded)?;
          return count_reply(pushed.len);
        }
        let mut items = decode_inline_list(body)?;
        if left {
          let mut next = Vec::with_capacity(
            items
              .len()
              .checked_add(args.len() - 1)
              .ok_or(Failure::Storage)?,
          );
          next.extend(args[1..].iter().rev().map(|a| a.as_bytes().to_vec()));
          next.extend(items);
          items = next;
        } else {
          items.extend(args[1..].iter().map(|a| a.as_bytes().to_vec()));
        }
        let new_len = i64::try_from(items.len()).map_err(|_| Failure::Storage)?;
        self.save_list_items(k, expiry, items)?;
        Ok(Reply::Integer(new_len))
      }
      Some((expiry, _, body)) => {
        let mut head = decode_list_head(expiry, body)?;
        let idx = if left {
          head.head_chunk
        } else {
          head.tail_chunk
        };
        let existing = self.load_list_chunk(&k, head.instance, idx).await?;
        let iter = args[1..].iter().map(CmdArg::as_bytes);
        if left {
          self.push_chunks_left(&k, &mut head, Some(existing), iter)?;
        } else {
          self.push_chunks_right(&k, &mut head, Some(existing), iter)?;
        }
        self.put_list_head(k, &head)?;
        Ok(Reply::Integer(
          i64::try_from(head.len).map_err(|_| Failure::Storage)?,
        ))
      }
    }
  }

  async fn pop_list_fast(&mut self, k: Vec<u8>, left: bool, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() > 2 {
      return Err(SYNTAX);
    }
    let count = if args.len() == 2 {
      Some(number::<u64>(args[1].as_bytes())?)
    } else {
      None
    };
    let raw_opt = self.txn.get(&k, None).await?;
    let live = match raw_opt.as_deref().map(split).transpose()? {
      Some((expiry, ..)) if expiry != 0 && expiry <= self.now => None,
      Some((_, tag, _)) if tag != TAG_LIST => return Err(WRONGTYPE),
      other => other,
    };
    let Some((expiry, _, body)) = live else {
      return Ok(if count.is_some() {
        Reply::NullArray
      } else {
        Reply::NullBulk
      });
    };
    if body.first().copied() == Some(ENC_INLINE) {
      let (reply, rem) = match count {
        Some(0) => return Ok(Reply::Array(Vec::new())),
        Some(cnt) => {
          let take = usize::from(
            u8::try_from(cnt.min(INLINE_MAX_LEN as u64)).map_err(|_| Failure::Storage)?,
          );
          let res = inline_list_pop_many(body, left, take)?;
          let reply = Reply::Array(
            res
              .items
              .into_iter()
              .map(|b| Reply::Bulk(b.to_vec()))
              .collect(),
          );
          (reply, res.rem)
        }
        None => {
          let res = inline_list_pop_one(body, left)?;
          (Reply::Bulk(res.item.to_vec()), res.rem)
        }
      };
      match rem {
        Some(encoded) => self.save_inline_body(k, TAG_LIST, expiry, &encoded)?,
        None => {
          self.delete_expire_index(&k, expiry)?;
          self.delete(k)?;
        }
      }
      return Ok(reply);
    }
    let head = decode_list_head(expiry, body)?;
    self.pop_list_outline(k, head, left, count).await
  }

  pub(super) fn put_list_head(&mut self, k: Vec<u8>, head: &ListHead) -> Result<()> {
    let body = encode_list_head(head);
    self.put(k, pack_tag(TAG_LIST, &body, head.expiry))
  }

  pub(super) async fn load_list_chunk(
    &self,
    k: &[u8],
    instance: u128,
    idx: u64,
  ) -> Result<ChunkData> {
    let key = chunk_key(k, instance, idx);
    let raw = self.txn.get(&key, None).await?.ok_or(Failure::Storage)?;
    decode_chunk(&raw)
  }

  pub(super) fn push_chunks_right<'b>(
    &mut self,
    k: &[u8],
    head: &mut ListHead,
    mut existing: Option<ChunkData>,
    items: impl IntoIterator<Item = &'b [u8]>,
  ) -> Result<()> {
    let mut appended: Vec<&'b [u8]> = Vec::new();
    let mut appended_bytes = 0_usize;
    for item in items {
      let existing_cnt = existing.as_ref().map_or(0, |(v, _)| v.len());
      let existing_bytes = existing.as_ref().map_or(0, |(_, b)| *b);
      let cur_cnt = existing_cnt
        .checked_add(appended.len())
        .ok_or(Failure::Storage)?;
      let cur_bytes = existing_bytes
        .checked_add(appended_bytes)
        .ok_or(Failure::Storage)?;
      if cur_cnt > 0 && !can_fit_chunk(cur_cnt, cur_bytes, item.len()) {
        // Avoid rewriting an untouched full or oversized boundary chunk.
        if !appended.is_empty() {
          let bytes = encode_chunk(
            cur_cnt,
            cur_bytes,
            existing
              .iter()
              .flat_map(|(v, _)| v.iter().map(Vec::as_slice))
              .chain(appended.iter().copied()),
          )?;
          self.put(chunk_key(k, head.instance, head.tail_chunk), bytes)?;
          appended.clear();
          appended_bytes = 0;
        }
        existing = None;
        head.tail_chunk = head.tail_chunk.checked_add(1).ok_or(Failure::Storage)?;
      }
      appended.push(item);
      appended_bytes = appended_bytes
        .checked_add(item.len())
        .ok_or(Failure::Storage)?;
      head.len = head.len.checked_add(1).ok_or(Failure::Storage)?;
    }
    if !appended.is_empty() {
      let existing_cnt = existing.as_ref().map_or(0, |(v, _)| v.len());
      let existing_bytes = existing.as_ref().map_or(0, |(_, b)| *b);
      let cur_cnt = existing_cnt
        .checked_add(appended.len())
        .ok_or(Failure::Storage)?;
      let cur_bytes = existing_bytes
        .checked_add(appended_bytes)
        .ok_or(Failure::Storage)?;
      let bytes = encode_chunk(
        cur_cnt,
        cur_bytes,
        existing
          .iter()
          .flat_map(|(v, _)| v.iter().map(Vec::as_slice))
          .chain(appended.iter().copied()),
      )?;
      self.put(chunk_key(k, head.instance, head.tail_chunk), bytes)?;
    }
    Ok(())
  }

  pub(super) fn push_chunks_left<'b>(
    &mut self,
    k: &[u8],
    head: &mut ListHead,
    mut existing: Option<ChunkData>,
    items: impl IntoIterator<Item = &'b [u8]>,
  ) -> Result<()> {
    let mut prepended: Vec<&'b [u8]> = Vec::new();
    let mut prepended_bytes = 0_usize;
    for item in items {
      let existing_cnt = existing.as_ref().map_or(0, |(v, _)| v.len());
      let existing_bytes = existing.as_ref().map_or(0, |(_, b)| *b);
      let cur_cnt = existing_cnt
        .checked_add(prepended.len())
        .ok_or(Failure::Storage)?;
      let cur_bytes = existing_bytes
        .checked_add(prepended_bytes)
        .ok_or(Failure::Storage)?;
      if cur_cnt > 0 && !can_fit_chunk(cur_cnt, cur_bytes, item.len()) {
        // Avoid rewriting an untouched full or oversized boundary chunk.
        if !prepended.is_empty() {
          let bytes = encode_chunk(
            cur_cnt,
            cur_bytes,
            prepended.iter().rev().copied().chain(
              existing
                .iter()
                .flat_map(|(v, _)| v.iter().map(Vec::as_slice)),
            ),
          )?;
          self.put(chunk_key(k, head.instance, head.head_chunk), bytes)?;
          prepended.clear();
          prepended_bytes = 0;
        }
        existing = None;
        head.head_chunk = head.head_chunk.checked_sub(1).ok_or(Failure::Storage)?;
      }
      prepended.push(item);
      prepended_bytes = prepended_bytes
        .checked_add(item.len())
        .ok_or(Failure::Storage)?;
      head.len = head.len.checked_add(1).ok_or(Failure::Storage)?;
    }
    if !prepended.is_empty() {
      let existing_cnt = existing.as_ref().map_or(0, |(v, _)| v.len());
      let existing_bytes = existing.as_ref().map_or(0, |(_, b)| *b);
      let cur_cnt = existing_cnt
        .checked_add(prepended.len())
        .ok_or(Failure::Storage)?;
      let cur_bytes = existing_bytes
        .checked_add(prepended_bytes)
        .ok_or(Failure::Storage)?;
      let bytes = encode_chunk(
        cur_cnt,
        cur_bytes,
        prepended.iter().rev().copied().chain(
          existing
            .iter()
            .flat_map(|(v, _)| v.iter().map(Vec::as_slice)),
        ),
      )?;
      self.put(chunk_key(k, head.instance, head.head_chunk), bytes)?;
    }
    Ok(())
  }

  async fn pop_list_outline(
    &mut self,
    k: Vec<u8>,
    mut head: ListHead,
    left: bool,
    count: Option<u64>,
  ) -> Result<Reply> {
    if let Some(count) = count {
      if count == 0 {
        return Ok(Reply::Array(Vec::new()));
      }
      let want = count.min(head.len);
      let popped = self.pop_chunks(&k, &mut head, left, want).await?;
      if head.len == 0 {
        self.delete_expire_index(&k, head.expiry)?;
        self.delete(k)?;
      } else {
        self.put_list_head(k, &head)?;
      }
      return Ok(Reply::Array(popped.into_iter().map(Reply::Bulk).collect()));
    }
    let mut popped = self.pop_chunks(&k, &mut head, left, 1).await?;
    let item = popped.pop().ok_or(Failure::Storage)?;
    if head.len == 0 {
      self.delete_expire_index(&k, head.expiry)?;
      self.delete(k)?;
    } else {
      self.put_list_head(k, &head)?;
    }
    Ok(Reply::Bulk(item))
  }

  pub(super) async fn pop_chunks(
    &mut self,
    k: &[u8],
    head: &mut ListHead,
    left: bool,
    want: u64,
  ) -> Result<Vec<Vec<u8>>> {
    let cap = usize::try_from(want).map_err(|_| Failure::Storage)?.min(64);
    let mut popped = Vec::with_capacity(cap);
    let mut remaining = want;
    while remaining > 0 {
      if head.head_chunk > head.tail_chunk {
        return Err(Failure::Storage);
      }
      let idx = if left {
        head.head_chunk
      } else {
        head.tail_chunk
      };
      let key = chunk_key(k, head.instance, idx);
      let (mut items, _) = self.load_list_chunk(k, head.instance, idx).await?;
      let take =
        usize::try_from(remaining.min(items.len() as u64)).map_err(|_| Failure::Storage)?;
      if take == items.len() {
        self.delete(key)?;
        if left {
          popped.extend(items);
        } else {
          popped.extend(items.into_iter().rev());
        }
        remaining = remaining.checked_sub(take as u64).ok_or(Failure::Storage)?;
        head.len = head.len.checked_sub(take as u64).ok_or(Failure::Storage)?;
        if head.len == 0 {
          if remaining != 0 {
            return Err(Failure::Storage);
          }
          break;
        }
        if left {
          head.head_chunk = head.head_chunk.checked_add(1).ok_or(Failure::Storage)?;
        } else {
          head.tail_chunk = head.tail_chunk.checked_sub(1).ok_or(Failure::Storage)?;
        }
      } else {
        if left {
          popped.extend(items.drain(0..take));
        } else {
          let split_at = items.len() - take;
          popped.extend(items.drain(split_at..).rev());
        }
        let payload_bytes = remaining_payload_bytes(&items)?;
        let encoded = encode_chunk(items.len(), payload_bytes, items.iter().map(Vec::as_slice))?;
        self.put(key, encoded)?;
        head.len = head.len.checked_sub(take as u64).ok_or(Failure::Storage)?;
        remaining = 0;
      }
    }
    Ok(popped)
  }

  async fn lrange_list(&self, k: &[u8], head: &ListHead, start: u64, stop: u64) -> Result<Reply> {
    let want = stop
      .checked_sub(start)
      .and_then(|n| n.checked_add(1))
      .ok_or(Failure::Storage)?;
    let cap = usize::try_from(want).map_err(|_| Failure::Storage)?.min(64);
    let mut out = Vec::with_capacity(cap);
    let tail_dist = head
      .len
      .checked_sub(1)
      .and_then(|last| last.checked_sub(stop))
      .ok_or(Failure::Storage)?;
    if start <= tail_dist {
      let mut offset = 0_u64;
      let mut idx = head.head_chunk;
      while offset <= stop {
        if idx > head.tail_chunk {
          return Err(Failure::Storage);
        }
        let (items, _) = self.load_list_chunk(k, head.instance, idx).await?;
        let chunk_end = offset
          .checked_add(items.len() as u64)
          .ok_or(Failure::Storage)?;
        if chunk_end > head.len {
          return Err(Failure::Storage);
        }
        if chunk_end > start {
          let lo = usize::try_from(start.saturating_sub(offset)).map_err(|_| Failure::Storage)?;
          let hi_incl =
            usize::try_from(stop.min(chunk_end - 1) - offset).map_err(|_| Failure::Storage)?;
          for item in items.into_iter().skip(lo).take(hi_incl - lo + 1) {
            out.push(Reply::Bulk(item));
          }
        }
        offset = chunk_end;
        if offset == head.len && idx != head.tail_chunk {
          return Err(Failure::Storage);
        }
        if offset > stop {
          break;
        }
        idx = idx.checked_add(1).ok_or(Failure::Storage)?;
      }
    } else {
      let need_from_tail = head.len.checked_sub(start).ok_or(Failure::Storage)?;
      let mut tail_skip = 0_u64;
      let mut idx = head.tail_chunk;
      while tail_skip < need_from_tail {
        if idx < head.head_chunk {
          return Err(Failure::Storage);
        }
        let (items, _) = self.load_list_chunk(k, head.instance, idx).await?;
        let chunk_tail_end = tail_skip
          .checked_add(items.len() as u64)
          .ok_or(Failure::Storage)?;
        if chunk_tail_end > head.len {
          return Err(Failure::Storage);
        }
        if chunk_tail_end > tail_dist {
          let chunk_start = head
            .len
            .checked_sub(chunk_tail_end)
            .ok_or(Failure::Storage)?;
          let chunk_last = head
            .len
            .checked_sub(tail_skip + 1)
            .ok_or(Failure::Storage)?;
          let lo =
            usize::try_from(start.saturating_sub(chunk_start)).map_err(|_| Failure::Storage)?;
          let hi_incl =
            usize::try_from(stop.min(chunk_last) - chunk_start).map_err(|_| Failure::Storage)?;
          for item in items.into_iter().skip(lo).take(hi_incl - lo + 1).rev() {
            out.push(Reply::Bulk(item));
          }
        }
        tail_skip = chunk_tail_end;
        if tail_skip == head.len && idx != head.head_chunk {
          return Err(Failure::Storage);
        }
        if tail_skip >= need_from_tail {
          break;
        }
        idx = idx.checked_sub(1).ok_or(Failure::Storage)?;
      }
      out.reverse();
    }
    if out.len() as u64 != want {
      return Err(Failure::Storage);
    }
    Ok(Reply::Array(out))
  }
}

/// Writes a replicated list snapshot using the same bounded-chunk layout as client pushes.
pub(super) async fn put_list_snapshot<K: KvStore>(
  batch: &mut Batch<'_, K>,
  k: Vec<u8>,
  item_li: &[Vec<u8>],
  expiry: u64,
) -> Result<bool> {
  if expiry > i64::MAX as u64 {
    return Err(Failure::Storage);
  }
  if item_li.is_empty() {
    return Ok(false);
  }
  if let Some(encoded) = try_encode_inline_list(item_li.len(), item_li.iter().map(Vec::as_slice))? {
    batch.put_expire_index(&k, expiry, IndexTarget::Inline { tag: TAG_LIST })?;
    batch.put(k, pack_tag(TAG_LIST, &encoded, expiry))?;
    return Ok(true);
  }
  let mut head = fresh_list_head(expiry, batch.next_instance_id()?);
  batch.push_chunks_right(&k, &mut head, None, item_li.iter().map(Vec::as_slice))?;
  batch.put_expire_index(
    &k,
    expiry,
    IndexTarget::Collection {
      tag: TAG_LIST,
      instance: head.instance,
    },
  )?;
  batch.put_list_head(k, &head)?;
  Ok(true)
}
