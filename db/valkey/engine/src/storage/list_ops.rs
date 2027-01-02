//! List indexing, positional search, insertion, removal, update, trimming, and conditional push.

use anydb_spi_kv::{KvStore, KvTxn};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;

use super::{
  Batch, Failure, Result, SYNTAX,
  list::{
    ListHead, can_fit_chunk, chunk_key, decode_chunk, encode_chunk, list_range_bounds,
    remaining_payload_bytes,
  },
  number,
};

const NO_SUCH_KEY: Failure = Failure::Command("ERR no such key");
const INDEX_OUT_OF_RANGE: Failure = Failure::Command("ERR index out of range");
const LPOS_RANK_ZERO: Failure = Failure::Command(
  "ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list",
);
const LPOS_RANK_MIN: Failure = Failure::Command(
  "ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807",
);
const LPOS_COUNT_NEG: Failure = Failure::Command("ERR COUNT can't be negative");
const LPOS_MAXLEN_NEG: Failure = Failure::Command("ERR MAXLEN can't be negative");

/// List indexing and editing commands dispatched through `Batch`.
#[derive(Clone, Copy)]
pub(super) enum ListOpCmd {
  Lindex,
  Linsert,
  Lpos,
  LpushX,
  Lrem,
  Lset,
  Ltrim,
  RpushX,
}

#[derive(Clone, Copy)]
struct LposOpts {
  rank: i64,
  count: Option<u64>,
  maxlen: u64,
}

fn parse_lpos_opts(args: &[CmdArg<'_>]) -> Result<LposOpts> {
  let mut rank = 1_i64;
  let mut count = None;
  let mut maxlen = 0_u64;
  let mut iter = args.iter();
  while let Some(arg) = iter.next() {
    let opt = arg.as_bytes();
    if opt.eq_ignore_ascii_case(b"RANK") {
      let val = number::<i64>(iter.next().ok_or(SYNTAX)?.as_bytes())?;
      if val == 0 {
        return Err(LPOS_RANK_ZERO);
      }
      if val == i64::MIN {
        return Err(LPOS_RANK_MIN);
      }
      rank = val;
    } else if opt.eq_ignore_ascii_case(b"COUNT") {
      let val = number::<i64>(iter.next().ok_or(SYNTAX)?.as_bytes())?;
      if val < 0 {
        return Err(LPOS_COUNT_NEG);
      }
      count = Some(u64::try_from(val).map_err(|_| Failure::Storage)?);
    } else if opt.eq_ignore_ascii_case(b"MAXLEN") {
      let val = number::<i64>(iter.next().ok_or(SYNTAX)?.as_bytes())?;
      if val < 0 {
        return Err(LPOS_MAXLEN_NEG);
      }
      maxlen = u64::try_from(val).map_err(|_| Failure::Storage)?;
    } else {
      return Err(SYNTAX);
    }
  }
  Ok(LposOpts {
    rank,
    count,
    maxlen,
  })
}

fn normalize_index(len: u64, index: i64) -> Option<u64> {
  let len_i = i64::try_from(len).ok()?;
  let pos = if index < 0 {
    len_i.checked_add(index)?
  } else {
    index
  };
  if pos < 0 || pos >= len_i {
    return None;
  }
  u64::try_from(pos).ok()
}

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

fn remove_matching(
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

fn encode_non_empty_chunk(items: &[Vec<u8>]) -> Result<Vec<u8>> {
  let payload = remaining_payload_bytes(items)?;
  encode_chunk(items.len(), payload, items.iter().map(Vec::as_slice))
}

fn to_reply_int(val: u64) -> Result<Reply> {
  Ok(Reply::Integer(
    i64::try_from(val).map_err(|_| Failure::Storage)?,
  ))
}

struct LposScan<'a> {
  target: &'a [u8],
  skip: u64,
  want: Option<u64>,
  maxlen: u64,
  compared: u64,
  matches: Vec<Reply>,
}

impl<'a> LposScan<'a> {
  fn new(target: &'a [u8], opts: LposOpts) -> Result<Self> {
    let skip = opts
      .rank
      .unsigned_abs()
      .checked_sub(1)
      .ok_or(Failure::Storage)?;
    let want = match opts.count {
      None => Some(1),
      Some(0) => None,
      Some(n) => Some(n),
    };
    let cap = want.map_or(0, |n| usize::try_from(n.min(64)).unwrap_or(0));
    Ok(Self {
      target,
      skip,
      want,
      maxlen: opts.maxlen,
      compared: 0,
      matches: Vec::with_capacity(cap),
    })
  }

  /// Inspects one element at 0-based head-relative `pos`; returns `true` when scanning can stop.
  fn visit(&mut self, pos: u64, item: &[u8]) -> Result<bool> {
    if self.maxlen > 0 && self.compared >= self.maxlen {
      return Ok(true);
    }
    self.compared = self.compared.checked_add(1).ok_or(Failure::Storage)?;
    if item == self.target {
      if self.skip > 0 {
        self.skip = self.skip.checked_sub(1).ok_or(Failure::Storage)?;
      } else {
        self.matches.push(to_reply_int(pos)?);
        if self
          .want
          .is_some_and(|w| u64::try_from(self.matches.len()).ok() == Some(w))
        {
          return Ok(true);
        }
      }
    }
    Ok(self.maxlen > 0 && self.compared >= self.maxlen)
  }

  fn finish(mut self, has_count: bool) -> Reply {
    if has_count {
      Reply::Array(self.matches)
    } else {
      self.matches.pop().unwrap_or(Reply::NullBulk)
    }
  }
}

type ChunkPos = (u64, Vec<Vec<u8>>, usize);

impl<'a, K: KvStore> Batch<'a, K> {
  /// Executes `LINDEX`, `LINSERT`, `LPOS`, `LPUSHX`, `LREM`, `LSET`, `LTRIM`, and `RPUSHX`.
  pub(super) async fn list_op_cmd(&mut self, cmd: ListOpCmd, args: &[CmdArg<'_>]) -> Result<Reply> {
    let first = args.first().ok_or(SYNTAX)?;
    let k = super::key(self.head, first.as_bytes());
    match cmd {
      ListOpCmd::Lindex => self.lindex(&k, args).await,
      ListOpCmd::Linsert => self.linsert(k, args).await,
      ListOpCmd::Lpos => self.lpos(&k, args).await,
      ListOpCmd::LpushX => self.pushx(k, true, args).await,
      ListOpCmd::RpushX => self.pushx(k, false, args).await,
      ListOpCmd::Lrem => self.lrem(k, args).await,
      ListOpCmd::Lset => self.lset(k, args).await,
      ListOpCmd::Ltrim => self.ltrim(k, args).await,
    }
  }

  async fn lindex(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    let [_, idx_arg] = args else {
      return Err(SYNTAX);
    };
    let Some(head) = self.load_list_head(k).await? else {
      return Ok(Reply::NullBulk);
    };
    let raw_idx = number::<i64>(idx_arg.as_bytes())?;
    let Some(pos) = normalize_index(head.len, raw_idx) else {
      return Ok(Reply::NullBulk);
    };
    let (_, mut items, local) = self.locate_chunk_pos(k, &head, pos).await?;
    Ok(Reply::Bulk(items.swap_remove(local)))
  }

  async fn linsert(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let [_, where_arg, pivot_arg, elem_arg] = args else {
      return Err(SYNTAX);
    };
    let dir = where_arg.as_bytes();
    let after = if dir.eq_ignore_ascii_case(b"BEFORE") {
      false
    } else if dir.eq_ignore_ascii_case(b"AFTER") {
      true
    } else {
      return Err(SYNTAX);
    };
    let Some(mut head) = self.load_list_head(&k).await? else {
      return Ok(Reply::Integer(0));
    };
    let pivot = pivot_arg.as_bytes();
    let elem = elem_arg.as_bytes();
    let mut found = None;
    let mut idx = head.head_chunk;
    loop {
      let (items, _) = self.load_list_chunk(&k, head.instance, idx).await?;
      if let Some(pos) = items.iter().position(|item| item.as_slice() == pivot) {
        found = Some((idx, items, pos));
        break;
      }
      if idx == head.tail_chunk {
        break;
      }
      idx = idx.checked_add(1).ok_or(Failure::Storage)?;
    }
    let Some((chunk_idx, mut items, pos)) = found else {
      return Ok(Reply::Integer(-1));
    };
    let insert_at = if after {
      pos.checked_add(1).ok_or(Failure::Storage)?
    } else {
      pos
    };
    items.insert(insert_at, elem.to_vec());
    head.len = head.len.checked_add(1).ok_or(Failure::Storage)?;
    // Verify the resulting length still fits in a signed RESP integer reply.
    let reply = to_reply_int(head.len)?;
    self
      .replace_chunk_items(&k, &mut head, chunk_idx, &items)
      .await?;
    self.put_list_head(k, &head)?;
    Ok(reply)
  }

  async fn lpos(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() < 2 {
      return Err(SYNTAX);
    }
    let opts = parse_lpos_opts(&args[2..])?;
    let has_count = opts.count.is_some();
    let Some(head) = self.load_list_head(k).await? else {
      return Ok(if has_count {
        Reply::Array(Vec::new())
      } else {
        Reply::NullBulk
      });
    };
    let mut scan = LposScan::new(args[1].as_bytes(), opts)?;
    if opts.rank > 0 {
      let mut pos = 0_u64;
      let mut idx = head.head_chunk;
      'outer_fwd: loop {
        let (items, _) = self.load_list_chunk(k, head.instance, idx).await?;
        for item in &items {
          if scan.visit(pos, item)? {
            break 'outer_fwd;
          }
          pos = pos.checked_add(1).ok_or(Failure::Storage)?;
        }
        if pos > head.len || (pos == head.len && idx != head.tail_chunk) {
          return Err(Failure::Storage);
        }
        if idx == head.tail_chunk {
          break;
        }
        idx = idx.checked_add(1).ok_or(Failure::Storage)?;
      }
    } else {
      let mut pos = head.len;
      let mut idx = head.tail_chunk;
      'outer_rev: loop {
        let (items, _) = self.load_list_chunk(k, head.instance, idx).await?;
        for item in items.iter().rev() {
          pos = pos.checked_sub(1).ok_or(Failure::Storage)?;
          if scan.visit(pos, item)? {
            break 'outer_rev;
          }
        }
        if pos == 0 && idx != head.head_chunk {
          return Err(Failure::Storage);
        }
        if idx == head.head_chunk {
          break;
        }
        idx = idx.checked_sub(1).ok_or(Failure::Storage)?;
      }
    }
    Ok(scan.finish(has_count))
  }

  async fn pushx(&mut self, k: Vec<u8>, left: bool, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() < 2 {
      return Err(SYNTAX);
    }
    let Some(mut head) = self.load_list_head(&k).await? else {
      return Ok(Reply::Integer(0));
    };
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
    let reply = to_reply_int(head.len)?;
    self.put_list_head(k, &head)?;
    Ok(reply)
  }

  async fn lrem(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let [_, count_arg, elem_arg] = args else {
      return Err(SYNTAX);
    };
    let count = number::<i64>(count_arg.as_bytes())?;
    let Some(mut head) = self.load_list_head(&k).await? else {
      return Ok(Reply::Integer(0));
    };
    let target = elem_arg.as_bytes();
    let spec = if count >= 0 {
      (false, (count > 0).then_some(count.unsigned_abs()))
    } else {
      (true, Some(count.unsigned_abs()))
    };
    let removed = self.lrem_pass(&k, &mut head, target, spec).await?;
    to_reply_int(removed)
  }

  async fn lrem_pass(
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

  fn finalize_compaction(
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

  async fn lset(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let [_, idx_arg, elem_arg] = args else {
      return Err(SYNTAX);
    };
    let Some(mut head) = self.load_list_head(&k).await? else {
      return Err(NO_SUCH_KEY);
    };
    let raw_idx = number::<i64>(idx_arg.as_bytes())?;
    let Some(pos) = normalize_index(head.len, raw_idx) else {
      return Err(INDEX_OUT_OF_RANGE);
    };
    let (chunk_idx, mut items, local) = self.locate_chunk_pos(&k, &head, pos).await?;
    items[local] = elem_arg.as_bytes().to_vec();
    let head_changed = self
      .replace_chunk_items(&k, &mut head, chunk_idx, &items)
      .await?;
    if head_changed {
      self.put_list_head(k, &head)?;
    }
    Ok(Reply::status(super::OK))
  }

  async fn ltrim(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let [_, start_arg, stop_arg] = args else {
      return Err(SYNTAX);
    };
    let start = number::<i64>(start_arg.as_bytes())?;
    let stop = number::<i64>(stop_arg.as_bytes())?;
    let Some(mut head) = self.load_list_head(&k).await? else {
      return Ok(Reply::status(super::OK));
    };
    let Some((start, stop)) = list_range_bounds(head.len, start, stop) else {
      self.delete_chunk_span(&k, head.instance, head.head_chunk, head.tail_chunk)?;
      self.delete_main_key(k, head.expiry)?;
      return Ok(Reply::status(super::OK));
    };
    let last = head.len.checked_sub(1).ok_or(Failure::Storage)?;
    if start == 0 && stop == last {
      return Ok(Reply::status(super::OK));
    }
    let ltrim = start;
    let rtrim = last.checked_sub(stop).ok_or(Failure::Storage)?;
    let new_len = stop
      .checked_sub(start)
      .and_then(|d| d.checked_add(1))
      .ok_or(Failure::Storage)?;
    let left_res = if ltrim > 0 {
      Some(self.locate_chunk_forward(&k, &head, start).await?)
    } else {
      None
    };
    if let Some((li, mut left_items, left_lo)) = left_res {
      let chunk_start = start.checked_sub(left_lo as u64).ok_or(Failure::Storage)?;
      let chunk_end = chunk_start
        .checked_add(left_items.len() as u64)
        .ok_or(Failure::Storage)?;
      if stop < chunk_end {
        let hi_incl = usize::try_from(stop - chunk_start).map_err(|_| Failure::Storage)?;
        let modified = left_lo > 0 || hi_incl + 1 < left_items.len();
        if modified {
          left_items.truncate(hi_incl + 1);
          left_items.drain(0..left_lo);
          let encoded = encode_non_empty_chunk(&left_items)?;
          self.put(chunk_key(&k, head.instance, li), encoded)?;
        }
        head.len = new_len;
        self.finalize_compaction(&k, &mut head, Some((li, li)))?;
        return Ok(Reply::status(super::OK));
      }
      if left_lo > 0 {
        left_items.drain(0..left_lo);
        let encoded = encode_non_empty_chunk(&left_items)?;
        self.put(chunk_key(&k, head.instance, li), encoded)?;
      }
      let new_tail = if rtrim > 0 {
        let (ri, mut right_items, hi_incl) = self.locate_chunk_backward(&k, &head, stop).await?;
        if hi_incl + 1 < right_items.len() {
          right_items.truncate(hi_incl + 1);
          let encoded = encode_non_empty_chunk(&right_items)?;
          self.put(chunk_key(&k, head.instance, ri), encoded)?;
        }
        ri
      } else {
        head.tail_chunk
      };
      head.len = new_len;
      self.finalize_compaction(&k, &mut head, Some((li, new_tail)))?;
      return Ok(Reply::status(super::OK));
    }
    let (ri, mut right_items, hi_incl) = self.locate_chunk_backward(&k, &head, stop).await?;
    if hi_incl + 1 < right_items.len() {
      right_items.truncate(hi_incl + 1);
      let encoded = encode_non_empty_chunk(&right_items)?;
      self.put(chunk_key(&k, head.instance, ri), encoded)?;
    }
    head.len = new_len;
    let new_head = head.head_chunk;
    self.finalize_compaction(&k, &mut head, Some((new_head, ri)))?;
    Ok(Reply::status(super::OK))
  }

  async fn load_raw_chunk(&self, k: &[u8], instance: u128, idx: u64) -> Result<Vec<u8>> {
    let key = chunk_key(k, instance, idx);
    self.txn.get(&key, None).await?.ok_or(Failure::Storage)
  }

  fn delete_chunk_span(&mut self, k: &[u8], instance: u128, start: u64, end: u64) -> Result<()> {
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

  async fn locate_chunk_pos(&self, k: &[u8], head: &ListHead, target: u64) -> Result<ChunkPos> {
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

  async fn locate_chunk_forward(&self, k: &[u8], head: &ListHead, target: u64) -> Result<ChunkPos> {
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

  async fn locate_chunk_backward(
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
  async fn replace_chunk_items(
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
