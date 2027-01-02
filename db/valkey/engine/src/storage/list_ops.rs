//! List indexing, positional search, insertion, removal, update, trimming, and conditional push.

use anydb_spi_kv::KvStore;
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;

use super::{
  Batch, Failure, Result, SYNTAX,
  inline_state::ListState,
  list::{ListHead, chunk_key, list_range_bounds},
  list_ops_chunk::{encode_non_empty_chunk, remove_matching},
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
    let Some(state) = self.load_list_state(k).await? else {
      return Ok(Reply::NullBulk);
    };
    let raw_idx = number::<i64>(idx_arg.as_bytes())?;
    match state {
      ListState::Inline { items, .. } => {
        let Some(pos) = normalize_index(items.len() as u64, raw_idx) else {
          return Ok(Reply::NullBulk);
        };
        let pos = usize::try_from(pos).map_err(|_| Failure::Storage)?;
        Ok(Reply::Bulk(
          items.into_iter().nth(pos).ok_or(Failure::Storage)?,
        ))
      }
      ListState::Outline(head) => {
        let Some(pos) = normalize_index(head.len, raw_idx) else {
          return Ok(Reply::NullBulk);
        };
        let (_, mut items, local) = self.locate_chunk_pos(k, &head, pos).await?;
        Ok(Reply::Bulk(items.swap_remove(local)))
      }
    }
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
    let pivot = pivot_arg.as_bytes();
    let elem = elem_arg.as_bytes();
    match self.load_list_state(&k).await? {
      None => Ok(Reply::Integer(0)),
      Some(ListState::Inline { expiry, mut items }) => {
        let Some(pos) = items.iter().position(|item| item.as_slice() == pivot) else {
          return Ok(Reply::Integer(-1));
        };
        let insert_at = if after { pos + 1 } else { pos };
        items.insert(insert_at, elem.to_vec());
        let reply = to_reply_int(items.len() as u64)?;
        self.save_list_items(k, expiry, items)?;
        Ok(reply)
      }
      Some(ListState::Outline(mut head)) => {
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
    }
  }

  async fn lpos(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() < 2 {
      return Err(SYNTAX);
    }
    let opts = parse_lpos_opts(&args[2..])?;
    let has_count = opts.count.is_some();
    match self.load_list_state(k).await? {
      None => Ok(if has_count {
        Reply::Array(Vec::new())
      } else {
        Reply::NullBulk
      }),
      Some(ListState::Inline { items, .. }) => {
        let mut scan = LposScan::new(args[1].as_bytes(), opts)?;
        if opts.rank > 0 {
          for (pos, item) in items.iter().enumerate() {
            if scan.visit(pos as u64, item)? {
              break;
            }
          }
        } else {
          for (pos, item) in items.iter().enumerate().rev() {
            if scan.visit(pos as u64, item)? {
              break;
            }
          }
        }
        Ok(scan.finish(has_count))
      }
      Some(ListState::Outline(head)) => self.lpos_outline(k, &head, args[1].as_bytes(), opts).await,
    }
  }

  async fn lpos_outline(
    &self,
    k: &[u8],
    head: &ListHead,
    target: &[u8],
    opts: LposOpts,
  ) -> Result<Reply> {
    let has_count = opts.count.is_some();
    let mut scan = LposScan::new(target, opts)?;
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
    match self.load_list_state(&k).await? {
      None => Ok(Reply::Integer(0)),
      Some(ListState::Inline { expiry, mut items }) => {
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
        let reply = to_reply_int(items.len() as u64)?;
        self.save_list_items(k, expiry, items)?;
        Ok(reply)
      }
      Some(ListState::Outline(mut head)) => {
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
    }
  }

  async fn lrem(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let [_, count_arg, elem_arg] = args else {
      return Err(SYNTAX);
    };
    let count = number::<i64>(count_arg.as_bytes())?;
    let target = elem_arg.as_bytes();
    let spec = if count >= 0 {
      (false, (count > 0).then_some(count.unsigned_abs()))
    } else {
      (true, Some(count.unsigned_abs()))
    };
    match self.load_list_state(&k).await? {
      None => Ok(Reply::Integer(0)),
      Some(ListState::Inline { expiry, mut items }) => {
        let (reverse, mut remaining) = spec;
        let removed = remove_matching(&mut items, target, reverse, &mut remaining)?;
        if removed > 0 {
          self.save_list_items(k, expiry, items)?;
        }
        to_reply_int(removed)
      }
      Some(ListState::Outline(mut head)) => {
        let removed = self.lrem_pass(&k, &mut head, target, spec).await?;
        to_reply_int(removed)
      }
    }
  }

  async fn lset(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let [_, idx_arg, elem_arg] = args else {
      return Err(SYNTAX);
    };
    let Some(state) = self.load_list_state(&k).await? else {
      return Err(NO_SUCH_KEY);
    };
    let raw_idx = number::<i64>(idx_arg.as_bytes())?;
    match state {
      ListState::Inline { expiry, mut items } => {
        let Some(pos) = normalize_index(items.len() as u64, raw_idx) else {
          return Err(INDEX_OUT_OF_RANGE);
        };
        let pos = usize::try_from(pos).map_err(|_| Failure::Storage)?;
        items[pos] = elem_arg.as_bytes().to_vec();
        self.save_list_items(k, expiry, items)?;
        Ok(Reply::status(super::OK))
      }
      ListState::Outline(mut head) => {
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
    }
  }

  async fn ltrim(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let [_, start_arg, stop_arg] = args else {
      return Err(SYNTAX);
    };
    let start = number::<i64>(start_arg.as_bytes())?;
    let stop = number::<i64>(stop_arg.as_bytes())?;
    match self.load_list_state(&k).await? {
      None => Ok(Reply::status(super::OK)),
      Some(ListState::Inline { expiry, mut items }) => {
        let Some((start, stop)) = list_range_bounds(items.len() as u64, start, stop) else {
          self.delete_main_key(k, expiry)?;
          return Ok(Reply::status(super::OK));
        };
        let lo = usize::try_from(start).map_err(|_| Failure::Storage)?;
        let hi = usize::try_from(stop).map_err(|_| Failure::Storage)?;
        if lo == 0 && hi + 1 == items.len() {
          return Ok(Reply::status(super::OK));
        }
        items.truncate(hi + 1);
        items.drain(0..lo);
        self.save_list_items(k, expiry, items)?;
        Ok(Reply::status(super::OK))
      }
      Some(ListState::Outline(mut head)) => {
        let Some((start, stop)) = list_range_bounds(head.len, start, stop) else {
          self.delete_chunk_span(&k, head.instance, head.head_chunk, head.tail_chunk)?;
          self.delete_main_key(k, head.expiry)?;
          return Ok(Reply::status(super::OK));
        };
        self.ltrim_outline(k, &mut head, start, stop).await
      }
    }
  }

  async fn ltrim_outline(
    &mut self,
    k: Vec<u8>,
    head: &mut ListHead,
    start: u64,
    stop: u64,
  ) -> Result<Reply> {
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
      Some(self.locate_chunk_forward(&k, head, start).await?)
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
        self.finalize_compaction(&k, head, Some((li, li)))?;
        return Ok(Reply::status(super::OK));
      }
      if left_lo > 0 {
        left_items.drain(0..left_lo);
        let encoded = encode_non_empty_chunk(&left_items)?;
        self.put(chunk_key(&k, head.instance, li), encoded)?;
      }
      let new_tail = if rtrim > 0 {
        let (ri, mut right_items, hi_incl) = self.locate_chunk_backward(&k, head, stop).await?;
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
      self.finalize_compaction(&k, head, Some((li, new_tail)))?;
      return Ok(Reply::status(super::OK));
    }
    let (ri, mut right_items, hi_incl) = self.locate_chunk_backward(&k, head, stop).await?;
    if hi_incl + 1 < right_items.len() {
      right_items.truncate(hi_incl + 1);
      let encoded = encode_non_empty_chunk(&right_items)?;
      self.put(chunk_key(&k, head.instance, ri), encoded)?;
    }
    head.len = new_len;
    let new_head = head.head_chunk;
    self.finalize_compaction(&k, head, Some((new_head, ri)))?;
    Ok(Reply::status(super::OK))
  }
}
