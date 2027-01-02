//! Unified ZSet rank, score, and lexicographical range/count/remove/store commands.

mod bounds;

use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use bounds::{
  ByteRange, LexRange, RangeQuery, RangeSpec, ScoreRange, clamp_rank_bounds, lex_byte_range,
  parse_lex_range, parse_range_query, parse_rank_opts, parse_score_range, prefix_with_ord,
  resolve_inline_range_entries, score_byte_range,
};

use super::{
  Batch, Failure, InstanceHead, Result, SYNTAX, TAG_ZSET, count_reply,
  inline_state::ZsetState,
  instance_subkey, instance_subkey_prefix, key, number, prefix_end,
  zset::{
    ZSET_MEMBER_TAG, ZSET_SCORE_TAG, decode_score_val, encode_ord_score, parse_score_subkey,
    score_subkey,
  },
};
use crate::Access;

/// Upper bound on score subkeys requested per scan page.
const ZRANGE_PAGE_LIMIT: usize = 1024;

/// Dispatched command variants for the 14 Valkey 9.2 ZSet range/rank/lex commands.
#[derive(Clone, Copy)]
pub(super) enum ZsetRangeCmd {
  Zrange,
  ZrevRange,
  ZrangeByScore,
  ZrevRangeByScore,
  ZrangeByLex,
  ZrevRangeByLex,
  ZrangeStore,
  Zcount,
  ZlexCount,
  Zrank,
  ZrevRank,
  ZremRangeByRank,
  ZremRangeByScore,
  ZremRangeByLex,
}

#[derive(Clone, Copy)]
struct ScanWin {
  reverse: bool,
  skip: usize,
  limit: Option<usize>,
}

/// Advances `[lo, hi)` after one scan page; returns `false` when the remaining range is empty.
fn advance_cursor(lo: &mut Vec<u8>, hi: &mut Vec<u8>, reverse: bool, last: &[u8]) -> Result<bool> {
  if last < lo.as_slice() || (!hi.is_empty() && last >= hi.as_slice()) {
    return Err(Failure::Storage);
  }
  if reverse {
    if last == lo.as_slice() {
      return Ok(false);
    }
    hi.clear();
    hi.extend_from_slice(last);
    return Ok(true);
  }
  // Append 0x00 so prefix-overlapping members (e.g. `a`, `a\0`, `a\xff`) are never skipped.
  let mut next = last.to_vec();
  next.push(0);
  if !hi.is_empty() && next >= *hi {
    return Ok(false);
  }
  *lo = next;
  Ok(true)
}

async fn peek_edge_score<K: KvStore>(
  txn: &K::Txn,
  prefix: &[u8],
  end: &[u8],
  reverse: bool,
) -> Result<Option<f64>> {
  let range = if reverse {
    KeyRange::reverse(prefix.to_vec(), end.to_vec(), 1)
  } else {
    KeyRange::forward(prefix.to_vec(), end.to_vec(), 1)
  };
  let mut batch = KvBatch::new();
  txn.scan_into(&range, &mut batch, None).await?;
  let Some((key, _)) = batch.iter().next() else {
    return Ok(None);
  };
  let (score, _) = parse_score_subkey(prefix, key)?;
  Ok(Some(score))
}

/// Resolves exact byte range when all elements share one score; returns `None` for empty results.
enum LexPlan {
  Empty,
  Direct(ByteRange),
  Filter,
}

async fn plan_lex_scan<K: KvStore>(
  txn: &K::Txn,
  head: &InstanceHead,
  prefix: &[u8],
  range: LexRange<'_>,
) -> Result<LexPlan> {
  if head.len == 0 || range.is_empty() {
    return Ok(LexPlan::Empty);
  }
  let end = prefix_end(prefix);
  let Some(min_score) = peek_edge_score::<K>(txn, prefix, &end, false).await? else {
    return Err(Failure::Storage);
  };
  let Some(max_score) = peek_edge_score::<K>(txn, prefix, &end, true).await? else {
    return Err(Failure::Storage);
  };
  if min_score != max_score {
    return Ok(LexPlan::Filter);
  }
  let ord = u64::from_be_bytes(encode_ord_score(min_score)?);
  let lex_prefix = prefix_with_ord(prefix, ord);
  Ok(match lex_byte_range(&lex_prefix, range) {
    Some(bounds) => LexPlan::Direct(bounds),
    None => LexPlan::Empty,
  })
}

async fn scan_byte_range<K: KvStore>(
  txn: &K::Txn,
  prefix: &[u8],
  bounds: &ByteRange,
  mut win: ScanWin,
  filter: Option<LexRange<'_>>,
) -> Result<Vec<(Vec<u8>, f64)>> {
  if win.limit == Some(0) {
    return Ok(Vec::new());
  }
  let mut lo = bounds.lo.clone();
  let mut hi = bounds.hi.clone();
  let mut items = Vec::with_capacity(win.limit.unwrap_or(64).min(64));
  let mut batch = KvBatch::new();
  loop {
    let page_limit = if filter.is_some() {
      ZRANGE_PAGE_LIMIT
    } else if let Some(limit) = win.limit {
      let need = limit.checked_sub(items.len()).ok_or(Failure::Storage)?;
      if need == 0 {
        break;
      }
      need.saturating_add(win.skip).min(ZRANGE_PAGE_LIMIT)
    } else {
      ZRANGE_PAGE_LIMIT
    };
    let range = if win.reverse {
      KeyRange::reverse(lo.clone(), hi.clone(), page_limit)
    } else {
      KeyRange::forward(lo.clone(), hi.clone(), page_limit)
    };
    let status = txn.scan_into(&range, &mut batch, None).await?;
    for (key, _) in batch.iter() {
      let (score, member) = parse_score_subkey(prefix, key)?;
      if let Some(lex) = filter
        && !lex.contains(member)
      {
        continue;
      }
      if win.skip > 0 {
        win.skip -= 1;
        continue;
      }
      items.push((member.to_vec(), score));
      if win.limit == Some(items.len()) {
        return Ok(items);
      }
    }
    match status {
      ScanStatus::Exhausted => break,
      ScanStatus::More(_) => {
        let last = batch
          .iter()
          .last()
          .map(|(key, _)| key)
          .ok_or(Failure::Storage)?;
        if !advance_cursor(&mut lo, &mut hi, win.reverse, last)? {
          break;
        }
      }
    }
  }
  Ok(items)
}

/// Scans `need` score-index entries after skipping `skip` entries under `prefix`.
pub(super) async fn scan_score_range<K: KvStore>(
  txn: &K::Txn,
  prefix: &[u8],
  reverse: bool,
  skip: usize,
  need: usize,
) -> Result<Vec<(Vec<u8>, f64)>> {
  if need == 0 {
    return Ok(Vec::new());
  }
  let bounds = ByteRange {
    lo: prefix.to_vec(),
    hi: prefix_end(prefix),
  };
  let win = ScanWin {
    reverse,
    skip,
    limit: Some(need),
  };
  let items = scan_byte_range::<K>(txn, prefix, &bounds, win, None).await?;
  if items.len() != need {
    return Err(Failure::Storage);
  }
  Ok(items)
}

async fn count_byte_range<K: KvStore>(
  txn: &K::Txn,
  prefix: &[u8],
  bounds: &ByteRange,
  filter: Option<LexRange<'_>>,
) -> Result<usize> {
  let mut lo = bounds.lo.clone();
  let mut hi = bounds.hi.clone();
  let mut count = 0_usize;
  let mut batch = KvBatch::new();
  loop {
    let range = KeyRange::forward(lo.clone(), hi.clone(), ZRANGE_PAGE_LIMIT);
    let status = txn.scan_into(&range, &mut batch, None).await?;
    for (key, _) in batch.iter() {
      let (_, member) = parse_score_subkey(prefix, key)?;
      if let Some(lex) = filter
        && !lex.contains(member)
      {
        continue;
      }
      count = count.checked_add(1).ok_or(Failure::Storage)?;
    }
    match status {
      ScanStatus::Exhausted => break,
      ScanStatus::More(_) => {
        let last = batch
          .iter()
          .last()
          .map(|(key, _)| key)
          .ok_or(Failure::Storage)?;
        if !advance_cursor(&mut lo, &mut hi, false, last)? {
          break;
        }
      }
    }
  }
  Ok(count)
}

async fn scan_rank_window<K: KvStore>(
  txn: &K::Txn,
  prefix: &[u8],
  head: &InstanceHead,
  start: i64,
  stop: i64,
  rev: bool,
) -> Result<Vec<(Vec<u8>, f64)>> {
  let len = usize::try_from(head.len).map_err(|_| Failure::Storage)?;
  let Some((start, stop)) = clamp_rank_bounds(len, start, stop) else {
    return Ok(Vec::new());
  };
  let need = stop - start + 1;
  let from_head = start;
  let from_tail = (len - 1) - stop;
  // Scan from the nearer end so head and tail windows avoid full traversals.
  let (scan_rev, skip, flip) = if from_head <= from_tail {
    (rev, from_head, false)
  } else {
    (!rev, from_tail, true)
  };
  let bounds = ByteRange {
    lo: prefix.to_vec(),
    hi: prefix_end(prefix),
  };
  let win = ScanWin {
    reverse: scan_rev,
    skip,
    limit: Some(need),
  };
  let mut items = scan_byte_range::<K>(txn, prefix, &bounds, win, None).await?;
  if items.len() != need {
    return Err(Failure::Storage);
  }
  if flip {
    items.reverse();
  }
  Ok(items)
}

fn limit_window(head: &InstanceHead, rev: bool, offset: i64, count: i64) -> Option<ScanWin> {
  if offset < 0 || count == 0 {
    return None;
  }
  let skip = usize::try_from(offset).ok()?;
  if skip as u64 >= head.len {
    return None;
  }
  let limit = if count < 0 {
    None
  } else {
    Some(usize::try_from(count).unwrap_or(usize::MAX))
  };
  Some(ScanWin {
    reverse: rev,
    skip,
    limit,
  })
}

async fn scan_score_entries<K: KvStore>(
  txn: &K::Txn,
  prefix: &[u8],
  range: ScoreRange,
  win: ScanWin,
) -> Result<Vec<(Vec<u8>, f64)>> {
  let Some(bounds) = score_byte_range(prefix, range)? else {
    return Ok(Vec::new());
  };
  scan_byte_range::<K>(txn, prefix, &bounds, win, None).await
}

async fn scan_lex_entries<K: KvStore>(
  txn: &K::Txn,
  head: &InstanceHead,
  prefix: &[u8],
  range: LexRange<'_>,
  win: ScanWin,
) -> Result<Vec<(Vec<u8>, f64)>> {
  match plan_lex_scan::<K>(txn, head, prefix, range).await? {
    LexPlan::Empty => Ok(Vec::new()),
    LexPlan::Direct(bounds) => scan_byte_range::<K>(txn, prefix, &bounds, win, None).await,
    LexPlan::Filter => {
      let bounds = ByteRange {
        lo: prefix.to_vec(),
        hi: prefix_end(prefix),
      };
      scan_byte_range::<K>(txn, prefix, &bounds, win, Some(range)).await
    }
  }
}

async fn resolve_range_entries<K: KvStore>(
  txn: &K::Txn,
  head: &InstanceHead,
  k: &[u8],
  query: &RangeQuery<'_>,
) -> Result<Vec<(Vec<u8>, f64)>> {
  if head.len == 0 {
    return Ok(Vec::new());
  }
  let prefix = instance_subkey_prefix(k, ZSET_SCORE_TAG, head.instance);
  match query.spec {
    RangeSpec::Rank { start, stop } => {
      scan_rank_window::<K>(txn, &prefix, head, start, stop, query.rev).await
    }
    RangeSpec::Score(range) => {
      let Some(win) = limit_window(head, query.rev, query.offset, query.count) else {
        return Ok(Vec::new());
      };
      scan_score_entries::<K>(txn, &prefix, range, win).await
    }
    RangeSpec::Lex(range) => {
      let Some(win) = limit_window(head, query.rev, query.offset, query.count) else {
        return Ok(Vec::new());
      };
      scan_lex_entries::<K>(txn, head, &prefix, range, win).await
    }
  }
}

fn format_range_reply(items: Vec<(Vec<u8>, f64)>, withscores: bool) -> Reply {
  if withscores {
    return Reply::Pairs(
      items
        .into_iter()
        .map(|(member, score)| (Reply::Bulk(member), Reply::Double(score)))
        .collect(),
    );
  }
  Reply::Array(
    items
      .into_iter()
      .map(|(member, _)| Reply::Bulk(member))
      .collect(),
  )
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Executes any of the 14 ZSet range, count, rank, remove-range, or store commands.
  pub(super) async fn zset_range_cmd(
    &mut self,
    access: &Access,
    cmd: ZsetRangeCmd,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    match cmd {
      ZsetRangeCmd::ZrangeStore => self.zset_range_store(access, args).await,
      ZsetRangeCmd::Zrange
      | ZsetRangeCmd::ZrevRange
      | ZsetRangeCmd::ZrangeByScore
      | ZsetRangeCmd::ZrevRangeByScore
      | ZsetRangeCmd::ZrangeByLex
      | ZsetRangeCmd::ZrevRangeByLex => self.zset_range_read(cmd, args).await,
      ZsetRangeCmd::Zcount => self.zset_count(args).await,
      ZsetRangeCmd::ZlexCount => self.zset_lex_count(args).await,
      ZsetRangeCmd::Zrank => self.zset_rank(args, false).await,
      ZsetRangeCmd::ZrevRank => self.zset_rank(args, true).await,
      ZsetRangeCmd::ZremRangeByRank
      | ZsetRangeCmd::ZremRangeByScore
      | ZsetRangeCmd::ZremRangeByLex => self.zset_rem_range(cmd, args).await,
    }
  }

  async fn zset_range_read(&self, cmd: ZsetRangeCmd, args: &[CmdArg<'_>]) -> Result<Reply> {
    let query = parse_range_query(cmd, args)?;
    let k = key(self.head, args[0].as_bytes());
    let head = match self.load_zset_state(&k).await? {
      None => {
        return Ok(if query.xx {
          Reply::NullArray
        } else {
          Reply::Array(Vec::new())
        });
      }
      Some(ZsetState::Inline { items, .. }) => {
        if query.has_empty_limit() {
          return Ok(Reply::Array(Vec::new()));
        }
        let items = resolve_inline_range_entries(&items, &query);
        return Ok(format_range_reply(items, query.withscores));
      }
      Some(ZsetState::Outline(head)) => head,
    };
    if query.has_empty_limit() {
      return Ok(Reply::Array(Vec::new()));
    }
    let items = resolve_range_entries::<K>(&self.txn, &head, &k, &query).await?;
    Ok(format_range_reply(items, query.withscores))
  }

  async fn zset_range_store(&mut self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() < 4 {
      return Err(SYNTAX);
    }
    let dst_raw = args[0].as_bytes();
    let src_raw = args[1].as_bytes();
    access.check(dst_raw, true)?;
    access.check(src_raw, false)?;
    let query = parse_range_query(ZsetRangeCmd::ZrangeStore, args)?;
    let dst_key = key(self.head, dst_raw);
    let src_key = key(self.head, src_raw);
    let src_state = self.load_zset_state(&src_key).await?;
    // Snapshot the source slice before writing `dst` so `dst == src` is safe.
    let items = match src_state {
      _ if query.has_empty_limit() => Vec::new(),
      Some(ZsetState::Inline { items, .. }) => resolve_inline_range_entries(&items, &query),
      Some(ZsetState::Outline(head)) => {
        resolve_range_entries::<K>(&self.txn, &head, &src_key, &query).await?
      }
      None => Vec::new(),
    };
    if items.is_empty() {
      self.delete_existing_main_key(dst_key).await?;
      return Ok(Reply::Integer(0));
    }
    let count = items.len();
    self.clear_existing_expire_index(&dst_key).await?;
    self.save_zset_items(dst_key, 0, items)?;
    count_reply(count)
  }

  async fn zset_count(&self, args: &[CmdArg<'_>]) -> Result<Reply> {
    let [key_arg, min_arg, max_arg] = args else {
      return Err(SYNTAX);
    };
    let range = parse_score_range(min_arg.as_bytes(), max_arg.as_bytes())?;
    let k = key(self.head, key_arg.as_bytes());
    let head = match self.load_zset_state(&k).await? {
      None => return Ok(Reply::Integer(0)),
      Some(ZsetState::Inline { items, .. }) => {
        if range.is_empty() {
          return Ok(Reply::Integer(0));
        }
        let count = items.iter().filter(|&&(_, s)| range.contains(s)).count();
        return count_reply(count);
      }
      Some(ZsetState::Outline(head)) => head,
    };
    if head.len == 0 {
      return Ok(Reply::Integer(0));
    }
    let prefix = instance_subkey_prefix(&k, ZSET_SCORE_TAG, head.instance);
    let Some(bounds) = score_byte_range(&prefix, range)? else {
      return Ok(Reply::Integer(0));
    };
    let count = count_byte_range::<K>(&self.txn, &prefix, &bounds, None).await?;
    count_reply(count)
  }

  async fn zset_lex_count(&self, args: &[CmdArg<'_>]) -> Result<Reply> {
    let [key_arg, min_arg, max_arg] = args else {
      return Err(SYNTAX);
    };
    let range = parse_lex_range(min_arg.as_bytes(), max_arg.as_bytes())?;
    let k = key(self.head, key_arg.as_bytes());
    let head = match self.load_zset_state(&k).await? {
      None => return Ok(Reply::Integer(0)),
      Some(ZsetState::Inline { items, .. }) => {
        if range.is_empty() {
          return Ok(Reply::Integer(0));
        }
        let count = items.iter().filter(|(m, _)| range.contains(m)).count();
        return count_reply(count);
      }
      Some(ZsetState::Outline(head)) => head,
    };
    let prefix = instance_subkey_prefix(&k, ZSET_SCORE_TAG, head.instance);
    let count = match plan_lex_scan::<K>(&self.txn, &head, &prefix, range).await? {
      LexPlan::Empty => 0,
      LexPlan::Direct(bounds) => count_byte_range::<K>(&self.txn, &prefix, &bounds, None).await?,
      LexPlan::Filter => {
        let bounds = ByteRange {
          lo: prefix.clone(),
          hi: prefix_end(&prefix),
        };
        count_byte_range::<K>(&self.txn, &prefix, &bounds, Some(range)).await?
      }
    };
    count_reply(count)
  }

  async fn zset_rank(&self, args: &[CmdArg<'_>], rev: bool) -> Result<Reply> {
    let withscore = parse_rank_opts(args)?;
    let k = key(self.head, args[0].as_bytes());
    let member = args[1].as_bytes();
    let head = match self.load_zset_state(&k).await? {
      None => return Ok(Reply::Null),
      Some(ZsetState::Inline { items, .. }) => {
        let Some(pos) = items.iter().position(|(m, _)| m.as_slice() == member) else {
          return Ok(Reply::Null);
        };
        let rank = if rev { items.len() - 1 - pos } else { pos };
        let rank_i64 = i64::try_from(rank).map_err(|_| Failure::Storage)?;
        if withscore {
          return Ok(Reply::Array(vec![
            Reply::Integer(rank_i64),
            Reply::Double(items[pos].1),
          ]));
        }
        return Ok(Reply::Integer(rank_i64));
      }
      Some(ZsetState::Outline(head)) => head,
    };
    let mkey = instance_subkey(&k, ZSET_MEMBER_TAG, head.instance, member);
    let Some(raw) = self.txn.get(&mkey, None).await? else {
      return Ok(Reply::Null);
    };
    let score = decode_score_val(&raw)?;
    let target_skey = score_subkey(&k, head.instance, score, member)?;
    let prefix = instance_subkey_prefix(&k, ZSET_SCORE_TAG, head.instance);
    let bounds = if rev {
      let mut lo = target_skey;
      lo.push(0);
      ByteRange {
        lo,
        hi: prefix_end(&prefix),
      }
    } else {
      ByteRange {
        lo: prefix.clone(),
        hi: target_skey,
      }
    };
    let rank = count_byte_range::<K>(&self.txn, &prefix, &bounds, None).await?;
    if rank as u64 >= head.len {
      return Err(Failure::Storage);
    }
    let rank_i64 = i64::try_from(rank).map_err(|_| Failure::Storage)?;
    if withscore {
      return Ok(Reply::Array(vec![
        Reply::Integer(rank_i64),
        Reply::Double(score),
      ]));
    }
    Ok(Reply::Integer(rank_i64))
  }

  async fn zset_rem_range(&mut self, cmd: ZsetRangeCmd, args: &[CmdArg<'_>]) -> Result<Reply> {
    let [key_arg, a1, a2] = args else {
      return Err(SYNTAX);
    };
    let spec = match cmd {
      ZsetRangeCmd::ZremRangeByRank => RangeSpec::Rank {
        start: number::<i64>(a1.as_bytes())?,
        stop: number::<i64>(a2.as_bytes())?,
      },
      ZsetRangeCmd::ZremRangeByScore => {
        RangeSpec::Score(parse_score_range(a1.as_bytes(), a2.as_bytes())?)
      }
      ZsetRangeCmd::ZremRangeByLex => {
        RangeSpec::Lex(parse_lex_range(a1.as_bytes(), a2.as_bytes())?)
      }
      _ => return Err(SYNTAX),
    };
    let k = key(self.head, key_arg.as_bytes());
    let mut head = match self.load_zset_state(&k).await? {
      None => return Ok(Reply::Integer(0)),
      Some(ZsetState::Inline { expiry, mut items }) => {
        let query = RangeQuery {
          spec,
          rev: false,
          withscores: false,
          xx: false,
          offset: 0,
          count: -1,
        };
        let to_remove = resolve_inline_range_entries(&items, &query);
        if to_remove.is_empty() {
          return Ok(Reply::Integer(0));
        }
        let removed = to_remove.len();
        items.retain(|(m, _)| !to_remove.iter().any(|(rm, _)| rm == m));
        self.save_zset_items(k, expiry, items)?;
        return count_reply(removed);
      }
      Some(ZsetState::Outline(head)) => head,
    };
    let query = RangeQuery {
      spec,
      rev: false,
      withscores: false,
      xx: false,
      offset: 0,
      count: -1,
    };
    let items = resolve_range_entries::<K>(&self.txn, &head, &k, &query).await?;
    if items.is_empty() {
      return Ok(Reply::Integer(0));
    }
    let removed = items.len();
    for (member, score) in items {
      let mkey = instance_subkey(&k, ZSET_MEMBER_TAG, head.instance, &member);
      let skey = score_subkey(&k, head.instance, score, &member)?;
      self.delete(mkey)?;
      self.delete(skey)?;
      head.len = head.len.checked_sub(1).ok_or(Failure::Storage)?;
    }
    if head.len == 0 {
      self.delete_main_key(k, head.expiry)?;
    } else {
      self.put_instance_head(k, TAG_ZSET, &head)?;
    }
    count_reply(removed)
  }
}
