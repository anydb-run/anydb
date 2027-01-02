//! Extended sorted-set commands: `ZINCRBY`, `ZMPOP`, `ZMSCORE`, `ZPOPMAX`,
//! `ZPOPMIN`, `ZRANDMEMBER`, and `ZSCAN`.

use anydb_base::random_fill;
use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use byte_wild::glob_match;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  Batch, Failure, InstanceHead, Result, SYNTAX, TAG_ZSET,
  collection_scan::{
    DEFAULT_SCAN_COUNT, MAX_SCAN_WORK, SCAN_PAGE_SIZE, advance_page_cursor, decode_key_cursor,
    empty_scan_reply, encode_key_cursor, resolve_next_cursor, seek_start,
  },
  float,
  inline_pack::InlineZsetItem,
  inline_state::ZsetState,
  instance_subkey, instance_subkey_prefix, key, number, prefix_end,
  zset::{
    ZSET_MEMBER_TAG, ZSET_SCORE_TAG, batch_get_scores, decode_score_val, dedup_members,
    parse_score_subkey, score_subkey,
  },
  zset_range::scan_score_range,
};
use crate::Access;

const COUNT_POSITIVE: Failure = Failure::Command("ERR value is out of range, must be positive");
const MPOP_COUNT_POSITIVE: Failure = Failure::Command("ERR count should be greater than 0");
const NUMKEYS_POSITIVE: Failure = Failure::Command("ERR numkeys should be greater than 0");
const RANGE_OUT_OF_RANGE: Failure = Failure::Command("ERR value is out of range");

/// Hard ceiling on members returned by one `ZRANDMEMBER` call.
const MAX_SAMPLE_COUNT: usize = 100_000;

/// Dispatched command variants for extended sorted-set operations.
#[derive(Clone, Copy)]
pub(super) enum ZsetOpCmd {
  ZincrBy,
  Zmpop,
  Zmscore,
  ZpopMax,
  ZpopMin,
  ZrandMember,
  Zscan,
}

struct ZmpopSpec<'a, 'b> {
  keys: &'a [CmdArg<'b>],
  reverse: bool,
  count: u64,
}

struct ZscanOpts<'a> {
  after: Option<&'a [u8]>,
  pattern: Option<&'a [u8]>,
  count: usize,
  noscores: bool,
}

fn random_below(upper: u64) -> Result<u64> {
  if upper <= 1 {
    return Ok(0);
  }
  // Rejection sampling eliminates modulo bias across the full u64 range.
  let limit = u64::MAX - (u64::MAX % upper);
  let mut buf = [0_u8; 8];
  loop {
    random_fill(&mut buf).map_err(|_| Failure::Storage)?;
    let val = u64::from_le_bytes(buf);
    if val < limit {
      return Ok(val % upper);
    }
  }
}

fn shuffle_pairs(items: &mut [(Vec<u8>, f64)]) -> Result<()> {
  let len = items.len();
  if len <= 1 {
    return Ok(());
  }
  for i in (1..len).rev() {
    let j = usize::try_from(random_below((i as u64) + 1)?).map_err(|_| Failure::Storage)?;
    items.swap(i, j);
  }
  Ok(())
}

/// Picks `count` distinct sorted indices uniformly from `0..len` using Floyd's algorithm.
fn sample_unique_indices(len: u64, count: usize) -> Result<Vec<u64>> {
  let k = count as u64;
  if k > len {
    return Err(Failure::Storage);
  }
  let mut picked = HashSet::with_capacity(count);
  for j in (len - k)..len {
    let upper = j.checked_add(1).ok_or(Failure::Storage)?;
    let t = random_below(upper)?;
    if !picked.insert(t) {
      picked.insert(j);
    }
  }
  let mut out: Vec<u64> = picked.into_iter().collect();
  out.sort_unstable();
  Ok(out)
}

fn sample_count_limit(count: u64) -> Result<usize> {
  let take = usize::try_from(count).map_err(|_| RANGE_OUT_OF_RANGE)?;
  if take > MAX_SAMPLE_COUNT {
    return Err(RANGE_OUT_OF_RANGE);
  }
  Ok(take)
}

fn parse_zmpop<'a, 'b>(args: &'a [CmdArg<'b>]) -> Result<ZmpopSpec<'a, 'b>> {
  let numkeys = number::<i64>(args.first().ok_or(SYNTAX)?.as_bytes())?;
  if numkeys <= 0 {
    return Err(NUMKEYS_POSITIVE);
  }
  let numkeys = usize::try_from(numkeys).map_err(|_| SYNTAX)?;
  let key_end = numkeys.checked_add(1).ok_or(SYNTAX)?;
  let dir_raw = args.get(key_end).ok_or(SYNTAX)?.as_bytes();
  let reverse = if dir_raw.eq_ignore_ascii_case(b"MIN") {
    false
  } else if dir_raw.eq_ignore_ascii_case(b"MAX") {
    true
  } else {
    return Err(SYNTAX);
  };
  let count = match &args[key_end + 1..] {
    [] => 1_u64,
    [kw, val] if kw.as_bytes().eq_ignore_ascii_case(b"COUNT") => {
      let parsed = number::<i64>(val.as_bytes())?;
      if parsed <= 0 {
        return Err(MPOP_COUNT_POSITIVE);
      }
      u64::try_from(parsed).map_err(|_| Failure::Storage)?
    }
    _ => return Err(SYNTAX),
  };
  Ok(ZmpopSpec {
    keys: &args[1..key_end],
    reverse,
    count,
  })
}

fn parse_zpop_count(args: &[CmdArg<'_>]) -> Result<u64> {
  match args.len() {
    1 => Ok(1),
    2 => {
      let count = number::<i64>(args[1].as_bytes())?;
      if count < 0 {
        return Err(COUNT_POSITIVE);
      }
      u64::try_from(count).map_err(|_| Failure::Storage)
    }
    _ => Err(SYNTAX),
  }
}

fn parse_zrand_opts(args: &[CmdArg<'_>]) -> Result<(Option<i64>, bool)> {
  match args.len() {
    1 => Ok((None, false)),
    2 => Ok((Some(number::<i64>(args[1].as_bytes())?), false)),
    3 if args[2].as_bytes().eq_ignore_ascii_case(b"WITHSCORES") => {
      Ok((Some(number::<i64>(args[1].as_bytes())?), true))
    }
    _ => Err(SYNTAX),
  }
}

fn parse_zscan_opts<'a>(args: &'a [CmdArg<'_>]) -> Result<ZscanOpts<'a>> {
  if args.len() < 2 {
    return Err(SYNTAX);
  }
  let after = decode_key_cursor(args[1].as_bytes())?;
  let mut pattern = None;
  let mut count = DEFAULT_SCAN_COUNT;
  let mut noscores = false;
  let mut iter = args[2..].iter();
  while let Some(arg) = iter.next() {
    let opt = arg.as_bytes();
    if opt.eq_ignore_ascii_case(b"MATCH") {
      pattern = Some(iter.next().ok_or(SYNTAX)?.as_bytes());
    } else if opt.eq_ignore_ascii_case(b"COUNT") {
      let raw = iter.next().ok_or(SYNTAX)?.as_bytes();
      let parsed = number::<i64>(raw)?;
      if parsed < 1 {
        return Err(SYNTAX);
      }
      count = usize::try_from(parsed).unwrap_or(MAX_SCAN_WORK);
    } else if opt.eq_ignore_ascii_case(b"NOSCORES") {
      noscores = true;
    } else {
      return Err(SYNTAX);
    }
  }
  Ok(ZscanOpts {
    after,
    pattern,
    count,
    noscores,
  })
}

fn format_flat_items(items: Vec<(Vec<u8>, f64)>) -> Reply {
  let mut out = Vec::with_capacity(items.len() * 2);
  for (member, score) in items {
    out.push(Reply::Bulk(member));
    out.push(Reply::Double(score));
  }
  Reply::Array(out)
}

fn format_rand_reply(items: Vec<(Vec<u8>, f64)>, withscores: bool) -> Reply {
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

fn format_mpop_reply(key_raw: &[u8], items: Vec<(Vec<u8>, f64)>) -> Reply {
  let entries = items
    .into_iter()
    .map(|(member, score)| Reply::Array(vec![Reply::Bulk(member), Reply::Double(score)]))
    .collect();
  Reply::Array(vec![Reply::Bulk(key_raw.to_vec()), Reply::Array(entries)])
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Dispatches `ZINCRBY`, `ZMPOP`, `ZMSCORE`, `ZPOPMAX`, `ZPOPMIN`,
  /// `ZRANDMEMBER`, and `ZSCAN`.
  pub(super) async fn zset_ops(
    &mut self,
    access: &Access,
    cmd: ZsetOpCmd,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    if matches!(cmd, ZsetOpCmd::Zmpop) {
      return self.zset_mpop(access, args).await;
    }
    let first = args.first().ok_or(SYNTAX)?;
    let k = key(self.head, first.as_bytes());
    match cmd {
      ZsetOpCmd::ZincrBy => self.zset_incrby(k, args).await,
      ZsetOpCmd::Zmpop => Err(SYNTAX),
      ZsetOpCmd::Zmscore => self.zset_mscore(&k, args).await,
      ZsetOpCmd::ZpopMax => self.zset_pop(k, args, true).await,
      ZsetOpCmd::ZpopMin => self.zset_pop(k, args, false).await,
      ZsetOpCmd::ZrandMember => self.zset_randmember(&k, args).await,
      ZsetOpCmd::Zscan => self.zset_scan(&k, args).await,
    }
  }

  async fn zset_incrby(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 3 {
      return Err(SYNTAX);
    }
    // Validate increment before forwarding so flag-like tokens (e.g. `NX`)
    // report an invalid float instead of a `ZADD` syntax error.
    float(args[1].as_bytes())?;
    let forwarded = [
      CmdArg::Borrowed(args[0].as_bytes()),
      CmdArg::Borrowed(b"INCR"),
      CmdArg::Borrowed(args[1].as_bytes()),
      CmdArg::Borrowed(args[2].as_bytes()),
    ];
    self.zset_add(k, &forwarded).await
  }

  async fn zset_mscore(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() < 2 {
      return Err(SYNTAX);
    }
    let req = &args[1..];
    let head = match self.load_zset_state(k).await? {
      None => return Ok(Reply::Array(vec![Reply::Null; req.len()])),
      Some(ZsetState::Inline { items, .. }) => {
        let out = req
          .iter()
          .map(|arg| {
            items
              .iter()
              .find(|(m, _)| m.as_slice() == arg.as_bytes())
              .map_or(Reply::Null, |&(_, s)| Reply::Double(s))
          })
          .collect();
        return Ok(Reply::Array(out));
      }
      Some(ZsetState::Outline(head)) => head,
    };
    let members = dedup_members(req.iter().map(CmdArg::as_bytes));
    let scores = batch_get_scores::<K>(&self.txn, k, head.instance, &members).await?;
    let out = req
      .iter()
      .map(|arg| {
        scores
          .get(arg.as_bytes())
          .copied()
          .flatten()
          .map_or(Reply::Null, Reply::Double)
      })
      .collect();
    Ok(Reply::Array(out))
  }

  async fn pop_zset_entries(
    &mut self,
    k: Vec<u8>,
    head: &mut InstanceHead,
    reverse: bool,
    count: u64,
  ) -> Result<Vec<(Vec<u8>, f64)>> {
    let take = usize::try_from(count.min(head.len)).map_err(|_| Failure::Storage)?;
    if take == 0 {
      return Ok(Vec::new());
    }
    let prefix = instance_subkey_prefix(&k, ZSET_SCORE_TAG, head.instance);
    let popped = scan_score_range::<K>(&self.txn, &prefix, reverse, 0, take).await?;
    for (member, score) in &popped {
      let mkey = instance_subkey(&k, ZSET_MEMBER_TAG, head.instance, member);
      let skey = score_subkey(&k, head.instance, *score, member)?;
      self.delete(mkey)?;
      self.delete(skey)?;
      head.len = head.len.checked_sub(1).ok_or(Failure::Storage)?;
    }
    if head.len == 0 {
      self.delete_main_key(k, head.expiry)?;
    } else {
      self.put_instance_head(k, TAG_ZSET, head)?;
    }
    Ok(popped)
  }

  fn pop_inline_zset_entries(
    &mut self,
    k: Vec<u8>,
    expiry: u64,
    mut items: Vec<InlineZsetItem>,
    reverse: bool,
    count: u64,
  ) -> Result<Vec<InlineZsetItem>> {
    let take = usize::try_from(count.min(items.len() as u64)).map_err(|_| Failure::Storage)?;
    if take == 0 {
      return Ok(Vec::new());
    }
    let popped: Vec<InlineZsetItem> = if reverse {
      let split_at = items.len() - take;
      items.drain(split_at..).rev().collect()
    } else {
      items.drain(..take).collect()
    };
    self.save_zset_items(k, expiry, items)?;
    Ok(popped)
  }

  async fn zset_pop(&mut self, k: Vec<u8>, args: &[CmdArg<'_>], reverse: bool) -> Result<Reply> {
    let count = parse_zpop_count(args)?;
    let popped = match self.load_zset_state(&k).await? {
      None => return Ok(Reply::Array(Vec::new())),
      Some(ZsetState::Inline { expiry, items }) => {
        if items.is_empty() || count == 0 {
          return Ok(Reply::Array(Vec::new()));
        }
        self.pop_inline_zset_entries(k, expiry, items, reverse, count)?
      }
      Some(ZsetState::Outline(mut head)) => {
        if head.len == 0 || count == 0 {
          return Ok(Reply::Array(Vec::new()));
        }
        self.pop_zset_entries(k, &mut head, reverse, count).await?
      }
    };
    Ok(format_flat_items(popped))
  }

  async fn zset_mpop(&mut self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    let spec = parse_zmpop(args)?;
    // Authorize every declared key before inspecting or mutating any of them.
    for key_arg in spec.keys {
      access.check(key_arg.as_bytes(), true)?;
    }
    for key_arg in spec.keys {
      let key_raw = key_arg.as_bytes();
      let k = key(self.head, key_raw);
      match self.load_zset_state(&k).await? {
        None => continue,
        Some(ZsetState::Inline { expiry, items }) => {
          if items.is_empty() {
            continue;
          }
          let popped = self.pop_inline_zset_entries(k, expiry, items, spec.reverse, spec.count)?;
          return Ok(format_mpop_reply(key_raw, popped));
        }
        Some(ZsetState::Outline(mut head)) => {
          if head.len == 0 {
            continue;
          }
          let popped = self
            .pop_zset_entries(k, &mut head, spec.reverse, spec.count)
            .await?;
          return Ok(format_mpop_reply(key_raw, popped));
        }
      }
    }
    Ok(Reply::NullArray)
  }

  async fn pick_one_zset_item(
    &self,
    prefix: &[u8],
    len: u64,
    target: u64,
  ) -> Result<(Vec<u8>, f64)> {
    let half = len / 2;
    let (reverse, skip) = if target <= half {
      (
        false,
        usize::try_from(target).map_err(|_| Failure::Storage)?,
      )
    } else {
      let from_tail = (len - 1).checked_sub(target).ok_or(Failure::Storage)?;
      (
        true,
        usize::try_from(from_tail).map_err(|_| Failure::Storage)?,
      )
    };
    let mut items = scan_score_range::<K>(&self.txn, prefix, reverse, skip, 1).await?;
    items.pop().ok_or(Failure::Storage)
  }

  async fn fetch_zset_at(
    &self,
    prefix: &[u8],
    targets: &[u64],
  ) -> Result<Vec<(u64, (Vec<u8>, f64))>> {
    if targets.is_empty() {
      return Ok(Vec::new());
    }
    let last_target = *targets.last().ok_or(Failure::Storage)?;
    let end = prefix_end(prefix);
    let mut cursor = prefix.to_vec();
    let mut batch = KvBatch::new();
    let mut out = Vec::with_capacity(targets.len());
    let mut idx = 0_u64;
    let mut next_pos = 0_usize;
    loop {
      let remaining = last_target
        .checked_sub(idx)
        .and_then(|d| d.checked_add(1))
        .ok_or(Failure::Storage)?;
      let page_limit = usize::try_from(remaining)
        .unwrap_or(SCAN_PAGE_SIZE)
        .min(SCAN_PAGE_SIZE);
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor, end.clone(), page_limit),
          &mut batch,
          None,
        )
        .await?;
      if batch.is_empty() {
        return Err(Failure::Storage);
      }
      for (raw_key, _) in batch.iter() {
        if let Some(&target) = targets.get(next_pos)
          && idx == target
        {
          let (score, member) = parse_score_subkey(prefix, raw_key)?;
          out.push((target, (member.to_vec(), score)));
          next_pos += 1;
          if next_pos == targets.len() {
            return Ok(out);
          }
        }
        idx = idx.checked_add(1).ok_or(Failure::Storage)?;
      }
      match status {
        ScanStatus::Exhausted => return Err(Failure::Storage),
        ScanStatus::More(_) => {
          cursor = advance_page_cursor(&batch, &end)?.ok_or(Failure::Storage)?;
        }
      }
    }
  }

  async fn zset_randmember(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    let (requested, withscores) = parse_zrand_opts(args)?;
    let head = match self.load_zset_state(k).await? {
      None => {
        return Ok(if requested.is_some() {
          Reply::Array(Vec::new())
        } else {
          Reply::Null
        });
      }
      Some(ZsetState::Inline { mut items, .. }) => {
        if items.is_empty() {
          return Ok(if requested.is_some() {
            Reply::Array(Vec::new())
          } else {
            Reply::Null
          });
        }
        let Some(count) = requested else {
          let idx = random_below(items.len() as u64)? as usize;
          return Ok(Reply::Bulk(items.swap_remove(idx).0));
        };
        if count == 0 {
          return Ok(Reply::Array(Vec::new()));
        }
        if count > 0 {
          let take = sample_count_limit((count as u64).min(items.len() as u64))?;
          shuffle_pairs(&mut items)?;
          items.truncate(take);
          return Ok(format_rand_reply(items, withscores));
        }
        let take = sample_count_limit(count.unsigned_abs())?;
        let mut out = Vec::with_capacity(take);
        for _ in 0..take {
          let idx = random_below(items.len() as u64)? as usize;
          let item = items.get(idx).ok_or(Failure::Storage)?;
          out.push(item.clone());
        }
        return Ok(format_rand_reply(out, withscores));
      }
      Some(ZsetState::Outline(head)) => head,
    };
    if head.len == 0 {
      return Ok(if requested.is_some() {
        Reply::Array(Vec::new())
      } else {
        Reply::Null
      });
    }
    let prefix = instance_subkey_prefix(k, ZSET_SCORE_TAG, head.instance);
    let Some(count) = requested else {
      let target = random_below(head.len)?;
      let (member, _) = self.pick_one_zset_item(&prefix, head.len, target).await?;
      return Ok(Reply::Bulk(member));
    };
    if count == 0 {
      return Ok(Reply::Array(Vec::new()));
    }
    if count > 0 {
      let take = sample_count_limit((count as u64).min(head.len))?;
      let mut items = if take as u64 == head.len {
        scan_score_range::<K>(&self.txn, &prefix, false, 0, take).await?
      } else {
        let targets = sample_unique_indices(head.len, take)?;
        self
          .fetch_zset_at(&prefix, &targets)
          .await?
          .into_iter()
          .map(|(_, item)| item)
          .collect()
      };
      shuffle_pairs(&mut items)?;
      return Ok(format_rand_reply(items, withscores));
    }
    // Use unsigned_abs so i64::MIN never overflows negation.
    let take = sample_count_limit(count.unsigned_abs())?;
    let mut order = Vec::with_capacity(take);
    for _ in 0..take {
      order.push(random_below(head.len)?);
    }
    let mut targets = order.clone();
    targets.sort_unstable();
    targets.dedup();
    let fetched = self.fetch_zset_at(&prefix, &targets).await?;
    let mut map: HashMap<u64, (Vec<u8>, f64)> = HashMap::with_capacity(fetched.len());
    for (idx, item) in fetched {
      map.insert(idx, item);
    }
    let mut out = Vec::with_capacity(take);
    for idx in order {
      let item = map.get(&idx).ok_or(Failure::Storage)?;
      out.push(item.clone());
    }
    Ok(format_rand_reply(out, withscores))
  }

  async fn zset_scan(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    let opts = parse_zscan_opts(args)?;
    let head = match self.load_zset_state(k).await? {
      None => return Ok(empty_scan_reply()),
      Some(ZsetState::Inline { mut items, .. }) => {
        items.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let start = match opts.after {
          None => 0,
          Some(after) => items.partition_point(|(m, _)| m.as_slice() <= after),
        };
        let slice = &items[start..];
        let take = slice.len().min(opts.count);
        let mut out = Vec::new();
        for &(ref member, score) in &slice[..take] {
          if opts.pattern.is_none_or(|pat| glob_match(pat, member)) {
            out.push(Reply::Bulk(member.clone()));
            if !opts.noscores {
              out.push(Reply::Double(score));
            }
          }
        }
        let next_cursor = if take < slice.len() {
          encode_key_cursor(&slice[take - 1].0)
        } else {
          b"0".to_vec()
        };
        return Ok(Reply::Array(vec![
          Reply::Bulk(next_cursor),
          Reply::Array(out),
        ]));
      }
      Some(ZsetState::Outline(head)) => head,
    };
    let prefix = instance_subkey_prefix(k, ZSET_MEMBER_TAG, head.instance);
    let end = prefix_end(&prefix);
    let mut cursor = seek_start(&prefix, opts.after);
    if !end.is_empty() && cursor >= end {
      return Ok(empty_scan_reply());
    }
    let page_limit = opts.count.min(MAX_SCAN_WORK);
    let mut scanned = 0_usize;
    let mut total_work = 0_usize;
    let mut last_suffix: Option<Vec<u8>> = None;
    let mut out = Vec::new();
    let mut batch = KvBatch::new();
    let mut exhausted = false;
    while scanned < page_limit && total_work < MAX_SCAN_WORK {
      let work_left = MAX_SCAN_WORK - total_work;
      let take = (page_limit - scanned).min(work_left).min(SCAN_PAGE_SIZE);
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor.clone(), end.clone(), take),
          &mut batch,
          None,
        )
        .await?;
      if batch.is_empty() {
        exhausted = true;
        break;
      }
      for (raw_key, raw_val) in batch.iter() {
        total_work += 1;
        scanned += 1;
        let member = raw_key
          .strip_prefix(prefix.as_slice())
          .ok_or(Failure::Storage)?;
        last_suffix = Some(member.to_vec());
        if opts.pattern.is_none_or(|pat| glob_match(pat, member)) {
          out.push(Reply::Bulk(member.to_vec()));
          if !opts.noscores {
            out.push(Reply::Double(decode_score_val(raw_val)?));
          }
        }
      }
      match status {
        ScanStatus::Exhausted => {
          exhausted = true;
          break;
        }
        ScanStatus::More(_) => match advance_page_cursor(&batch, &end)? {
          Some(next) => cursor = next,
          None => {
            exhausted = true;
            break;
          }
        },
      }
    }
    let next_cursor =
      resolve_next_cursor(&self.txn, cursor, end, last_suffix.as_deref(), exhausted).await?;
    Ok(Reply::Array(vec![
      Reply::Bulk(next_cursor),
      Reply::Array(out),
    ]))
  }
}
