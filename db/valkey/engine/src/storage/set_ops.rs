//! Extended set commands: `SISMEMBER [XX]`, `SMISMEMBER`, `SMOVE`, `SPOP`, `SRANDMEMBER`, `SSCAN`.

use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use byte_wild::glob_match;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  Batch, Failure, InstanceHead, Result, SYNTAX, TAG_SET, WRONGTYPE,
  collection_scan::{
    DEFAULT_SCAN_COUNT, MAX_SCAN_WORK, SCAN_PAGE_SIZE, advance_page_cursor, decode_key_cursor,
    empty_scan_reply, encode_key_cursor, resolve_next_cursor, seek_start,
  },
  decode_instance_head_ext,
  inline_pack::{ENC_INLINE, inline_set_contains, try_encode_inline_set},
  inline_state::SetState,
  instance_subkey, instance_subkey_prefix, key, number, pack_tag, prefix_end,
  set::SET_SUBKEY_TAG,
  split,
};
use crate::Access;

const COUNT_POSITIVE: Failure = Failure::Command("ERR value is out of range, must be positive");
const RANGE_OUT_OF_RANGE: Failure = Failure::Command("ERR value is out of range");

/// Upper bound on member subkeys fetched in one `batch_get` call.
const MEMBER_BATCH_LIMIT: usize = 1024;
/// Hard ceiling on members returned by one `SPOP` or `SRANDMEMBER` call.
const MAX_SAMPLE_COUNT: usize = 100_000;

/// Dispatched command variants for extended set operations.
#[derive(Clone, Copy)]
pub(super) enum SetOpsCmd {
  Smismember,
  Smove,
  Spop,
  Srandmember,
  Sscan,
}

struct SscanOpts<'a> {
  after: Option<&'a [u8]>,
  pattern: Option<&'a [u8]>,
  count: usize,
}

fn random_below(upper: u64) -> Result<u64> {
  if upper <= 1 {
    return Ok(0);
  }
  // Rejection sampling eliminates modulo bias across the full u64 range.
  let limit = u64::MAX - (u64::MAX % upper);
  let mut buf = [0_u8; 8];
  loop {
    anydb_base::random_fill(&mut buf).map_err(|_| Failure::Storage)?;
    let val = u64::from_le_bytes(buf);
    if val < limit {
      return Ok(val % upper);
    }
  }
}

fn shuffle_bytes(items: &mut [Vec<u8>]) -> Result<()> {
  let len = items.len();
  if len <= 1 {
    return Ok(());
  }
  for i in (1..len).rev() {
    let j = random_below((i + 1) as u64)? as usize;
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

fn parse_sscan_opts<'a>(args: &'a [CmdArg<'_>]) -> Result<SscanOpts<'a>> {
  if args.len() < 2 {
    return Err(SYNTAX);
  }
  let after = decode_key_cursor(args[1].as_bytes())?;
  let mut pattern = None;
  let mut count = DEFAULT_SCAN_COUNT;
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
    } else {
      return Err(SYNTAX);
    }
  }
  Ok(SscanOpts {
    after,
    pattern,
    count,
  })
}

fn sample_count_limit(count: u64) -> Result<usize> {
  let take = usize::try_from(count).map_err(|_| RANGE_OUT_OF_RANGE)?;
  if take > MAX_SAMPLE_COUNT {
    return Err(RANGE_OUT_OF_RANGE);
  }
  Ok(take)
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Dispatches `SMISMEMBER`, `SMOVE`, `SPOP`, `SRANDMEMBER`, and `SSCAN`.
  pub(super) async fn set_ops(
    &mut self,
    access: &Access,
    cmd: SetOpsCmd,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    if matches!(cmd, SetOpsCmd::Smove) {
      return self.set_move(access, args).await;
    }
    let first = args.first().ok_or(SYNTAX)?;
    let k = key(self.head, first.as_bytes());
    match cmd {
      SetOpsCmd::Smismember => self.set_mismember(&k, args).await,
      SetOpsCmd::Smove => Err(SYNTAX),
      SetOpsCmd::Spop => self.set_pop(k, args).await,
      SetOpsCmd::Srandmember => self.set_randmember(&k, args).await,
      SetOpsCmd::Sscan => self.set_scan(&k, args).await,
    }
  }

  /// Executes `SISMEMBER <key> <member> [XX]`.
  pub(super) async fn set_ismember(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    let xx = match args.len() {
      2 => false,
      3 if args[2].as_bytes().eq_ignore_ascii_case(b"XX") => true,
      _ => return Err(SYNTAX),
    };
    let Some(raw) = self.txn.get(k, None).await? else {
      return Ok(Reply::Integer(if xx { -1 } else { 0 }));
    };
    let (expiry, tag, body) = split(&raw)?;
    if expiry != 0 && expiry <= self.now {
      return Ok(Reply::Integer(if xx { -1 } else { 0 }));
    }
    if tag != TAG_SET {
      return Err(WRONGTYPE);
    }
    let exists = if body.first().copied() == Some(ENC_INLINE) {
      inline_set_contains(body, args[1].as_bytes())?
    } else {
      let (instance, ..) = decode_instance_head_ext(body)?;
      let subkey = instance_subkey(k, SET_SUBKEY_TAG, instance, args[1].as_bytes());
      self.txn.get(&subkey, None).await?.is_some()
    };
    Ok(Reply::Integer(i64::from(exists)))
  }

  async fn set_mismember(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() < 2 {
      return Err(SYNTAX);
    }
    let head = match self.load_set_state(k).await? {
      None => return Ok(Reply::Array(vec![Reply::Integer(0); args.len() - 1])),
      Some(SetState::Inline { members, .. }) => {
        let out = args[1..]
          .iter()
          .map(|arg| {
            let exists = members
              .binary_search_by(|m| m.as_slice().cmp(arg.as_bytes()))
              .is_ok();
            Reply::Integer(i64::from(exists))
          })
          .collect();
        return Ok(Reply::Array(out));
      }
      Some(SetState::Outline(head)) => head,
    };
    let req = &args[1..];
    let mut unique: Vec<&[u8]> = Vec::with_capacity(req.len());
    let mut seen: HashSet<&[u8]> = HashSet::with_capacity(req.len());
    for arg in req {
      let member = arg.as_bytes();
      if seen.insert(member) {
        unique.push(member);
      }
    }
    let mut present: HashSet<&[u8]> = HashSet::with_capacity(unique.len());
    let mut subkeys = Vec::with_capacity(unique.len().min(MEMBER_BATCH_LIMIT));
    for group in unique.chunks(MEMBER_BATCH_LIMIT) {
      subkeys.clear();
      for &member in group {
        subkeys.push(instance_subkey(k, SET_SUBKEY_TAG, head.instance, member));
      }
      let refs: Vec<&[u8]> = subkeys.iter().map(Vec::as_slice).collect();
      let found = self.txn.batch_get(&refs, None).await?;
      if found.len() != group.len() {
        return Err(Failure::Storage);
      }
      for (&member, val) in group.iter().zip(found) {
        if val.is_some() {
          present.insert(member);
        }
      }
    }
    let out = req
      .iter()
      .map(|arg| Reply::Integer(i64::from(present.contains(arg.as_bytes()))))
      .collect();
    Ok(Reply::Array(out))
  }

  async fn set_move(&mut self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 3 {
      return Err(SYNTAX);
    }
    let src_raw = args[0].as_bytes();
    let dst_raw = args[1].as_bytes();
    let member = args[2].as_bytes();
    access.check(src_raw, true)?;
    access.check(dst_raw, true)?;
    let src_key = key(self.head, src_raw);
    let Some(src_state) = self.load_set_state(&src_key).await? else {
      return Ok(Reply::Integer(0));
    };
    if src_raw == dst_raw {
      let exists = match src_state {
        SetState::Inline { members, .. } => members
          .binary_search_by(|m| m.as_slice().cmp(member))
          .is_ok(),
        SetState::Outline(src_head) => {
          let subkey = instance_subkey(&src_key, SET_SUBKEY_TAG, src_head.instance, member);
          self.txn.get(&subkey, None).await?.is_some()
        }
      };
      return Ok(Reply::Integer(i64::from(exists)));
    }
    let dst_key = key(self.head, dst_raw);
    // Validate destination type before mutating the source set.
    let dst_state = self.load_set_state(&dst_key).await?;
    match src_state {
      SetState::Inline {
        expiry,
        mut members,
      } => {
        let Ok(idx) = members.binary_search_by(|m| m.as_slice().cmp(member)) else {
          return Ok(Reply::Integer(0));
        };
        members.remove(idx);
        self.save_set_members(src_key, expiry, members)?;
      }
      SetState::Outline(mut src_head) => {
        let src_subkey = instance_subkey(&src_key, SET_SUBKEY_TAG, src_head.instance, member);
        if self.txn.get(&src_subkey, None).await?.is_none() {
          return Ok(Reply::Integer(0));
        }
        self.delete(src_subkey)?;
        src_head.len = src_head.len.checked_sub(1).ok_or(Failure::Storage)?;
        if src_head.len == 0 {
          self.delete_main_key(src_key, src_head.expiry)?;
        } else {
          self.put_instance_head(src_key, TAG_SET, &src_head)?;
        }
      }
    }
    match dst_state {
      Some(SetState::Inline {
        expiry,
        mut members,
      }) => {
        if let Err(idx) = members.binary_search_by(|m| m.as_slice().cmp(member)) {
          members.insert(idx, member.to_vec());
          self.save_set_members(dst_key, expiry, members)?;
        }
      }
      Some(SetState::Outline(mut dst_head)) => {
        let dst_subkey = instance_subkey(&dst_key, SET_SUBKEY_TAG, dst_head.instance, member);
        if self.txn.get(&dst_subkey, None).await?.is_none() {
          self.put(dst_subkey, Vec::new())?;
          dst_head.len = dst_head.len.checked_add(1).ok_or(Failure::Storage)?;
          self.put_instance_head(dst_key, TAG_SET, &dst_head)?;
        }
      }
      None => {
        if let Some(encoded) = try_encode_inline_set(1, [member])? {
          self.put(dst_key, pack_tag(TAG_SET, &encoded, 0))?;
        } else {
          let instance = self.next_instance_id()?;
          let dst_subkey = instance_subkey(&dst_key, SET_SUBKEY_TAG, instance, member);
          self.put(dst_subkey, Vec::new())?;
          let dst_head = InstanceHead {
            expiry: 0,
            instance,
            len: 1,
            has_field_ttl: false,
          };
          self.put_instance_head(dst_key, TAG_SET, &dst_head)?;
        }
      }
    }
    Ok(Reply::Integer(1))
  }

  async fn fetch_members_at(
    &self,
    k: &[u8],
    head: InstanceHead,
    targets: &[u64],
  ) -> Result<Vec<(u64, Vec<u8>)>> {
    if targets.is_empty() {
      return Ok(Vec::new());
    }
    let last_target = *targets.last().ok_or(Failure::Storage)?;
    let prefix = instance_subkey_prefix(k, SET_SUBKEY_TAG, head.instance);
    let end = prefix_end(&prefix);
    let mut cursor = prefix.clone();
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
          let member = raw_key
            .strip_prefix(prefix.as_slice())
            .ok_or(Failure::Storage)?;
          out.push((target, member.to_vec()));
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

  async fn fetch_all_members(&self, k: &[u8], head: InstanceHead) -> Result<Vec<Vec<u8>>> {
    let limit = usize::try_from(head.len).map_err(|_| Failure::Storage)?;
    if limit == 0 {
      return Ok(Vec::new());
    }
    let prefix = instance_subkey_prefix(k, SET_SUBKEY_TAG, head.instance);
    let end = prefix_end(&prefix);
    let mut cursor = prefix.clone();
    let mut batch = KvBatch::new();
    let mut out = Vec::with_capacity(limit.min(SCAN_PAGE_SIZE));
    loop {
      let remaining = limit.checked_sub(out.len()).ok_or(Failure::Storage)?;
      let page_limit = remaining.min(SCAN_PAGE_SIZE);
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor, end.clone(), page_limit),
          &mut batch,
          None,
        )
        .await?;
      for (raw_key, _) in batch.iter() {
        let member = raw_key
          .strip_prefix(prefix.as_slice())
          .ok_or(Failure::Storage)?;
        out.push(member.to_vec());
      }
      if out.len() > limit {
        return Err(Failure::Storage);
      }
      match status {
        ScanStatus::Exhausted => break,
        ScanStatus::More(_) => {
          if out.len() == limit {
            return Err(Failure::Storage);
          }
          cursor = advance_page_cursor(&batch, &end)?.ok_or(Failure::Storage)?;
        }
      }
    }
    if out.len() as u64 != head.len {
      return Err(Failure::Storage);
    }
    Ok(out)
  }

  async fn set_pop(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let requested = match args.len() {
      1 => None,
      2 => {
        let count = number::<i64>(args[1].as_bytes())?;
        if count < 0 {
          return Err(COUNT_POSITIVE);
        }
        Some(count as u64)
      }
      _ => return Err(SYNTAX),
    };
    let mut head = match self.load_set_state(&k).await? {
      None => {
        return Ok(if requested.is_some() {
          Reply::Array(Vec::new())
        } else {
          Reply::NullBulk
        });
      }
      Some(SetState::Inline {
        expiry,
        mut members,
      }) => {
        if members.is_empty() {
          return Ok(if requested.is_some() {
            Reply::Array(Vec::new())
          } else {
            Reply::NullBulk
          });
        }
        let Some(count) = requested else {
          let idx = random_below(members.len() as u64)? as usize;
          let member = members.swap_remove(idx);
          self.save_set_members(k, expiry, members)?;
          return Ok(Reply::Bulk(member));
        };
        if count == 0 {
          return Ok(Reply::Array(Vec::new()));
        }
        let take = sample_count_limit(count.min(members.len() as u64))?;
        shuffle_bytes(&mut members)?;
        let popped: Vec<Reply> = members.drain(..take).map(Reply::Bulk).collect();
        self.save_set_members(k, expiry, members)?;
        return Ok(Reply::Array(popped));
      }
      Some(SetState::Outline(head)) => head,
    };
    if head.len == 0 {
      return Ok(if requested.is_some() {
        Reply::Array(Vec::new())
      } else {
        Reply::NullBulk
      });
    }
    let Some(count) = requested else {
      let target = random_below(head.len)?;
      let mut found = self.fetch_members_at(&k, head, &[target]).await?;
      let (_, member) = found.pop().ok_or(Failure::Storage)?;
      let subkey = instance_subkey(&k, SET_SUBKEY_TAG, head.instance, &member);
      self.delete(subkey)?;
      head.len = head.len.checked_sub(1).ok_or(Failure::Storage)?;
      if head.len == 0 {
        self.delete_main_key(k, head.expiry)?;
      } else {
        self.put_instance_head(k, TAG_SET, &head)?;
      }
      return Ok(Reply::Bulk(member));
    };
    if count == 0 {
      return Ok(Reply::Array(Vec::new()));
    }
    let take = sample_count_limit(count.min(head.len))?;
    let mut members = if take as u64 == head.len {
      self.fetch_all_members(&k, head).await?
    } else {
      let targets = sample_unique_indices(head.len, take)?;
      self
        .fetch_members_at(&k, head, &targets)
        .await?
        .into_iter()
        .map(|(_, member)| member)
        .collect()
    };
    for member in &members {
      let subkey = instance_subkey(&k, SET_SUBKEY_TAG, head.instance, member);
      self.delete(subkey)?;
    }
    head.len = head
      .len
      .checked_sub(members.len() as u64)
      .ok_or(Failure::Storage)?;
    if head.len == 0 {
      self.delete_main_key(k, head.expiry)?;
    } else {
      self.put_instance_head(k, TAG_SET, &head)?;
    }
    shuffle_bytes(&mut members)?;
    Ok(Reply::Array(members.into_iter().map(Reply::Bulk).collect()))
  }

  async fn set_randmember(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    let requested = match args.len() {
      1 => None,
      2 => Some(number::<i64>(args[1].as_bytes())?),
      _ => return Err(SYNTAX),
    };
    let head = match self.load_set_state(k).await? {
      None => {
        return Ok(if requested.is_some() {
          Reply::Array(Vec::new())
        } else {
          Reply::NullBulk
        });
      }
      Some(SetState::Inline { mut members, .. }) => {
        if members.is_empty() {
          return Ok(if requested.is_some() {
            Reply::Array(Vec::new())
          } else {
            Reply::NullBulk
          });
        }
        let Some(count) = requested else {
          let idx = random_below(members.len() as u64)? as usize;
          return Ok(Reply::Bulk(members.swap_remove(idx)));
        };
        if count == 0 {
          return Ok(Reply::Array(Vec::new()));
        }
        if count > 0 {
          let take = sample_count_limit((count as u64).min(members.len() as u64))?;
          shuffle_bytes(&mut members)?;
          members.truncate(take);
          return Ok(Reply::Array(members.into_iter().map(Reply::Bulk).collect()));
        }
        let take = sample_count_limit(count.unsigned_abs())?;
        let mut out = Vec::with_capacity(take);
        for _ in 0..take {
          let idx = random_below(members.len() as u64)? as usize;
          let member = members.get(idx).ok_or(Failure::Storage)?;
          out.push(Reply::Bulk(member.clone()));
        }
        return Ok(Reply::Array(out));
      }
      Some(SetState::Outline(head)) => head,
    };
    if head.len == 0 {
      return Ok(if requested.is_some() {
        Reply::Array(Vec::new())
      } else {
        Reply::NullBulk
      });
    }
    let Some(count) = requested else {
      let target = random_below(head.len)?;
      let mut found = self.fetch_members_at(k, head, &[target]).await?;
      let (_, member) = found.pop().ok_or(Failure::Storage)?;
      return Ok(Reply::Bulk(member));
    };
    if count == 0 {
      return Ok(Reply::Array(Vec::new()));
    }
    if count > 0 {
      let take = sample_count_limit((count as u64).min(head.len))?;
      let mut members = if take as u64 == head.len {
        self.fetch_all_members(k, head).await?
      } else {
        let targets = sample_unique_indices(head.len, take)?;
        self
          .fetch_members_at(k, head, &targets)
          .await?
          .into_iter()
          .map(|(_, member)| member)
          .collect()
      };
      shuffle_bytes(&mut members)?;
      return Ok(Reply::Array(members.into_iter().map(Reply::Bulk).collect()));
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
    let fetched = self.fetch_members_at(k, head, &targets).await?;
    let mut map: HashMap<u64, Vec<u8>> = HashMap::with_capacity(fetched.len());
    for (idx, member) in fetched {
      map.insert(idx, member);
    }
    let mut out = Vec::with_capacity(take);
    for idx in order {
      let member = map.get(&idx).ok_or(Failure::Storage)?;
      out.push(Reply::Bulk(member.clone()));
    }
    Ok(Reply::Array(out))
  }

  async fn set_scan(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    let opts = parse_sscan_opts(args)?;
    let head = match self.load_set_state(k).await? {
      None => return Ok(empty_scan_reply()),
      Some(SetState::Inline { members, .. }) => {
        let start = match opts.after {
          None => 0,
          Some(after) => members.partition_point(|m| m.as_slice() <= after),
        };
        let slice = &members[start..];
        let take = slice.len().min(opts.count);
        let mut out = Vec::new();
        for member in &slice[..take] {
          if opts.pattern.is_none_or(|pat| glob_match(pat, member)) {
            out.push(Reply::Bulk(member.clone()));
          }
        }
        let next_cursor = if take < slice.len() {
          encode_key_cursor(&slice[take - 1])
        } else {
          b"0".to_vec()
        };
        return Ok(Reply::Array(vec![
          Reply::Bulk(next_cursor),
          Reply::Array(out),
        ]));
      }
      Some(SetState::Outline(head)) => head,
    };
    let prefix = instance_subkey_prefix(k, SET_SUBKEY_TAG, head.instance);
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
      for (raw_key, _) in batch.iter() {
        total_work += 1;
        scanned += 1;
        let member = raw_key
          .strip_prefix(prefix.as_slice())
          .ok_or(Failure::Storage)?;
        last_suffix = Some(member.to_vec());
        if opts.pattern.is_none_or(|pat| glob_match(pat, member)) {
          out.push(Reply::Bulk(member.to_vec()));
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
