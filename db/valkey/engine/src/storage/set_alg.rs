//! Streaming multi-key set algebra commands (`SDIFF`, `SINTER`, `SUNION`, `SINTERCARD`, `*STORE`).

use core::cmp::Reverse;

use anydb_ddl::ValkeyDbHead;
use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use ihash::{HashSet, HashSetExt};

use super::{
  Batch, Failure, InstanceHead, Result, SYNTAX, TAG_SET, WRONGTYPE, decode_instance_head,
  inline_pack::{ENC_INLINE, INLINE_MAX_BYTES, INLINE_MAX_LEN, decode_inline_set},
  instance_subkey, instance_subkey_prefix, key, number, prefix_end,
  set::SET_SUBKEY_TAG,
  split,
};
use crate::Access;

/// Upper bound on keys fetched in one `batch_get` call.
const MEMBER_BATCH_LIMIT: usize = 1024;
/// Upper bound on member subkeys requested per scan page.
const SET_ALG_PAGE_LIMIT: usize = 1024;

const NUMKEYS_POSITIVE: Failure = Failure::Command("ERR numkeys should be greater than 0");
const NUMKEYS_EXCEEDS_ARGS: Failure =
  Failure::Command("ERR Number of keys can't be greater than number of args");
const LIMIT_NEGATIVE: Failure = Failure::Command("ERR LIMIT can't be negative");

/// Set algebra commands operating across one or more set keys.
#[derive(Clone, Copy)]
pub(super) enum SetAlgCmd {
  Sdiff,
  SdiffStore,
  Sinter,
  SinterCard,
  SinterStore,
  Sunion,
  SunionStore,
}

#[derive(Clone, Copy)]
enum SetAlgOp {
  Diff,
  Inter,
  Union,
}

#[derive(Clone, Copy)]
enum OutputKind<'a> {
  Collect,
  Count { limit: u64 },
  Store { dest: &'a [u8] },
}

struct ParsedArgs<'a, 'b> {
  op: SetAlgOp,
  output: OutputKind<'a>,
  sources: &'a [CmdArg<'b>],
}

enum SetSource {
  Inline(Vec<Vec<u8>>),
  Outline(InstanceHead),
}

struct SetRef {
  key: Vec<u8>,
  source: SetSource,
}

impl SetRef {
  fn len(&self) -> u64 {
    match &self.source {
      SetSource::Inline(members) => members.len() as u64,
      SetSource::Outline(head) => head.len,
    }
  }

  fn instance_id(&self) -> Option<u128> {
    match &self.source {
      SetSource::Inline(_) => None,
      SetSource::Outline(head) => Some(head.instance),
    }
  }
}

struct LoadedSources {
  live: Vec<SetRef>,
  first_missing: bool,
  first_repeated: bool,
  has_empty: bool,
}

enum SetScanner<'a> {
  Inline {
    members: &'a [Vec<u8>],
    pos: usize,
    done: bool,
  },
  Outline {
    prefix: Vec<u8>,
    end: Vec<u8>,
    cursor: Vec<u8>,
    expected: usize,
    seen: usize,
    done: bool,
  },
}

impl<'a> SetScanner<'a> {
  fn is_done(&self) -> bool {
    match self {
      Self::Inline { done, .. } | Self::Outline { done, .. } => *done,
    }
  }
}

enum SetOutput {
  Collect(Vec<Reply>),
  Count {
    count: u64,
    limit: u64,
  },
  Store {
    dest_key: Vec<u8>,
    instance: u128,
    inline: Option<Vec<Vec<u8>>>,
    bytes: usize,
    count: u64,
  },
}

fn count_i64(count: u64) -> Result<i64> {
  i64::try_from(count).map_err(|_| Failure::Storage)
}

fn parse_sintercard<'a, 'b>(args: &'a [CmdArg<'b>]) -> Result<(&'a [CmdArg<'b>], u64)> {
  let numkeys = number::<i64>(args.first().ok_or(SYNTAX)?.as_bytes())?;
  if numkeys <= 0 {
    return Err(NUMKEYS_POSITIVE);
  }
  let remaining = i64::try_from(args.len() - 1).map_err(|_| NUMKEYS_EXCEEDS_ARGS)?;
  if numkeys > remaining {
    return Err(NUMKEYS_EXCEEDS_ARGS);
  }
  let key_end = 1 + usize::try_from(numkeys).map_err(|_| NUMKEYS_EXCEEDS_ARGS)?;
  let limit = match &args[key_end..] {
    [] => 0_u64,
    [kw, val] if kw.as_bytes().eq_ignore_ascii_case(b"LIMIT") => {
      let parsed = number::<i64>(val.as_bytes())?;
      if parsed < 0 {
        return Err(LIMIT_NEGATIVE);
      }
      parsed as u64
    }
    _ => return Err(SYNTAX),
  };
  Ok((&args[1..key_end], limit))
}

fn parse_args<'a, 'b>(cmd: SetAlgCmd, args: &'a [CmdArg<'b>]) -> Result<ParsedArgs<'a, 'b>> {
  let require_sources = |slice: &'a [CmdArg<'b>]| {
    if slice.is_empty() {
      Err(SYNTAX)
    } else {
      Ok(slice)
    }
  };
  let require_store = |slice: &'a [CmdArg<'b>]| {
    if slice.len() < 2 {
      Err(SYNTAX)
    } else {
      Ok((slice[0].as_bytes(), &slice[1..]))
    }
  };
  match cmd {
    SetAlgCmd::Sdiff => Ok(ParsedArgs {
      op: SetAlgOp::Diff,
      output: OutputKind::Collect,
      sources: require_sources(args)?,
    }),
    SetAlgCmd::SdiffStore => {
      let (dest, sources) = require_store(args)?;
      Ok(ParsedArgs {
        op: SetAlgOp::Diff,
        output: OutputKind::Store { dest },
        sources,
      })
    }
    SetAlgCmd::Sinter => Ok(ParsedArgs {
      op: SetAlgOp::Inter,
      output: OutputKind::Collect,
      sources: require_sources(args)?,
    }),
    SetAlgCmd::SinterCard => {
      let (sources, limit) = parse_sintercard(args)?;
      Ok(ParsedArgs {
        op: SetAlgOp::Inter,
        output: OutputKind::Count { limit },
        sources,
      })
    }
    SetAlgCmd::SinterStore => {
      let (dest, sources) = require_store(args)?;
      Ok(ParsedArgs {
        op: SetAlgOp::Inter,
        output: OutputKind::Store { dest },
        sources,
      })
    }
    SetAlgCmd::Sunion => Ok(ParsedArgs {
      op: SetAlgOp::Union,
      output: OutputKind::Collect,
      sources: require_sources(args)?,
    }),
    SetAlgCmd::SunionStore => {
      let (dest, sources) = require_store(args)?;
      Ok(ParsedArgs {
        op: SetAlgOp::Union,
        output: OutputKind::Store { dest },
        sources,
      })
    }
  }
}

fn check_access(access: &Access, output: OutputKind<'_>, sources: &[CmdArg<'_>]) -> Result<()> {
  if let OutputKind::Store { dest } = output {
    access.check(dest, true)?;
  }
  for src in sources {
    access.check(src.as_bytes(), false)?;
  }
  Ok(())
}

fn decode_live_set_source(raw: Option<&[u8]>, now: u64) -> Result<Option<SetSource>> {
  let Some(raw) = raw else {
    return Ok(None);
  };
  let (expiry, tag, body) = split(raw)?;
  if expiry != 0 && expiry <= now {
    return Ok(None);
  }
  if tag != TAG_SET {
    return Err(WRONGTYPE);
  }
  if body.first().copied() == Some(ENC_INLINE) {
    let members = decode_inline_set(body)?;
    if members.is_empty() {
      return Ok(None);
    }
    return Ok(Some(SetSource::Inline(members)));
  }
  let (instance, len) = decode_instance_head(body)?;
  if len == 0 {
    return Ok(None);
  }
  Ok(Some(SetSource::Outline(InstanceHead {
    expiry,
    instance,
    len,
    has_field_ttl: false,
  })))
}

fn dedup_source_keys(head: ValkeyDbHead, sources: &[CmdArg<'_>]) -> (Vec<Vec<u8>>, bool) {
  let first_raw = sources.first().map(CmdArg::as_bytes).unwrap_or_default();
  let first_repeated = sources[1..].iter().any(|s| s.as_bytes() == first_raw);
  let mut seen = HashSet::with_capacity(sources.len());
  let mut unique = Vec::with_capacity(sources.len());
  for src in sources {
    let raw = src.as_bytes();
    if seen.insert(raw) {
      unique.push(key(head, raw));
    }
  }
  (unique, first_repeated)
}

fn fresh_instance_excluding<K: KvStore>(
  batch: &mut Batch<'_, K>,
  sources: &[SetRef],
) -> Result<u128> {
  // Keep the staged destination instance distinct from every source instance so
  // overlapping `dest == source` commands read the untouched original snapshot.
  loop {
    let candidate = batch.next_instance_id()?;
    if sources.iter().all(|s| s.instance_id() != Some(candidate)) {
      return Ok(candidate);
    }
  }
}

async fn finish_empty<K: KvStore>(kind: OutputKind<'_>, batch: &mut Batch<'_, K>) -> Result<Reply> {
  match kind {
    OutputKind::Collect => Ok(Reply::Set(Vec::new())),
    OutputKind::Count { .. } => Ok(Reply::Integer(0)),
    OutputKind::Store { dest } => {
      batch
        .delete_existing_main_key(key(batch.head, dest))
        .await?;
      Ok(Reply::Integer(0))
    }
  }
}

impl<'a> SetScanner<'a> {
  fn new(set: &'a SetRef) -> Result<Self> {
    match &set.source {
      SetSource::Inline(members) => Ok(Self::Inline {
        members,
        pos: 0,
        done: members.is_empty(),
      }),
      SetSource::Outline(head) => {
        let expected = usize::try_from(head.len).map_err(|_| Failure::Storage)?;
        let prefix = instance_subkey_prefix(&set.key, SET_SUBKEY_TAG, head.instance);
        let end = prefix_end(&prefix);
        let cursor = prefix.clone();
        Ok(Self::Outline {
          prefix,
          end,
          cursor,
          expected,
          seen: 0,
          done: expected == 0,
        })
      }
    }
  }

  async fn next_page<K: KvStore>(
    &mut self,
    txn: &K::Txn,
    page_limit: usize,
    batch: &mut KvBatch,
  ) -> Result<Vec<Vec<u8>>> {
    if self.is_done() || page_limit == 0 {
      return Ok(Vec::new());
    }
    match self {
      Self::Inline { members, pos, done } => {
        let end = (*pos).saturating_add(page_limit).min(members.len());
        let page = members[*pos..end].to_vec();
        *pos = end;
        if *pos >= members.len() {
          *done = true;
        }
        Ok(page)
      }
      Self::Outline {
        prefix,
        end,
        cursor,
        expected,
        seen,
        done,
      } => {
        let remaining = (*expected).checked_sub(*seen).ok_or(Failure::Storage)?;
        let limit = remaining.min(page_limit);
        let status = txn
          .scan_into(
            &KeyRange::forward(cursor.clone(), end.clone(), limit),
            batch,
            None,
          )
          .await?;
        let mut page = Vec::with_capacity(batch.len());
        for (subkey, _) in batch.iter() {
          let member = subkey
            .strip_prefix(prefix.as_slice())
            .ok_or(Failure::Storage)?;
          page.push(member.to_vec());
        }
        *seen = (*seen).checked_add(page.len()).ok_or(Failure::Storage)?;
        if *seen > *expected {
          return Err(Failure::Storage);
        }
        match status {
          ScanStatus::Exhausted => {
            if *seen != *expected {
              return Err(Failure::Storage);
            }
            *done = true;
          }
          ScanStatus::More(_) => {
            if *seen == *expected {
              return Err(Failure::Storage);
            }
            let last = batch
              .iter()
              .last()
              .map(|(subkey, _)| subkey)
              .ok_or(Failure::Storage)?;
            // Append 0x00 so prefix-overlapping members like `a\0` are never skipped.
            let mut next = last.to_vec();
            next.push(0);
            if !end.is_empty() && next >= *end {
              return Err(Failure::Storage);
            }
            *cursor = next;
          }
        }
        Ok(page)
      }
    }
  }
}

/// Filters `candidates` in place, keeping members whose presence in `other` matches `keep_present`.
async fn filter_by_membership<K: KvStore>(
  txn: &K::Txn,
  other: &SetRef,
  candidates: &mut Vec<Vec<u8>>,
  keep_present: bool,
) -> Result<()> {
  if candidates.is_empty() {
    return Ok(());
  }
  let other_head = match &other.source {
    SetSource::Inline(members) => {
      candidates.retain(|member| {
        members
          .binary_search_by(|m| m.as_slice().cmp(member.as_slice()))
          .is_ok()
          == keep_present
      });
      return Ok(());
    }
    SetSource::Outline(head) => head,
  };
  let mut write_idx = 0_usize;
  let mut chunk_start = 0_usize;
  let mut subkeys = Vec::with_capacity(candidates.len().min(MEMBER_BATCH_LIMIT));
  while chunk_start < candidates.len() {
    let chunk_end = (chunk_start + MEMBER_BATCH_LIMIT).min(candidates.len());
    subkeys.clear();
    for member in &candidates[chunk_start..chunk_end] {
      subkeys.push(instance_subkey(
        &other.key,
        SET_SUBKEY_TAG,
        other_head.instance,
        member,
      ));
    }
    let refs: Vec<&[u8]> = subkeys.iter().map(Vec::as_slice).collect();
    let found = txn.batch_get(&refs, None).await?;
    if found.len() != subkeys.len() {
      return Err(Failure::Storage);
    }
    for (idx, exists) in found.into_iter().enumerate() {
      if exists.is_some() == keep_present {
        let src_idx = chunk_start + idx;
        if write_idx != src_idx {
          candidates.swap(write_idx, src_idx);
        }
        write_idx += 1;
      }
    }
    chunk_start = chunk_end;
  }
  candidates.truncate(write_idx);
  Ok(())
}

impl SetOutput {
  fn init<K: KvStore>(
    kind: OutputKind<'_>,
    batch: &mut Batch<'_, K>,
    sources: &[SetRef],
  ) -> Result<Self> {
    match kind {
      OutputKind::Collect => Ok(Self::Collect(Vec::new())),
      OutputKind::Count { limit } => Ok(Self::Count { count: 0, limit }),
      OutputKind::Store { dest } => Ok(Self::Store {
        dest_key: key(batch.head, dest),
        instance: fresh_instance_excluding(batch, sources)?,
        inline: Some(Vec::new()),
        bytes: 0,
        count: 0,
      }),
    }
  }

  fn push<K: KvStore>(&mut self, batch: &mut Batch<'_, K>, member: Vec<u8>) -> Result<bool> {
    match self {
      Self::Collect(items) => {
        items.push(Reply::Bulk(member));
        Ok(false)
      }
      Self::Count { count, limit } => {
        *count = count.checked_add(1).ok_or(Failure::Storage)?;
        Ok(*limit > 0 && *count >= *limit)
      }
      Self::Store {
        dest_key,
        instance,
        inline,
        bytes,
        count,
      } => {
        if let Some(buf) = inline {
          let next_bytes = (*bytes).saturating_add(member.len());
          if buf.len() < INLINE_MAX_LEN && next_bytes <= INLINE_MAX_BYTES {
            *bytes = next_bytes;
            buf.push(member);
            *count = count.checked_add(1).ok_or(Failure::Storage)?;
            return Ok(false);
          }
          for buffered in buf.drain(..) {
            let subkey = instance_subkey(dest_key, SET_SUBKEY_TAG, *instance, &buffered);
            batch.put(subkey, Vec::new())?;
          }
          *inline = None;
        }
        let subkey = instance_subkey(dest_key, SET_SUBKEY_TAG, *instance, &member);
        batch.put(subkey, Vec::new())?;
        *count = count.checked_add(1).ok_or(Failure::Storage)?;
        Ok(false)
      }
    }
  }

  fn remaining_limit(&self) -> Option<u64> {
    match *self {
      Self::Count { count, limit } if limit > 0 => Some(limit.saturating_sub(count)),
      _ => None,
    }
  }

  async fn finish<K: KvStore>(self, batch: &mut Batch<'_, K>) -> Result<Reply> {
    match self {
      Self::Collect(items) => Ok(Reply::Set(items)),
      Self::Count { count, .. } => Ok(Reply::Integer(count_i64(count)?)),
      Self::Store {
        dest_key,
        instance,
        inline,
        count,
        ..
      } => {
        if count == 0 {
          batch.delete_existing_main_key(dest_key).await?;
          return Ok(Reply::Integer(0));
        }
        batch.clear_existing_expire_index(&dest_key).await?;
        if let Some(members) = inline {
          batch.save_set_members(dest_key, 0, members)?;
        } else {
          let head = InstanceHead {
            expiry: 0,
            instance,
            len: count,
            has_field_ttl: false,
          };
          batch.put_instance_head(dest_key, TAG_SET, &head)?;
        }
        Ok(Reply::Integer(count_i64(count)?))
      }
    }
  }
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Executes `SDIFF`, `SDIFFSTORE`, `SINTER`, `SINTERCARD`, `SINTERSTORE`, `SUNION`, `SUNIONSTORE`.
  pub(super) async fn set_alg(
    &mut self,
    access: &Access,
    cmd: SetAlgCmd,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    let parsed = parse_args(cmd, args)?;
    check_access(access, parsed.output, parsed.sources)?;
    let mut loaded = self.load_set_sources(parsed.sources).await?;
    match parsed.op {
      SetAlgOp::Inter => {
        if loaded.has_empty || loaded.live.is_empty() {
          return finish_empty(parsed.output, self).await;
        }
        loaded.live.sort_unstable_by_key(SetRef::len);
        if let OutputKind::Count { limit } = parsed.output
          && loaded.live.len() == 1
        {
          let card = loaded.live[0].len();
          let count = if limit > 0 { card.min(limit) } else { card };
          return Ok(Reply::Integer(count_i64(count)?));
        }
        let mut output = SetOutput::init(parsed.output, self, &loaded.live)?;
        let (driver, others) = loaded.live.split_first().ok_or(Failure::Storage)?;
        self
          .run_filtered_scan(driver, others, true, &mut output)
          .await?;
        output.finish(self).await
      }
      SetAlgOp::Diff => {
        if loaded.first_missing || loaded.first_repeated || loaded.live.is_empty() {
          return finish_empty(parsed.output, self).await;
        }
        let mut output = SetOutput::init(parsed.output, self, &loaded.live)?;
        let (driver, others) = loaded.live.split_first_mut().ok_or(Failure::Storage)?;
        others.sort_unstable_by_key(|s| Reverse(s.len()));
        self
          .run_filtered_scan(driver, others, false, &mut output)
          .await?;
        output.finish(self).await
      }
      SetAlgOp::Union => {
        if loaded.live.is_empty() {
          return finish_empty(parsed.output, self).await;
        }
        loaded.live.sort_unstable_by_key(|s| Reverse(s.len()));
        let mut output = SetOutput::init(parsed.output, self, &loaded.live)?;
        self.run_union_scan(&loaded.live, &mut output).await?;
        output.finish(self).await
      }
    }
  }

  async fn load_set_sources(&self, sources: &[CmdArg<'_>]) -> Result<LoadedSources> {
    let (unique_keys, first_repeated) = dedup_source_keys(self.head, sources);
    let mut live = Vec::with_capacity(unique_keys.len());
    let mut first_missing = false;
    let mut has_empty = false;
    let mut start = 0_usize;
    while start < unique_keys.len() {
      let end = (start + MEMBER_BATCH_LIMIT).min(unique_keys.len());
      let refs: Vec<&[u8]> = unique_keys[start..end].iter().map(Vec::as_slice).collect();
      let found = self.txn.batch_get(&refs, None).await?;
      if found.len() != refs.len() {
        return Err(Failure::Storage);
      }
      for (offset, raw) in found.into_iter().enumerate() {
        let idx = start + offset;
        match decode_live_set_source(raw.as_deref(), self.now)? {
          Some(source) => live.push(SetRef {
            key: unique_keys[idx].clone(),
            source,
          }),
          None => {
            has_empty = true;
            if idx == 0 {
              first_missing = true;
            }
          }
        }
      }
      start = end;
    }
    Ok(LoadedSources {
      live,
      first_missing,
      first_repeated,
      has_empty,
    })
  }

  async fn run_filtered_scan(
    &mut self,
    driver: &SetRef,
    others: &[SetRef],
    keep_present: bool,
    output: &mut SetOutput,
  ) -> Result<()> {
    let mut scanner = SetScanner::new(driver)?;
    let mut scan_batch = KvBatch::new();
    let mut probe_budget = match *output {
      SetOutput::Count { limit, .. } if limit > 0 => usize::try_from(limit)
        .unwrap_or(SET_ALG_PAGE_LIMIT)
        .clamp(1, SET_ALG_PAGE_LIMIT),
      _ => SET_ALG_PAGE_LIMIT,
    };
    while !scanner.is_done() {
      let rem_before = output.remaining_limit();
      let mut candidates = scanner
        .next_page::<K>(&self.txn, probe_budget, &mut scan_batch)
        .await?;
      if candidates.is_empty() {
        continue;
      }
      for other in others {
        if candidates.is_empty() {
          break;
        }
        filter_by_membership::<K>(&self.txn, other, &mut candidates, keep_present).await?;
      }
      let matched = candidates.len() as u64;
      for member in candidates {
        if output.push(self, member)? {
          return Ok(());
        }
      }
      if let Some(rem) = rem_before
        && matched < rem
        && probe_budget < SET_ALG_PAGE_LIMIT
      {
        probe_budget = probe_budget.saturating_mul(2).min(SET_ALG_PAGE_LIMIT);
      }
    }
    Ok(())
  }

  async fn run_union_scan(&mut self, sets: &[SetRef], output: &mut SetOutput) -> Result<()> {
    let mut scan_batch = KvBatch::new();
    if let [only] = sets {
      let mut scanner = SetScanner::new(only)?;
      while !scanner.is_done() {
        let page = scanner
          .next_page::<K>(&self.txn, SET_ALG_PAGE_LIMIT, &mut scan_batch)
          .await?;
        for member in page {
          if output.push(self, member)? {
            return Ok(());
          }
        }
      }
      return Ok(());
    }
    let mut seen: HashSet<Vec<u8>> = HashSet::new();
    for set in sets {
      let mut scanner = SetScanner::new(set)?;
      while !scanner.is_done() {
        let page = scanner
          .next_page::<K>(&self.txn, SET_ALG_PAGE_LIMIT, &mut scan_batch)
          .await?;
        for member in page {
          if !seen.contains(&member) {
            seen.insert(member.clone());
            if output.push(self, member)? {
              return Ok(());
            }
          }
        }
      }
    }
    Ok(())
  }
}
