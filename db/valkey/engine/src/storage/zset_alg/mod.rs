//! Multi-key sorted-set algebra commands (`ZDIFF`, `ZINTER`, `ZINTERCARD`, `ZUNION`, `*STORE`).

mod parse;

use core::cmp::Reverse;

use anydb_ddl::ValkeyDbHead;
use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use ihash::{HashMap, HashMapExt};
pub(super) use parse::ZsetAlgCmd;
use parse::{
  Aggregate, AlgOp, OutputKind, aggregate_score, apply_weight, check_access, cmp_entry,
  decode_score_val, encode_score_val, fold_weighted, normalize_score, parse_args,
};

use super::{
  Batch, Failure, InstanceHead, Result, TAG_SET, TAG_ZSET, WRONGTYPE, count_reply,
  decode_instance_head, instance_subkey, instance_subkey_prefix, key, prefix_end,
  set::SET_SUBKEY_TAG,
  split,
  zset::{ZSET_MEMBER_TAG, ZSET_SCORE_TAG, decode_ord_score, encode_ord_score},
};
use crate::Access;

/// Upper bound on keys fetched in one `batch_get` call.
const MEMBER_BATCH_LIMIT: usize = 1024;
/// Upper bound on subkeys requested per scan page.
const ZALG_PAGE_LIMIT: usize = 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
enum SourceKind {
  Set,
  Zset,
}

struct SourceRef {
  key: Vec<u8>,
  kind: SourceKind,
  head: InstanceHead,
}

struct LoadedSources {
  unique: Vec<SourceRef>,
  inputs: Vec<(usize, f64)>,
  first_missing: bool,
  first_repeated: bool,
  has_empty: bool,
  dest_exists: Option<bool>,
}

struct SourceScanner {
  kind: SourceKind,
  prefix: Vec<u8>,
  end: Vec<u8>,
  cursor: Vec<u8>,
  expected: usize,
  seen: usize,
  done: bool,
}

struct InterCandidate {
  member: Vec<u8>,
  scores: Vec<f64>,
}

struct DeduplicatedSources {
  keys: Vec<Vec<u8>>,
  positions: Vec<usize>,
  first_repeated: bool,
  dest_pos: Option<usize>,
}

fn score_subkey(key: &[u8], instance: u128, score: f64, member: &[u8]) -> Result<Vec<u8>> {
  let ord = encode_ord_score(score)?;
  let mut out = instance_subkey_prefix(key, ZSET_SCORE_TAG, instance);
  out.reserve(ord.len() + member.len());
  out.extend_from_slice(&ord);
  out.extend_from_slice(member);
  Ok(out)
}

fn parse_score_subkey<'a>(prefix: &[u8], full_key: &'a [u8]) -> Result<(f64, &'a [u8])> {
  let rest = full_key.strip_prefix(prefix).ok_or(Failure::Storage)?;
  let (score_bytes, member) = rest.split_first_chunk::<8>().ok_or(Failure::Storage)?;
  let score = decode_ord_score(*score_bytes)?;
  Ok((score, member))
}

fn decode_live_source(raw: Option<&[u8]>, now: u64) -> Result<Option<(SourceKind, InstanceHead)>> {
  let Some(raw) = raw else {
    return Ok(None);
  };
  let (expiry, tag, body) = split(raw)?;
  if expiry != 0 && expiry <= now {
    return Ok(None);
  }
  let kind = match tag {
    TAG_SET => SourceKind::Set,
    TAG_ZSET => SourceKind::Zset,
    _ => return Err(WRONGTYPE),
  };
  let (instance, len) = decode_instance_head(body)?;
  if len == 0 {
    return Ok(None);
  }
  Ok(Some((
    kind,
    InstanceHead {
      expiry,
      instance,
      len,
      has_field_ttl: false,
    },
  )))
}

fn dedup_source_keys(
  head: ValkeyDbHead,
  sources: &[CmdArg<'_>],
  dest: Option<&[u8]>,
) -> DeduplicatedSources {
  let first_raw = sources.first().map(CmdArg::as_bytes).unwrap_or_default();
  let first_repeated = sources[1..].iter().any(|s| s.as_bytes() == first_raw);
  let mut seen: HashMap<&[u8], usize> = HashMap::with_capacity(sources.len());
  let mut keys = Vec::with_capacity(sources.len());
  let mut positions = Vec::with_capacity(sources.len());
  for src in sources {
    let raw = src.as_bytes();
    let idx = if let Some(&existing) = seen.get(raw) {
      existing
    } else {
      let next = keys.len();
      seen.insert(raw, next);
      keys.push(key(head, raw));
      next
    };
    positions.push(idx);
  }
  let dest_pos = dest.and_then(|raw| seen.get(raw).copied());
  DeduplicatedSources {
    keys,
    positions,
    first_repeated,
    dest_pos,
  }
}

fn fresh_instance_excluding<K: KvStore>(
  batch: &mut Batch<'_, K>,
  sources: &[SourceRef],
) -> Result<u128> {
  // Keep the staged destination instance distinct from every live source so
  // `dest == source` commands read the untouched original snapshot.
  loop {
    let candidate = batch.next_instance_id()?;
    if sources.iter().all(|s| s.head.instance != candidate) {
      return Ok(candidate);
    }
  }
}

fn format_entries(entries: Vec<(Vec<u8>, f64)>, withscores: bool) -> Reply {
  if withscores {
    return Reply::Pairs(
      entries
        .into_iter()
        .map(|(member, score)| (Reply::Bulk(member), Reply::Double(normalize_score(score))))
        .collect(),
    );
  }
  Reply::Array(
    entries
      .into_iter()
      .map(|(member, _)| Reply::Bulk(member))
      .collect(),
  )
}

async fn finish_empty<K: KvStore>(
  kind: OutputKind<'_>,
  dest_exists: Option<bool>,
  batch: &mut Batch<'_, K>,
) -> Result<Reply> {
  match kind {
    OutputKind::Collect { .. } => Ok(Reply::Array(Vec::new())),
    OutputKind::Count { .. } => Ok(Reply::Integer(0)),
    OutputKind::Store { dest } => {
      let dest_key = key(batch.head, dest);
      let should_delete = match dest_exists {
        Some(exists) => exists,
        None => batch.txn.get(&dest_key, None).await?.is_some(),
      };
      if should_delete {
        batch.delete_existing_main_key(dest_key).await?;
      }
      Ok(Reply::Integer(0))
    }
  }
}

async fn finish_entries<K: KvStore>(
  kind: OutputKind<'_>,
  entries: Vec<(Vec<u8>, f64)>,
  loaded: &LoadedSources,
  batch: &mut Batch<'_, K>,
) -> Result<Reply> {
  if entries.is_empty() {
    return finish_empty(kind, loaded.dest_exists, batch).await;
  }
  match kind {
    OutputKind::Collect { withscores } => Ok(format_entries(entries, withscores)),
    OutputKind::Count { .. } => Ok(Reply::Integer(
      i64::try_from(entries.len()).map_err(|_| Failure::Storage)?,
    )),
    OutputKind::Store { dest } => {
      let dest_key = key(batch.head, dest);
      batch.clear_existing_expire_index(&dest_key).await?;
      let instance = fresh_instance_excluding(batch, &loaded.unique)?;
      let len = u64::try_from(entries.len()).map_err(|_| Failure::Storage)?;
      for (member, score) in &entries {
        let score = normalize_score(*score);
        let mkey = instance_subkey(&dest_key, ZSET_MEMBER_TAG, instance, member);
        let skey = score_subkey(&dest_key, instance, score, member)?;
        batch.put(mkey, encode_score_val(score).to_vec())?;
        batch.put(skey, Vec::new())?;
      }
      let head = InstanceHead {
        expiry: 0,
        instance,
        len,
        has_field_ttl: false,
      };
      batch.put_instance_head(dest_key, TAG_ZSET, &head)?;
      count_reply(entries.len())
    }
  }
}

impl SourceScanner {
  fn new(source: &SourceRef) -> Result<Self> {
    let expected = usize::try_from(source.head.len).map_err(|_| Failure::Storage)?;
    let tag = match source.kind {
      SourceKind::Set => SET_SUBKEY_TAG,
      SourceKind::Zset => ZSET_SCORE_TAG,
    };
    let prefix = instance_subkey_prefix(&source.key, tag, source.head.instance);
    let end = prefix_end(&prefix);
    let cursor = prefix.clone();
    Ok(Self {
      kind: source.kind,
      prefix,
      end,
      cursor,
      expected,
      seen: 0,
      done: expected == 0,
    })
  }

  async fn next_page<K: KvStore>(
    &mut self,
    txn: &K::Txn,
    page_limit: usize,
    batch: &mut KvBatch,
  ) -> Result<Vec<(Vec<u8>, f64)>> {
    if self.done || page_limit == 0 {
      return Ok(Vec::new());
    }
    let remaining = self
      .expected
      .checked_sub(self.seen)
      .ok_or(Failure::Storage)?;
    let limit = remaining.min(page_limit);
    let status = txn
      .scan_into(
        &KeyRange::forward(self.cursor.clone(), self.end.clone(), limit),
        batch,
        None,
      )
      .await?;
    let mut page = Vec::with_capacity(batch.len());
    for (subkey, _) in batch.iter() {
      match self.kind {
        SourceKind::Set => {
          let member = subkey
            .strip_prefix(self.prefix.as_slice())
            .ok_or(Failure::Storage)?;
          page.push((member.to_vec(), 1.0));
        }
        SourceKind::Zset => {
          let (score, member) = parse_score_subkey(&self.prefix, subkey)?;
          page.push((member.to_vec(), score));
        }
      }
    }
    self.seen = self.seen.checked_add(page.len()).ok_or(Failure::Storage)?;
    if self.seen > self.expected {
      return Err(Failure::Storage);
    }
    match status {
      ScanStatus::Exhausted => {
        if self.seen != self.expected {
          return Err(Failure::Storage);
        }
        self.done = true;
      }
      ScanStatus::More(_) => {
        if self.seen == self.expected {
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
        if !self.end.is_empty() && next >= self.end {
          return Err(Failure::Storage);
        }
        self.cursor = next;
      }
    }
    Ok(page)
  }
}

fn member_subkey(source: &SourceRef, member: &[u8]) -> Vec<u8> {
  let tag = match source.kind {
    SourceKind::Set => SET_SUBKEY_TAG,
    SourceKind::Zset => ZSET_MEMBER_TAG,
  };
  instance_subkey(&source.key, tag, source.head.instance, member)
}

/// Filters `candidates` in place by membership presence in `other`.
async fn filter_by_presence<K: KvStore, T>(
  txn: &K::Txn,
  other: &SourceRef,
  candidates: &mut Vec<T>,
  keep_present: bool,
  member_of: impl Fn(&T) -> &[u8],
) -> Result<()> {
  if candidates.is_empty() {
    return Ok(());
  }
  let mut write_idx = 0_usize;
  let mut chunk_start = 0_usize;
  let mut subkeys = Vec::with_capacity(candidates.len().min(MEMBER_BATCH_LIMIT));
  while chunk_start < candidates.len() {
    let chunk_end = (chunk_start + MEMBER_BATCH_LIMIT).min(candidates.len());
    subkeys.clear();
    for item in &candidates[chunk_start..chunk_end] {
      subkeys.push(member_subkey(other, member_of(item)));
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

/// Filters `candidates` in place to members present in `other`, recording their scores.
async fn filter_by_score<K: KvStore>(
  txn: &K::Txn,
  other: &SourceRef,
  other_idx: usize,
  candidates: &mut Vec<InterCandidate>,
) -> Result<()> {
  if candidates.is_empty() {
    return Ok(());
  }
  let mut write_idx = 0_usize;
  let mut chunk_start = 0_usize;
  let mut subkeys = Vec::with_capacity(candidates.len().min(MEMBER_BATCH_LIMIT));
  while chunk_start < candidates.len() {
    let chunk_end = (chunk_start + MEMBER_BATCH_LIMIT).min(candidates.len());
    subkeys.clear();
    for item in &candidates[chunk_start..chunk_end] {
      subkeys.push(member_subkey(other, &item.member));
    }
    let refs: Vec<&[u8]> = subkeys.iter().map(Vec::as_slice).collect();
    let found = txn.batch_get(&refs, None).await?;
    if found.len() != subkeys.len() {
      return Err(Failure::Storage);
    }
    for (idx, raw) in found.into_iter().enumerate() {
      let Some(raw) = raw else {
        continue;
      };
      let score = match other.kind {
        SourceKind::Set => 1.0,
        SourceKind::Zset => decode_score_val(&raw)?,
      };
      let src_idx = chunk_start + idx;
      let slot = candidates[src_idx]
        .scores
        .get_mut(other_idx)
        .ok_or(Failure::Storage)?;
      *slot = score;
      if write_idx != src_idx {
        candidates.swap(write_idx, src_idx);
      }
      write_idx += 1;
    }
    chunk_start = chunk_end;
  }
  candidates.truncate(write_idx);
  Ok(())
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Executes `ZDIFF`, `ZDIFFSTORE`, `ZINTER`, `ZINTERCARD`, `ZINTERSTORE`, `ZUNION`, `ZUNIONSTORE`.
  pub(super) async fn zset_alg(
    &mut self,
    access: &Access,
    cmd: ZsetAlgCmd,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    let parsed = parse_args(cmd, args)?;
    check_access(access, parsed.output, parsed.sources)?;
    let dest = match parsed.output {
      OutputKind::Store { dest } => Some(dest),
      OutputKind::Collect { .. } | OutputKind::Count { .. } => None,
    };
    let loaded = self
      .load_zset_sources(parsed.sources, &parsed.weights, dest)
      .await?;
    match (parsed.op, parsed.output) {
      (AlgOp::Diff, _) => self.exec_zdiff(&loaded, parsed.output).await,
      (AlgOp::Inter, OutputKind::Count { limit }) => self.exec_zintercard(&loaded, limit).await,
      (AlgOp::Inter, _) => self.exec_zinter(&loaded, parsed.agg, parsed.output).await,
      (AlgOp::Union, _) => self.exec_zunion(&loaded, parsed.agg, parsed.output).await,
    }
  }

  async fn load_zset_sources(
    &self,
    sources: &[CmdArg<'_>],
    weights: &[f64],
    dest: Option<&[u8]>,
  ) -> Result<LoadedSources> {
    let dedup = dedup_source_keys(self.head, sources, dest);
    let mut live_by_pos: Vec<Option<usize>> = vec![None; dedup.keys.len()];
    let mut unique = Vec::with_capacity(dedup.keys.len());
    let mut first_missing = false;
    let mut has_empty = false;
    let mut dest_exists = None;
    let mut start = 0_usize;
    while start < dedup.keys.len() {
      let end = (start + MEMBER_BATCH_LIMIT).min(dedup.keys.len());
      let refs: Vec<&[u8]> = dedup.keys[start..end].iter().map(Vec::as_slice).collect();
      let found = self.txn.batch_get(&refs, None).await?;
      if found.len() != refs.len() {
        return Err(Failure::Storage);
      }
      for (offset, raw) in found.into_iter().enumerate() {
        let pos = start + offset;
        if dedup.dest_pos == Some(pos) {
          dest_exists = Some(raw.is_some());
        }
        match decode_live_source(raw.as_deref(), self.now)? {
          Some((kind, head)) => {
            let live_idx = unique.len();
            unique.push(SourceRef {
              key: dedup.keys[pos].clone(),
              kind,
              head,
            });
            live_by_pos[pos] = Some(live_idx);
          }
          None => {
            has_empty = true;
            if pos == 0 {
              first_missing = true;
            }
          }
        }
      }
      start = end;
    }
    let mut inputs = Vec::with_capacity(dedup.positions.len());
    if !weights.is_empty() {
      for (idx, &pos) in dedup.positions.iter().enumerate() {
        if let Some(live_idx) = live_by_pos[pos] {
          inputs.push((live_idx, weights[idx]));
        }
      }
    }
    Ok(LoadedSources {
      unique,
      inputs,
      first_missing,
      first_repeated: dedup.first_repeated,
      has_empty,
      dest_exists,
    })
  }

  async fn exec_zdiff(&mut self, loaded: &LoadedSources, output: OutputKind<'_>) -> Result<Reply> {
    if loaded.first_missing || loaded.first_repeated || loaded.unique.is_empty() {
      return finish_empty(output, loaded.dest_exists, self).await;
    }
    let (driver, rest) = loaded.unique.split_first().ok_or(Failure::Storage)?;
    let mut others: Vec<&SourceRef> = rest.iter().collect();
    // Probe largest sets first so subtracting them drops candidates earliest.
    others.sort_unstable_by_key(|s| Reverse(s.head.len));
    let mut scanner = SourceScanner::new(driver)?;
    let mut scan_batch = KvBatch::new();
    let mut entries = Vec::new();
    while !scanner.done {
      let mut page = scanner
        .next_page::<K>(&self.txn, ZALG_PAGE_LIMIT, &mut scan_batch)
        .await?;
      for other in &others {
        if page.is_empty() {
          break;
        }
        filter_by_presence::<K, _>(&self.txn, other, &mut page, false, |(member, _)| {
          member.as_slice()
        })
        .await?;
      }
      entries.extend(page);
    }
    entries.sort_unstable_by(cmp_entry);
    finish_entries(output, entries, loaded, self).await
  }

  async fn exec_zintercard(&self, loaded: &LoadedSources, limit: u64) -> Result<Reply> {
    if loaded.has_empty || loaded.unique.is_empty() {
      return Ok(Reply::Integer(0));
    }
    let mut order: Vec<&SourceRef> = loaded.unique.iter().collect();
    order.sort_unstable_by_key(|s| s.head.len);
    let (driver, others) = order.split_first().ok_or(Failure::Storage)?;
    if others.is_empty() {
      let card = if limit > 0 {
        driver.head.len.min(limit)
      } else {
        driver.head.len
      };
      return Ok(Reply::Integer(
        i64::try_from(card).map_err(|_| Failure::Storage)?,
      ));
    }
    let mut scanner = SourceScanner::new(driver)?;
    let mut scan_batch = KvBatch::new();
    let mut probe_budget = if limit > 0 {
      usize::try_from(limit)
        .unwrap_or(ZALG_PAGE_LIMIT)
        .clamp(1, ZALG_PAGE_LIMIT)
    } else {
      ZALG_PAGE_LIMIT
    };
    let mut count = 0_u64;
    while !scanner.done {
      let rem_before = if limit > 0 {
        Some(limit.saturating_sub(count))
      } else {
        None
      };
      let page = scanner
        .next_page::<K>(&self.txn, probe_budget, &mut scan_batch)
        .await?;
      if page.is_empty() {
        continue;
      }
      let mut candidates: Vec<Vec<u8>> = page.into_iter().map(|(member, _)| member).collect();
      for other in others {
        if candidates.is_empty() {
          break;
        }
        filter_by_presence::<K, _>(&self.txn, other, &mut candidates, true, Vec::as_slice).await?;
      }
      let matched = u64::try_from(candidates.len()).map_err(|_| Failure::Storage)?;
      count = count.checked_add(matched).ok_or(Failure::Storage)?;
      if limit > 0 && count >= limit {
        return Ok(Reply::Integer(
          i64::try_from(limit).map_err(|_| Failure::Storage)?,
        ));
      }
      if let Some(rem) = rem_before
        && matched < rem
        && probe_budget < ZALG_PAGE_LIMIT
      {
        probe_budget = probe_budget.saturating_mul(2).min(ZALG_PAGE_LIMIT);
      }
    }
    Ok(Reply::Integer(
      i64::try_from(count).map_err(|_| Failure::Storage)?,
    ))
  }

  async fn exec_zinter(
    &mut self,
    loaded: &LoadedSources,
    agg: Aggregate,
    output: OutputKind<'_>,
  ) -> Result<Reply> {
    if loaded.has_empty || loaded.unique.is_empty() {
      return finish_empty(output, loaded.dest_exists, self).await;
    }
    let Some(driver_idx) = (0..loaded.unique.len()).min_by_key(|&i| loaded.unique[i].head.len)
    else {
      return finish_empty(output, loaded.dest_exists, self).await;
    };
    let mut others: Vec<usize> = (0..loaded.unique.len())
      .filter(|&i| i != driver_idx)
      .collect();
    // Probe smaller sets first so non-members drop out earliest.
    others.sort_unstable_by_key(|&i| loaded.unique[i].head.len);
    let mut scanner = SourceScanner::new(&loaded.unique[driver_idx])?;
    let mut scan_batch = KvBatch::new();
    let mut entries = Vec::new();
    if others.is_empty() {
      let weights: Vec<f64> = loaded.inputs.iter().map(|&(_, w)| w).collect();
      while !scanner.done {
        let page = scanner
          .next_page::<K>(&self.txn, ZALG_PAGE_LIMIT, &mut scan_batch)
          .await?;
        for (member, raw_score) in page {
          entries.push((member, fold_weighted(&weights, raw_score, agg)));
        }
      }
      entries.sort_unstable_by(cmp_entry);
      return finish_entries(output, entries, loaded, self).await;
    }
    while !scanner.done {
      let page = scanner
        .next_page::<K>(&self.txn, ZALG_PAGE_LIMIT, &mut scan_batch)
        .await?;
      if page.is_empty() {
        continue;
      }
      let mut candidates: Vec<InterCandidate> = page
        .into_iter()
        .map(|(member, raw_score)| {
          let mut scores = vec![0.0_f64; loaded.unique.len()];
          scores[driver_idx] = raw_score;
          InterCandidate { member, scores }
        })
        .collect();
      for &other_idx in &others {
        if candidates.is_empty() {
          break;
        }
        filter_by_score::<K>(
          &self.txn,
          &loaded.unique[other_idx],
          other_idx,
          &mut candidates,
        )
        .await?;
      }
      for cand in candidates {
        let Some(&(first_src, first_weight)) = loaded.inputs.first() else {
          continue;
        };
        let mut acc = apply_weight(cand.scores[first_src], first_weight);
        for &(src_idx, weight) in &loaded.inputs[1..] {
          acc = aggregate_score(acc, apply_weight(cand.scores[src_idx], weight), agg);
        }
        entries.push((cand.member, acc));
      }
    }
    entries.sort_unstable_by(cmp_entry);
    finish_entries(output, entries, loaded, self).await
  }

  async fn exec_zunion(
    &mut self,
    loaded: &LoadedSources,
    agg: Aggregate,
    output: OutputKind<'_>,
  ) -> Result<Reply> {
    if loaded.unique.is_empty() || loaded.inputs.is_empty() {
      return finish_empty(output, loaded.dest_exists, self).await;
    }
    let mut scan_batch = KvBatch::new();
    let mut acc_map: HashMap<Vec<u8>, f64> = HashMap::new();
    // Fold in original argument order so duplicate keys and `±inf` cancellation
    // match Valkey exactly.
    for &(src_idx, weight) in &loaded.inputs {
      let mut scanner = SourceScanner::new(&loaded.unique[src_idx])?;
      while !scanner.done {
        let page = scanner
          .next_page::<K>(&self.txn, ZALG_PAGE_LIMIT, &mut scan_batch)
          .await?;
        for (member, raw_score) in page {
          let weighted = apply_weight(raw_score, weight);
          if let Some(current) = acc_map.get_mut(&member) {
            *current = aggregate_score(*current, weighted, agg);
          } else {
            acc_map.insert(member, weighted);
          }
        }
      }
    }
    let mut entries: Vec<(Vec<u8>, f64)> = acc_map.into_iter().collect();
    entries.sort_unstable_by(cmp_entry);
    finish_entries(output, entries, loaded, self).await
  }
}
