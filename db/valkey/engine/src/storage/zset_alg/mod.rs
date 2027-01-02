//! Multi-key sorted-set algebra commands (`ZDIFF`, `ZINTER`, `ZINTERCARD`, `ZUNION`, `*STORE`).

mod parse;
mod scan;

use core::cmp::Reverse;

use anydb_ddl::ValkeyDbHead;
use anydb_spi_kv::{KvBatch, KvStore, KvTxn};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use ihash::{HashMap, HashMapExt};
pub(super) use parse::ZsetAlgCmd;
use parse::{
  Aggregate, AlgOp, OutputKind, aggregate_score, apply_weight, check_access, cmp_entry,
  fold_weighted, parse_args,
};
use scan::{
  InterCandidate, LoadedSources, MEMBER_BATCH_LIMIT, SourceRef, SourceScanner, ZALG_PAGE_LIMIT,
  decode_live_source, filter_by_presence, filter_by_score, finish_empty, finish_entries,
};

use super::{Batch, Failure, Result, key, zset::decode_ord_score};
use crate::Access;

struct DeduplicatedSources {
  keys: Vec<Vec<u8>>,
  positions: Vec<usize>,
  first_repeated: bool,
  dest_pos: Option<usize>,
}

fn parse_score_subkey<'a>(prefix: &[u8], full_key: &'a [u8]) -> Result<(f64, &'a [u8])> {
  let rest = full_key.strip_prefix(prefix).ok_or(Failure::Storage)?;
  let (score_bytes, member) = rest.split_first_chunk::<8>().ok_or(Failure::Storage)?;
  let score = decode_ord_score(*score_bytes)?;
  Ok((score, member))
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
          Some((kind, data)) => {
            let live_idx = unique.len();
            unique.push(SourceRef {
              key: dedup.keys[pos].clone(),
              kind,
              data,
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
    others.sort_unstable_by_key(|s| Reverse(s.len()));
    let mut scanner = SourceScanner::new(driver)?;
    let mut scan_batch = KvBatch::new();
    let mut entries = Vec::new();
    while !scanner.is_done() {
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
    order.sort_unstable_by_key(|s| s.len());
    let (driver, others) = order.split_first().ok_or(Failure::Storage)?;
    if others.is_empty() {
      let len = driver.len();
      let card = if limit > 0 { len.min(limit) } else { len };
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
    while !scanner.is_done() {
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
    let Some(driver_idx) = (0..loaded.unique.len()).min_by_key(|&i| loaded.unique[i].len()) else {
      return finish_empty(output, loaded.dest_exists, self).await;
    };
    let mut others: Vec<usize> = (0..loaded.unique.len())
      .filter(|&i| i != driver_idx)
      .collect();
    // Probe smaller sets first so non-members drop out earliest.
    others.sort_unstable_by_key(|&i| loaded.unique[i].len());
    let mut scanner = SourceScanner::new(&loaded.unique[driver_idx])?;
    let mut scan_batch = KvBatch::new();
    let mut entries = Vec::new();
    if others.is_empty() {
      let weights: Vec<f64> = loaded.inputs.iter().map(|&(_, w)| w).collect();
      while !scanner.is_done() {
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
    while !scanner.is_done() {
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
      while !scanner.is_done() {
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
