//! Capability trait implementations (`RelIndex`, `RelUniqueConstraint`, `RelAutoId`,
//! `RelPartition`, `RelFts`, `RelDdl`, `RelCdc`) for [`MemRelEngine`].

use std::collections::BTreeMap;

use anydb_spi_kv::{CdcOp, CdcSource, KeyRange, KvStore};
use hlc_clock::HlcTs;

type KvEntry = (Vec<u8>, Vec<u8>);
use anydb_spi_rel::{
  CdcBuf, DdlJobSpec, DdlJobState, DdlProgress, DocHit, Handle, IdRange, IndexRange, OutboxEntry,
  PartBound, Predicate, RelAutoId, RelCdc, RelDdl, RelErr, RelFts, RelIndex, RelPartition,
  RelResult, RelTxn, RelUniqueConstraint, SchemaFence, SchemaState, TableMeta, TsQuerySpec,
  UniqueVerdict,
};
use anydb_spi_type::{
  CommitTs, Datum, DeadlineMs, IndexId, JobId, OwnedDatum, PartitionId, RowRef, TableId, Tso,
};
use ihash::{HashMap, HashMapExt};

use crate::{
  MemRelEngine,
  codec::{
    cmp_owned_datum, decode_outbox, encode_key_col, has_null_datum, hash_partition_bucket,
    tokenize_text,
  },
  key::{
    DecodedKey, OUTBOX_TAG, decode_kv_key, fts_token_prefix, index_prefix, non_unique_key_prefix,
    prefix_end, unique_index_key,
  },
  state::{DdlJobRecord, RelState},
};

impl MemRelEngine {
  /// Merges committed KV scan results at `read_ts` with any uncommitted overlay for `read_ts`.
  async fn scan_merged(
    &self,
    read_ts: Tso,
    start: Vec<u8>,
    end: Vec<u8>,
    reverse: bool,
    limit: usize,
  ) -> RelResult<Vec<KvEntry>> {
    let range = if reverse {
      KeyRange::reverse(start.clone(), end.clone(), usize::MAX)
    } else {
      KeyRange::forward(start.clone(), end.clone(), usize::MAX)
    };
    let committed = self.kv.scan(&range, Some(read_ts.get()), None).await?;
    let mut merged: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    for pair in committed {
      merged.insert(pair.key, pair.val);
    }
    if let Some(overlay) = self.state.borrow().overlay_map.get(&read_ts) {
      for (key, val_opt) in &overlay.write_map {
        let in_start = key.as_slice() >= start.as_slice();
        let in_end = end.is_empty() || key.as_slice() < end.as_slice();
        if in_start && in_end {
          match val_opt {
            Some(v) => {
              merged.insert(key.clone(), v.clone());
            }
            None => {
              merged.remove(key);
            }
          }
        }
      }
    }
    let out: Vec<KvEntry> = if reverse {
      merged.into_iter().rev().take(limit).collect()
    } else {
      merged.into_iter().take(limit).collect()
    };
    Ok(out)
  }

  /// Reads one key at `read_ts` including any uncommitted overlay staged by that transaction.
  async fn get_merged(&self, read_ts: Tso, key: &[u8]) -> RelResult<Option<Vec<u8>>> {
    if let Some(overlay) = self.state.borrow().overlay_map.get(&read_ts)
      && let Some(val_opt) = overlay.write_map.get(key)
    {
      return Ok(val_opt.clone());
    }
    Ok(self.kv.get(key, Some(read_ts.get()), None).await?)
  }
}

impl RelIndex for MemRelEngine {
  async fn lookup<T: RelTxn>(
    &self,
    txn: &T,
    table: TableId,
    index: IndexId,
    key_li: &[Datum<'_>],
  ) -> RelResult<Vec<Handle>> {
    let (meta, shard_li) = {
      let state = self.state.borrow();
      (state.table_meta(table)?, state.shard_li_for(table))
    };
    let idx_meta = meta
      .index(index)
      .ok_or_else(|| RelErr::NotFound(format!("index {index} on table {table}").into()))?;
    let mut key_bytes = Vec::new();
    encode_key_col(key_li, &mut key_bytes);
    let mut out = Vec::new();
    let colocated = meta.is_colocated();
    for shard in shard_li {
      if idx_meta.unique && (idx_meta.null_not_distinct || !has_null_datum(key_li)) {
        let ukey = unique_index_key(colocated, &shard, table, index, &key_bytes);
        if let Some(handle_raw) = self.get_merged(txn.start_ts(), ukey.as_slice()).await? {
          out.push(Handle::new(handle_raw));
        }
      } else {
        let prefix = non_unique_key_prefix(colocated, &shard, table, index, &key_bytes);
        let end = prefix_end(&prefix);
        let pair_li = self
          .scan_merged(txn.start_ts(), prefix.clone(), end, false, usize::MAX)
          .await?;
        for (k, _) in pair_li {
          if let Some(DecodedKey::Index { handle, .. }) = decode_kv_key(&k) {
            out.push(Handle::new(handle));
          }
        }
      }
    }
    Ok(out)
  }

  async fn range<T: RelTxn>(
    &self,
    txn: &T,
    table: TableId,
    index: IndexId,
    range: &IndexRange,
  ) -> RelResult<Vec<Handle>> {
    let meta = self.state.borrow().table_meta(table)?;
    let prefix = index_prefix(meta.is_colocated(), range.shard.as_slice(), table, index);
    let mut start = prefix.clone();
    if !range.start.is_empty() {
      start.push(b'n');
      start.extend_from_slice(&range.start);
    }
    let end = if range.end.is_empty() {
      prefix_end(&prefix)
    } else {
      let mut e = prefix;
      e.push(b'n');
      e.extend_from_slice(&range.end);
      e
    };
    let pair_li = self
      .scan_merged(txn.start_ts(), start, end, range.reverse, range.limit)
      .await?;
    let mut out = Vec::with_capacity(pair_li.len());
    for (k, v) in pair_li {
      if let Some(DecodedKey::Index { handle, .. }) = decode_kv_key(&k) {
        if handle.is_empty() {
          out.push(Handle::new(v));
        } else {
          out.push(Handle::new(handle));
        }
      }
    }
    Ok(out)
  }
}

impl RelUniqueConstraint for MemRelEngine {
  async fn check<T: RelTxn>(
    &self,
    txn: &T,
    table: TableId,
    index: IndexId,
    key_li: &[Datum<'_>],
    handle: &Handle,
  ) -> RelResult<UniqueVerdict> {
    let (meta, shard_li) = {
      let state = self.state.borrow();
      (state.table_meta(table)?, state.shard_li_for(table))
    };
    let idx_meta = meta
      .index(index)
      .ok_or_else(|| RelErr::NotFound(format!("index {index} on table {table}").into()))?;
    if !idx_meta.unique || (has_null_datum(key_li) && !idx_meta.null_not_distinct) {
      return Ok(UniqueVerdict::Free);
    }
    let mut key_bytes = Vec::new();
    encode_key_col(key_li, &mut key_bytes);
    let colocated = meta.is_colocated();
    let owner_handle = RelState::extract_handle_bytes(handle);
    for shard in shard_li {
      let ukey = unique_index_key(colocated, &shard, table, index, &key_bytes);
      if let Some(existing) = self.get_merged(txn.start_ts(), ukey.as_slice()).await? {
        return Ok(if existing.as_slice() == owner_handle {
          UniqueVerdict::SameHandle
        } else {
          UniqueVerdict::Conflict
        });
      }
    }
    Ok(UniqueVerdict::Free)
  }
}

impl RelAutoId for MemRelEngine {
  async fn fetch_range<T: RelTxn>(
    &self,
    _txn: &mut T,
    table: TableId,
    col: anydb_spi_type::ColId,
    budget: u32,
  ) -> RelResult<IdRange> {
    let (start, end) = self.state.borrow_mut().check_autoid_budget(table, col, budget)?;
    Ok(IdRange { start, end })
  }
}

impl RelPartition for MemRelEngine {
  fn prune(&self, meta: &TableMeta, pred: &Predicate) -> Vec<PartitionId> {
    let Some(part_meta) = &meta.partition else {
      return Vec::new();
    };
    let all_id_li = || part_meta.part_li.iter().map(|p| p.id).collect::<Vec<_>>();
    let Some(&lead_col) = part_meta.key_col_li.first() else {
      return all_id_li();
    };
    match pred {
      Predicate::All => all_id_li(),
      Predicate::Eq { col, val } if *col == lead_col => part_meta
        .part_li
        .iter()
        .filter(|def| bound_may_match_eq(&def.bound, val))
        .map(|def| def.id)
        .collect(),
      Predicate::Range { col, lower, upper } if *col == lead_col => part_meta
        .part_li
        .iter()
        .filter(|def| bound_may_match_range(&def.bound, lower.as_ref(), upper.as_ref()))
        .map(|def| def.id)
        .collect(),
      Predicate::In { col, val_li } if *col == lead_col => part_meta
        .part_li
        .iter()
        .filter(|def| val_li.iter().any(|v| bound_may_match_eq(&def.bound, v)))
        .map(|def| def.id)
        .collect(),
      Predicate::And(sub_li) => {
        let mut current = all_id_li();
        for sub in sub_li {
          let next = self.prune(meta, sub);
          current.retain(|id| next.contains(id));
        }
        current
      }
      _ => all_id_li(),
    }
  }

  fn route(&self, meta: &TableMeta, row: &RowRef<'_>) -> RelResult<PartitionId> {
    let part_meta = meta.partition.as_ref().ok_or(RelErr::PartitionNotFound)?;
    let mut key_val_li = Vec::with_capacity(part_meta.key_col_li.len());
    for &cid in &part_meta.key_col_li {
      key_val_li.push(row.get(cid).unwrap_or(Datum::Null));
    }
    let mut default_id = None;
    for def in &part_meta.part_li {
      match &def.bound {
        PartBound::Default => default_id = Some(def.id),
        PartBound::Range { lower, upper } => {
          if let Some(first) = key_val_li.first()
            && datum_in_range(&first.to_owned(), lower.first(), upper.first())
          {
            return Ok(def.id);
          }
        }
        PartBound::List { value_li } => {
          let owned_key: Vec<OwnedDatum> = key_val_li.iter().map(Datum::to_owned).collect();
          if value_li.iter().any(|tuple| tuple == &owned_key) {
            return Ok(def.id);
          }
        }
        PartBound::Hash { modulus, remainder } => {
          if hash_partition_bucket(&key_val_li, *modulus) == *remainder {
            return Ok(def.id);
          }
        }
      }
    }
    default_id.ok_or(RelErr::PartitionNotFound)
  }
}

fn datum_in_range(val: &OwnedDatum, lower: Option<&OwnedDatum>, upper: Option<&OwnedDatum>) -> bool {
  if matches!(val, OwnedDatum::Null) {
    return false;
  }
  let above_low = match lower {
    Some(lo) => cmp_owned_datum(val, lo).is_some_and(|o| o.is_ge()),
    None => true,
  };
  let below_high = match upper {
    Some(hi) => cmp_owned_datum(val, hi).is_some_and(|o| o.is_lt()),
    None => true,
  };
  above_low && below_high
}

fn bound_may_match_eq(bound: &PartBound, val: &OwnedDatum) -> bool {
  match bound {
    PartBound::Default => true,
    PartBound::Range { lower, upper } => datum_in_range(val, lower.first(), upper.first()),
    PartBound::List { value_li } => value_li.iter().any(|t| t.first() == Some(val)),
    PartBound::Hash { modulus, remainder } => {
      hash_partition_bucket(&[val.as_datum()], *modulus) == *remainder
    }
  }
}

fn bound_may_match_range(
  bound: &PartBound,
  pred_low: Option<&OwnedDatum>,
  pred_high: Option<&OwnedDatum>,
) -> bool {
  match bound {
    PartBound::Default | PartBound::Hash { .. } => true,
    PartBound::Range { lower, upper } => {
      let disjoint_left = match (pred_high, lower.first()) {
        (Some(ph), Some(bl)) => cmp_owned_datum(ph, bl).is_some_and(|o| o.is_le()),
        _ => false,
      };
      let disjoint_right = match (pred_low, upper.first()) {
        (Some(pl), Some(bu)) => cmp_owned_datum(pl, bu).is_some_and(|o| o.is_ge()),
        _ => false,
      };
      !disjoint_left && !disjoint_right
    }
    PartBound::List { value_li } => value_li
      .iter()
      .any(|t| t.first().is_some_and(|v| datum_in_range(v, pred_low, pred_high))),
  }
}

impl RelFts for MemRelEngine {
  async fn search<T: RelTxn>(
    &self,
    txn: &T,
    table: TableId,
    index: IndexId,
    query: &TsQuerySpec,
    limit: usize,
  ) -> RelResult<Vec<DocHit>> {
    if limit == 0 || query.term_li.is_empty() {
      return Ok(Vec::new());
    }
    let (meta, shard_li) = {
      let state = self.state.borrow();
      (state.table_meta(table)?, state.shard_li_for(table))
    };
    let mut term_set = Vec::new();
    for raw in &query.term_li {
      for tok in tokenize_text(raw) {
        if !term_set.contains(&tok) {
          term_set.push(tok);
        }
      }
    }
    let colocated = meta.is_colocated();
    let mut hit_map: HashMap<Vec<u8>, u32> = HashMap::new();
    for term in &term_set {
      for shard in &shard_li {
        let prefix = fts_token_prefix(colocated, shard, table, index, term);
        let end = prefix_end(&prefix);
        let pair_li = self
          .scan_merged(txn.start_ts(), prefix.clone(), end, false, usize::MAX)
          .await?;
        for (k, _) in pair_li {
          let handle_raw = k.get(prefix.len()..).unwrap_or(&[]).to_vec();
          let entry = hit_map.entry(handle_raw).or_insert(0);
          *entry = entry.saturating_add(1);
        }
      }
    }
    let required = if query.require_all {
      term_set.len() as u32
    } else {
      1
    };
    let mut hit_li: Vec<DocHit> = hit_map
      .into_iter()
      .filter(|(_, cnt)| *cnt >= required)
      .map(|(h, cnt)| DocHit {
        handle: Handle::new(h),
        score: cnt as f32,
      })
      .collect();
    hit_li.sort_by(|a, b| {
      b.score
        .total_cmp(&a.score)
        .then_with(|| a.handle.cmp(&b.handle))
    });
    hit_li.truncate(limit);
    Ok(hit_li)
  }
}

impl RelDdl for MemRelEngine {
  async fn submit(&self, spec: DdlJobSpec) -> RelResult<JobId> {
    let mut state = self.state.borrow_mut();
    let job_id = state.alloc_job_id(spec.job_id)?;
    let fence = state.default_fence(spec.table);
    let rec = DdlJobRecord {
      job_id,
      spec,
      state: DdlJobState::Pending,
      schema_state: SchemaState::Absent,
      processed_row: 0,
      fence,
    };
    state.ddl_job_map.insert(job_id, rec);
    Ok(job_id)
  }

  async fn step(&self, job: JobId, batch_row: usize) -> RelResult<DdlProgress> {
    let mut state = self.state.borrow_mut();
    let (table, current_schema_state, processed, total, target, fence, spec_clone) = {
      let rec = state
        .ddl_job_map
        .get(&job)
        .ok_or_else(|| RelErr::NotFound(format!("ddl job {job}").into()))?;
      if rec.state.is_terminal() {
        return Ok(RelState::job_progress(rec));
      }
      (
        rec.spec.table,
        rec.schema_state,
        rec.processed_row,
        rec.spec.total_row,
        rec.spec.target_state,
        rec.fence,
        rec.spec.clone(),
      )
    };

    if current_schema_state == SchemaState::WriteReorg && processed < total {
      let inc = batch_row.max(1) as u64;
      let next_processed = processed.saturating_add(inc).min(total);
      let rec = state
        .ddl_job_map
        .get_mut(&job)
        .ok_or_else(|| RelErr::NotFound(format!("ddl job {job}").into()))?;
      rec.state = DdlJobState::Running;
      rec.processed_row = next_processed;
      return Ok(RelState::job_progress(rec));
    }

    let next_state = current_schema_state
      .next()
      .ok_or_else(|| RelErr::DdlState("job already reached Public".into()))?;
    if next_state == SchemaState::Public {
      let target_fence = state.default_fence(table);
      state.check_fence(target_fence)?;
    } else if fence.ver > state.default_fence(table).ver {
      return Err(RelErr::SchemaFence("job fence moved ahead of catalog".into()));
    }

    state.apply_ddl_state(table, &spec_clone, next_state);
    let updated_fence = state.default_fence(table);
    let rec = state
      .ddl_job_map
      .get_mut(&job)
      .ok_or_else(|| RelErr::NotFound(format!("ddl job {job}").into()))?;
    rec.schema_state = next_state;
    rec.fence = updated_fence;
    if next_state == target || next_state == SchemaState::Public {
      rec.state = DdlJobState::Done;
    } else {
      rec.state = DdlJobState::Running;
    }
    Ok(RelState::job_progress(rec))
  }

  async fn await_fence(
    &self,
    fence: SchemaFence,
    _deadline: Option<DeadlineMs>,
  ) -> RelResult<()> {
    self.state.borrow().check_fence(fence)
  }
}

impl RelCdc for MemRelEngine {
  async fn poll_into(&self, after: CommitTs, limit: usize, out: &mut CdcBuf) -> RelResult<usize> {
    out.clear();
    if limit == 0 {
      return Ok(0);
    }
    let event_li = self.kv.poll_cdc(after.get(), usize::MAX, None).await?;
    let mut written = 0usize;
    let mut max_ts = after;
    for ev in event_li {
      if written >= limit {
        break;
      }
      let ev_ts = CommitTs::new(ev.commit_ts);
      match decode_kv_key(&ev.key) {
        Some(DecodedKey::Row {
          table,
          shard,
          handle,
        }) => {
          match (ev.op, ev.val) {
            (CdcOp::Put, Some(val)) => out.push_row_put(table, shard, handle, &val)?,
            (CdcOp::Delete, _) | (CdcOp::Put, None) => out.push_row_delete(table, shard, handle)?,
          }
          written += 1;
          if ev_ts > max_ts {
            max_ts = ev_ts;
          }
        }
        Some(DecodedKey::Index {
          table,
          index,
          key,
          handle,
        }) => {
          match (ev.op, ev.val) {
            (CdcOp::Put, Some(val)) => {
              let effective_handle = if handle.is_empty() {
                val.as_slice()
              } else {
                handle
              };
              out.push_index_put(table, index, key, effective_handle, &val)?;
            }
            (CdcOp::Delete, _) | (CdcOp::Put, None) => {
              out.push_index_delete(table, index, key, handle)?;
            }
          }
          written += 1;
          if ev_ts > max_ts {
            max_ts = ev_ts;
          }
        }
        Some(DecodedKey::Outbox { .. }) | None => {}
      }
    }
    out.set_commit_ts(max_ts);
    Ok(written)
  }

  async fn poll_outbox(&self, now_ms: u64, limit: usize) -> RelResult<Vec<OutboxEntry>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let event_li = self
      .kv
      .poll_cdc(HlcTs::new(0, 0), usize::MAX, None)
      .await?;
    let mut out = Vec::new();
    for ev in event_li {
      if ev.op != CdcOp::Put || ev.key.first() != Some(&OUTBOX_TAG) {
        continue;
      }
      if let Some(DecodedKey::Outbox { id }) = decode_kv_key(&ev.key)
        && let Some(val) = ev.val
        && let Some(item) = decode_outbox(&val)
        && item.deliver_after_ms <= now_ms
      {
        out.push(OutboxEntry {
          id,
          commit_ts: CommitTs::new(ev.commit_ts),
          item,
        });
        if out.len() >= limit {
          break;
        }
      }
    }
    Ok(out)
  }
}
