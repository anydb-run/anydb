//! Consistent point-in-time snapshot scans and idempotent chunk merging.

use super::*;

/// Every range and page of a projection shares a keyspace, timestamp and deadline.
pub(crate) struct Snapshot<'a, B> {
  pub(super) backend: &'a B,
  pub(super) target: UsageTarget,
  pub(crate) ts: u64,
  pub(super) budget: TimeoutBudget,
  pub(super) abort: &'a AbortToken,
}

impl<B: KvClient> Snapshot<'_, B> {
  /// Scans the rows of one keyspace page by page and hands each row to `on_row`.
  ///
  /// Only one page is resident at a time, so a cross-org sweep never buffers
  /// a whole historical range. `on_row` runs synchronously between pages and
  /// may stop the scan by returning an error.
  pub(crate) async fn scan(
    &self,
    range: &KeyRange,
    mut on_row: impl FnMut(UsageRow) -> Result<()>,
  ) -> Result<()> {
    let Self {
      backend,
      ts,
      target,
      budget,
      abort,
    } = *self;
    let Some((mut cursor, end)) = range.try_to_kv_bounds() else {
      return Ok(());
    };
    loop {
      ensure_live(budget, abort)?;
      if !end.is_empty() && cursor.as_slice() >= end.as_slice() {
        break;
      }
      let pair_li = cold_fut(|| {
        backend.scan(ScanReq {
          begin: cursor,
          end: end.clone(),
          limit: SCAN_PAGE_CNT,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: REQUEST_SOURCE.into(),
          budget,
          now: Instant::now(),
        })
      })
      .await?;
      if pair_li.is_empty() {
        break;
      }
      let next = pair_li
        .last()
        .filter(|_| pair_li.len() == SCAN_PAGE_CNT as usize)
        .map(|(key, _)| next_key(key));
      for (key, value) in pair_li {
        on_row(row_of(target, key, value)?)?;
      }
      let Some(next) = next else {
        break;
      };
      cursor = next;
      hio::yield_now().await;
    }
    Ok(())
  }

  /// Reads one bounded page starting at `cursor` and advances it when full.
  pub(crate) async fn scan_page_from(
    &self,
    range: &KeyRange,
    cursor: &mut Vec<u8>,
  ) -> Result<(Vec<UsageRow>, bool)> {
    ensure_live(self.budget, self.abort)?;
    let Some((_, end)) = range.try_to_kv_bounds() else {
      return Ok((Vec::new(), false));
    };
    if !end.is_empty() && cursor.as_slice() >= end.as_slice() {
      return Ok((Vec::new(), false));
    }
    let Self {
      backend,
      ts,
      target,
      budget,
      abort: _,
    } = *self;
    let begin = cursor.clone();
    let pair_li = cold_fut(|| {
      backend.scan(ScanReq {
        begin,
        end: end.clone(),
        limit: SCAN_PAGE_CNT,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: REQUEST_SOURCE.into(),
        budget,
        now: Instant::now(),
      })
    })
    .await?;
    let more = pair_li.len() == SCAN_PAGE_CNT as usize;
    let last_key = pair_li.last().map(|(key, _)| key.clone());
    let mut row_li = Vec::with_capacity(pair_li.len());
    for (key, value) in pair_li {
      row_li.push(row_of(target, key, value)?);
    }
    if more && let Some(last_key) = last_key {
      *cursor = next_key(&last_key);
    }
    Ok((row_li, more))
  }

  /// Reads the highest key of one range at this snapshot.
  pub(crate) async fn scan_reverse_one(&self, range: &KeyRange) -> Result<Option<UsageRow>> {
    ensure_live(self.budget, self.abort)?;
    let Some((begin, end)) = range.try_to_kv_bounds() else {
      return Ok(None);
    };
    let Self {
      backend,
      ts,
      target,
      budget,
      abort: _,
    } = *self;
    let pair_li = cold_fut(|| {
      backend.scan_reverse(ScanReq {
        begin,
        end,
        limit: 1,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: REQUEST_SOURCE.into(),
        budget,
        now: Instant::now(),
      })
    })
    .await?;
    let Some((key, value)) = pair_li.into_iter().next() else {
      return Ok(None);
    };
    Ok(Some(row_of(target, key, value)?))
  }

  /// Reads the lowest key of one range at this snapshot.
  pub(crate) async fn scan_forward_one(&self, range: &KeyRange) -> Result<Option<UsageRow>> {
    ensure_live(self.budget, self.abort)?;
    let Some((begin, end)) = range.try_to_kv_bounds() else {
      return Ok(None);
    };
    let Self {
      backend,
      ts,
      target,
      budget,
      abort: _,
    } = *self;
    let pair_li = cold_fut(|| {
      backend.scan(ScanReq {
        begin,
        end,
        limit: 1,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: REQUEST_SOURCE.into(),
        budget,
        now: Instant::now(),
      })
    })
    .await?;
    let Some((key, value)) = pair_li.into_iter().next() else {
      return Ok(None);
    };
    Ok(Some(row_of(target, key, value)?))
  }
}

/// Merges one row using the same absolute-presence and additive rules as a
/// normal flush. Returns `None` when no mutation is needed.
pub(crate) fn merged_row(
  target: UsageTarget,
  row: &UsageRow,
  existing: Option<&[u8]>,
  progress: Progress,
) -> Result<Option<KeyBuf>> {
  // Only presence markers are absolute. Identical CPU or storage deltas
  // from two writers must still be added, never deduplicated by value.
  let table = record_table_id(&row.key);
  if let Progress::Active(hour) | Progress::Gap(hour) = progress
    && let Some(table @ (SYS_USAGE_CPU_HOURLY | SYS_USAGE_STORAGE_HOURLY | SYS_USAGE_STORAGE_GAP)) =
      table
    && usage_hour(row, table)? < hour
  {
    return Err(Error::InvalidUsage);
  }
  let merged = if table == Some(SYS_USAGE_CPU_HOURLY) {
    cpu::merge(row, existing)?
  } else if table == Some(SYS_USAGE_STORAGE_HOURLY) {
    storage::merge(row, existing)?
  } else if table == Some(SYS_USAGE_STORAGE_GAP) {
    let merged = storage::merge_gap(row, existing)?;
    if merged.is_empty() {
      return Ok(None);
    }
    merged
  } else if table == Some(crate::SYS_USAGE_ACTIVE_BUCKET) {
    // Only activity-directory markers are absolute presence rows.
    if row.target != UsageTarget::Sys
      || !row.value.is_empty()
      || decode_active_key(&row.key).is_none()
    {
      return Err(Error::InvalidUsage);
    }
    if existing == Some(&[]) {
      return Ok(None);
    }
    KeyBuf::new()
  } else if row.value.is_empty() {
    return Err(Error::InvalidUsage);
  } else if let Some(existing) = existing {
    let mut base = KeyBuf::from_slice(existing);
    merge_value(target, &mut base, &row.value)?;
    base
  } else {
    row.value.clone()
  };
  Ok(Some(merged))
}

/// Sorts target rows and splits them into the same deterministic chunks used
/// by normal persistence so evidence maps onto persisted mask bits.
pub(crate) fn sorted_chunks(row_li: &[UsageRow]) -> Vec<Vec<&UsageRow>> {
  let mut ref_li: Vec<&UsageRow> = row_li.iter().collect();
  ref_li.sort_unstable_by(|left, right| left.key.cmp(&right.key));
  ref_li
    .chunks(MERGE_CHUNK_CNT)
    .map(|chunk| chunk.to_vec())
    .collect()
}

/// One bounded merge chunk and its idempotency identity.
pub(super) struct MergeChunk<'a> {
  pub(super) target: UsageTarget,
  pub(super) token: FlushToken,
  pub(super) row_li: &'a [&'a UsageRow],
  pub(super) checkpoint: Option<(Checkpoint, u64)>,
  pub(super) chunk_idx: u32,
  pub(super) chunk_cnt: u32,
  pub(super) budget: TimeoutBudget,
  pub(super) abort: &'a AbortToken,
}

fn begin_chunk(
  remote: Option<FlushState>,
  token: FlushToken,
  idx: u32,
  cnt: u32,
) -> Result<Option<FlushState>> {
  let fresh = || FlushState::new(token.boot_epoch, token.seq, cnt);
  let Some(prev) = remote else {
    return Ok(Some(fresh()));
  };
  if prev.boot_epoch > token.boot_epoch {
    return Err(Error::StaleWriter);
  }
  if prev.boot_epoch < token.boot_epoch {
    // Registered sources require an explicit takeover before any data.
    return if prev.progress == Progress::Unknown {
      Ok(Some(fresh()))
    } else {
      Err(Error::StaleWriter)
    };
  }
  if prev.seq > token.seq || prev.is_done(token.seq, idx) {
    return Ok(None);
  }
  if matches!(prev.progress, Progress::Starting(_) | Progress::Closed(_)) {
    return Err(Error::StaleWriter);
  }
  if prev.seq == token.seq {
    if prev.chunk_cnt != cnt {
      return Err(Error::CorruptValue);
    }
    return Ok(Some(prev));
  }
  if prev.progress != Progress::Unknown && !prev.complete() {
    return Err(Error::InvalidUsage);
  }
  let mut next = fresh();
  next.progress = prev.progress;
  next.interrupted = prev.interrupted;
  next.recovery = prev.recovery;
  Ok(Some(next))
}

/// Commits one bounded chunk under its own idempotency fence.
pub(super) async fn merge_chunk<B: KvClient>(backend: &B, chunk: MergeChunk<'_>) -> Result<()> {
  let MergeChunk {
    target,
    token,
    row_li,
    checkpoint,
    chunk_idx,
    chunk_cnt,
    budget,
    abort,
  } = chunk;
  let seq_key = flush_seq_key(target, token.node_id);
  for round in 0..MAX_CAS_ROUND {
    ensure_live(budget, abort)?;
    let start_ts = cold_fut(|| backend.tso()).await?;
    let mut key_li = Vec::with_capacity(row_li.len() + 1);
    key_li.push(seq_key.to_vec());
    for row in row_li {
      key_li.push(row.key.to_vec());
    }
    let value_li = cold_fut(|| {
      backend.get(GetReq {
        key_li,
        ts: start_ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(REQUEST_SOURCE.into()),
      })
    })
    .await?;
    // A missing state row is not a committed replay: sequence zero is a valid
    // first flush and must still merge its delta.
    let remote = match value_li.first() {
      None | Some(None) => None,
      Some(Some(raw)) => Some(decode_flush_state(raw)?),
    };
    let prev_identity = remote
      .as_ref()
      .map(|state| (state.boot_epoch, state.seq, state.progress));
    let mut state = if let Some((action, hour)) = checkpoint {
      let Some(state) = FlushState::checkpoint(remote, token, action, hour)? else {
        return Ok(());
      };
      state
    } else {
      let Some(state) = begin_chunk(remote, token, chunk_idx, chunk_cnt)? else {
        return Ok(());
      };
      state
    };
    let anchor = if checkpoint.is_some()
      && matches!(state.progress, Progress::Gap(_))
      && state.interrupted.is_none()
      && !matches!(prev_identity, Some((_, _, Progress::Gap(_))))
    {
      let Some((boot_epoch, seq, _)) = prev_identity else {
        return Err(Error::InvalidUsage);
      };
      Some(GapAnchor {
        boot_epoch,
        seq: seq.checked_add(1).ok_or(Error::InvalidUsage)?,
      })
    } else {
      None
    };
    let mut mutation_li = Vec::with_capacity(row_li.len() + 1);
    for (idx, row) in row_li.iter().enumerate() {
      let existing = value_li.get(idx + 1).ok_or(Error::CorruptValue)?.as_deref();
      if let Some(merged) = merged_row(target, row, existing, state.progress)? {
        mutation_li.push(MutationEntry::put(row.key.as_slice(), &merged));
      }
    }
    if checkpoint.is_none() {
      state.mark(chunk_idx);
    }
    if let Some(anchor) = anchor {
      let anchor_key = gap_anchor_key(target, token.node_id);
      mutation_li.push(MutationEntry::put(
        anchor_key.as_slice(),
        &encode_gap_anchor(&anchor),
      ));
    }
    let assertion = if value_li.first().is_some_and(Option::is_some) {
      Assertion::Exist
    } else {
      Assertion::NotExist
    };
    mutation_li
      .push(MutationEntry::put(seq_key.as_slice(), &state.encode()).with_assertion(assertion));
    match cold_fut(|| {
      commit_mutation_li_at(
        backend,
        start_ts,
        mutation_li,
        seq_key.as_slice(),
        budget,
        REQUEST_SOURCE,
      )
    })
    .await
    {
      Ok(_) => return Ok(()),
      Err(err) if is_cas_conflict(&err) && round + 1 < MAX_CAS_ROUND => {
        cold_fut(|| cas_backoff_wait(round.saturating_add(1), budget)).await?;
      }
      // The last round failing with a conflict is final: sleeping first would
      // burn budget only to return the same error.
      Err(err) if is_cas_conflict(&err) => {
        return Err(Error::Conflict {
          attempt: MAX_CAS_ROUND,
        });
      }
      Err(err) => return Err(err.into()),
    }
  }
  Err(Error::Conflict {
    attempt: MAX_CAS_ROUND,
  })
}
