//! TiKV-backed usage store with strict single-keyspace, idempotent merges.
//!
//! `sys` owns `<prefix>_sys`, and `engine_slot` holds one optional client per
//! engine keyspace. Dispatch is a plain array lookup, never a trait object, and
//! every transaction touches exactly one keyspace because TiKV API v2 forbids
//! a distributed transaction across them.
//!
//! A flush reads the committed [`FlushToken`] state and every target row at one
//! `start_ts`. One fixed key per writer stores `(boot_epoch, seq, chunk_mask)`,
//! so a restart overwrites the row instead of leaking one per boot and a
//! partial retry skips only the chunks already committed. Rows are merged into
//! their existing values and committed with the state fence in one optimistic
//! transaction, retried a bounded number of CAS rounds.

use core::array;
use std::time::Instant;

use anydb_base::{EngineKind, KeyRange, TimeoutBudget, cas_backoff_wait, next_key};
use anydb_catalog::{commit_mutation_li_at, is_cas_conflict};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_tuple::{ID_LEN, KeyBuf, PREFIX_LEN};
use hio_sync::AbortToken;
use ihash::{HashSet, HashSetExt};

use crate::{
  SYS_USAGE_CPU_HOURLY,
  bucket::{DAY_MS, HOUR_MS, UsageRow, UsageTarget},
  cancel::{boxed_fut, cold_fut, ensure_live, race},
  cpu,
  error::{Error, Result},
  key::{
    ACTIVE_SHARD_CNT, FlushState, SYS_USAGE_ENGINE_DAILY, SYS_USAGE_ENGINE_HOURLY,
    SYS_USAGE_ORG_DAILY, SYS_USAGE_ORG_HOURLY, SYS_USAGE_STORAGE_GAP, SYS_USAGE_STORAGE_HOURLY,
    active_shard_range, decode_active_key, decode_flush_state, flush_seq_key, org_retention_range,
    record_table_id,
  },
  owner::{TAIL_LEN, usage_hour},
  progress::{Checkpoint, MeterWriter, Progress},
  storage,
  store::{FlushToken, UsageStore, merge_value},
};

/// Metrics label of every internal usage request; `internal_*` is not billed.
pub const REQUEST_SOURCE: &str = "internal_usage";
/// Bounded optimistic retry rounds of one target merge.
pub const MAX_CAS_ROUND: u32 = 16;
/// Rows fetched per pagination round of a scan or delete.
const SCAN_PAGE_CNT: u32 = 256;
/// Rows merged by one optimistic transaction.
///
/// Sixteen org-contiguous rows keep one transaction inside a single Region,
/// so a conflict on one org no longer retries the unrelated rows bound to
/// the same 256-org chunk.
pub(crate) const MERGE_CHUNK_CNT: usize = 16;
/// Number of engine keyspace slots.
pub const ENGINE_CNT: usize = EngineKind::ALL.len();

/// Usage store backed by one TiKV client per keyspace.
pub struct TiKvUsageStore<B: KvClient + Clone + 'static> {
  sys: B,
  engine_slot: [Option<B>; ENGINE_CNT],
}

impl<B: KvClient + Clone + 'static> TiKvUsageStore<B> {
  /// Creates a store with only the control-plane keyspace attached.
  pub fn new(sys: B) -> Self {
    Self {
      sys,
      engine_slot: array::from_fn(|_| None),
    }
  }

  /// Attaches one engine keyspace client.
  #[must_use]
  pub fn with_engine(mut self, engine: EngineKind, client: B) -> Self {
    self.engine_slot[engine as usize] = Some(client);
    self
  }

  /// Backend that owns `target`.
  pub(crate) fn client(&self, target: UsageTarget) -> Result<&B> {
    match target {
      UsageTarget::Sys => Ok(&self.sys),
      UsageTarget::Engine(engine) => self.engine_slot[engine as usize]
        .as_ref()
        .ok_or(Error::MissingTarget(target)),
    }
  }

  /// Commits the merged rows of one keyspace in bounded chunks.
  async fn merge_bounded(
    &self,
    target: UsageTarget,
    token: FlushToken,
    row_li: &[UsageRow],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    let backend = self.client(target)?;
    let target_row_li: Vec<&UsageRow> = row_li.iter().filter(|row| row.target == target).collect();
    if target_row_li.is_empty() {
      return Ok(());
    }
    // Every row key leads with its org, so sorting first turns each chunk
    // into one org-contiguous group that stays inside a single Region.
    let mut target_row_li = target_row_li;
    target_row_li.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    let chunk_li: Vec<&[&UsageRow]> = target_row_li.chunks(MERGE_CHUNK_CNT).collect();
    let chunk_cnt = u32::try_from(chunk_li.len()).map_err(|_| Error::Conflict {
      attempt: MAX_CAS_ROUND,
    })?;
    for (chunk_idx, chunk) in chunk_li.into_iter().enumerate() {
      let chunk_idx = u32::try_from(chunk_idx).map_err(|_| Error::Conflict {
        attempt: MAX_CAS_ROUND,
      })?;
      cold_fut(|| {
        merge_chunk(
          backend,
          MergeChunk {
            target,
            token,
            row_li: chunk,
            checkpoint: None,
            chunk_idx,
            chunk_cnt,
            budget,
            abort,
          },
        )
      })
      .await?;
    }
    Ok(())
  }

  pub(crate) async fn checkpoint(
    &self,
    writer: &MeterWriter,
    seq: u64,
    step: (Checkpoint, u64),
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    let target = UsageTarget::Engine(writer.engine);
    let backend = self.client(target)?;
    boxed_fut(|| {
      race(
        budget,
        abort,
        merge_chunk(
          backend,
          MergeChunk {
            target,
            token: writer.token(seq),
            row_li: &[],
            chunk_idx: 0,
            chunk_cnt: 0,
            budget,
            abort,
            checkpoint: Some(step),
          },
        ),
      )
    })
    .await?
  }

  pub(crate) async fn snapshot<'a>(
    &'a self,
    target: UsageTarget,
    budget: TimeoutBudget,
    abort: &'a AbortToken,
  ) -> Result<Snapshot<'a, B>> {
    let backend = self.client(target)?;
    let ts = backend.tso().await?;
    Ok(Snapshot {
      backend,
      target,
      ts,
      budget,
      abort,
    })
  }

  /// Deletes the rows of one keyspace page by page, one transaction per page.
  async fn delete_bounded(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    self
      .delete_bounded_filtered(target, range, |_| Ok(true), budget, abort)
      .await
      .map(|_| ())
  }

  /// Deletes only matching rows of one keyspace page by page.
  ///
  /// Every page transaction stays bounded to one scan page and retries its
  /// own page at a fresh snapshot on a CAS conflict.
  async fn delete_bounded_filtered<F>(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    mut include: F,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize>
  where
    F: FnMut(&[u8]) -> Result<bool>,
  {
    let backend = self.client(target)?;
    let Some((mut cursor, end)) = range.try_to_kv_bounds() else {
      return Ok(0);
    };
    let mut removed = 0_usize;
    loop {
      ensure_live(budget, abort)?;
      if !end.is_empty() && cursor.as_slice() >= end.as_slice() {
        break;
      }
      // A page transaction may lose a CAS race with a concurrent flush; retry
      // the same page at a fresh snapshot before advancing the cursor.
      let mut round = 0_u32;
      let (page_cnt, last_key, deleted_cnt) = loop {
        ensure_live(budget, abort)?;
        let ts = backend.tso().await?;
        let pair_li = cold_fut(|| {
          backend.scan(ScanReq {
            begin: cursor.clone(),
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
          return Ok(removed);
        }
        let page_cnt = pair_li.len();
        let mut mutation_li = Vec::with_capacity(page_cnt);
        let mut last_key = Vec::new();
        let mut primary = Vec::new();
        for (key, _) in pair_li {
          last_key = key;
          if include(&last_key)? {
            primary = last_key.clone();
            mutation_li.push(MutationEntry::delete(&last_key));
          }
        }
        let deleted_cnt = mutation_li.len();
        if mutation_li.is_empty() {
          break (page_cnt, last_key, 0);
        }
        match cold_fut(|| {
          commit_mutation_li_at(backend, ts, mutation_li, &primary, budget, REQUEST_SOURCE)
        })
        .await
        {
          Ok(_) => break (page_cnt, last_key, deleted_cnt),
          Err(err) if is_cas_conflict(&err) && round + 1 < MAX_CAS_ROUND => {
            round = round.saturating_add(1);
            cold_fut(|| cas_backoff_wait(round, budget)).await?;
          }
          Err(err) if is_cas_conflict(&err) => {
            return Err(Error::Conflict {
              attempt: MAX_CAS_ROUND,
            });
          }
          Err(err) => return Err(err.into()),
        }
      };
      removed = removed.saturating_add(deleted_cnt);
      cursor = next_key(&last_key);
      if page_cnt < SCAN_PAGE_CNT as usize {
        break;
      }
      hio::yield_now().await;
    }
    Ok(removed)
  }

  /// Inserts one row only when the key is still absent.
  pub(crate) async fn put_absent(
    &self,
    target: UsageTarget,
    key: &[u8],
    value: &[u8],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<bool> {
    let backend = self.client(target)?;
    cold_fut(|| {
      race(budget, abort, async {
        for round in 0..MAX_CAS_ROUND {
          ensure_live(budget, abort)?;
          let start_ts = cold_fut(|| backend.tso()).await?;
          let value_li = cold_fut(|| {
            backend.get(GetReq {
              key_li: vec![key.to_vec()],
              ts: start_ts,
              mode: ReadMode::Leader,
              budget,
              now: Instant::now(),
              request_source: Some(REQUEST_SOURCE.into()),
            })
          })
          .await?;
          if value_li.first().is_some_and(Option::is_some) {
            return Ok(false);
          }
          let mutation_li =
            vec![MutationEntry::put(key, value).with_assertion(Assertion::NotExist)];
          match cold_fut(|| {
            commit_mutation_li_at(backend, start_ts, mutation_li, key, budget, REQUEST_SOURCE)
          })
          .await
          {
            Ok(_) => return Ok(true),
            Err(err) if is_cas_conflict(&err) && round + 1 < MAX_CAS_ROUND => {
              cold_fut(|| cas_backoff_wait(round.saturating_add(1), budget)).await?;
            }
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
      })
    })
    .await?
  }
}

/// Every range and page of a projection shares a keyspace, timestamp and deadline.
pub(crate) struct Snapshot<'a, B> {
  backend: &'a B,
  target: UsageTarget,
  pub(crate) ts: u64,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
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
    && let Some(table @ (SYS_USAGE_CPU_HOURLY | SYS_USAGE_STORAGE_HOURLY)) = table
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
struct MergeChunk<'a> {
  target: UsageTarget,
  token: FlushToken,
  row_li: &'a [&'a UsageRow],
  checkpoint: Option<(Checkpoint, u64)>,
  chunk_idx: u32,
  chunk_cnt: u32,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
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
async fn merge_chunk<B: KvClient>(backend: &B, chunk: MergeChunk<'_>) -> Result<()> {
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

impl<B: KvClient + Clone + 'static> UsageStore for TiKvUsageStore<B> {
  async fn writer_epoch(&self) -> Result<u64> {
    Ok(self.sys.tso().await?)
  }

  async fn merge_target(
    &self,
    target: UsageTarget,
    token: FlushToken,
    row_li: &[UsageRow],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    cold_fut(|| {
      race(
        budget,
        abort,
        self.merge_bounded(target, token, row_li, budget, abort),
      )
    })
    .await?
  }

  async fn scan_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Vec<UsageRow>> {
    let mut row_li = Vec::new();
    cold_fut(|| {
      self.scan_stream(target, range, budget, abort, |row| {
        row_li.push(row);
        Ok(())
      })
    })
    .await?;
    Ok(row_li)
  }

  async fn delete_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    cold_fut(|| {
      race(
        budget,
        abort,
        self.delete_bounded(target, range, budget, abort),
      )
    })
    .await?
  }
}

impl<B: KvClient + Clone + 'static> TiKvUsageStore<B> {
  /// Streams one keyspace range page by page into `on_row`.
  ///
  /// # Errors
  ///
  /// Forwards the store, timeout, cancellation or `on_row` failure.
  pub async fn scan_stream<F: FnMut(UsageRow) -> Result<()>>(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
    on_row: F,
  ) -> Result<()> {
    cold_fut(|| {
      race(budget, abort, async {
        self
          .snapshot(target, budget, abort)
          .await?
          .scan(range, on_row)
          .await
      })
    })
    .await?
  }

  /// Lists the distinct orgs that were active in `[begin_bucket, end_bucket)`.
  ///
  /// The activity directory is read through its sixteen shards, so the result is
  /// proportional to the orgs actually active in the window rather than to
  /// every org that ever wrote a bill.
  ///
  /// # Errors
  ///
  /// Forwards the store, timeout or cancellation failure.
  pub async fn active_org_li(
    &self,
    begin_bucket: u64,
    end_bucket: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Vec<(u64, u64)>> {
    let mut org_set = HashSet::new();
    for shard in 0..ACTIVE_SHARD_CNT as u8 {
      let range = active_shard_range(shard, begin_bucket, end_bucket);
      self
        .scan_stream(UsageTarget::Sys, &range, budget, abort, |row| {
          let (org_id, bucket) = decode_active_key(&row.key).ok_or(Error::CorruptValue)?;
          org_set.insert((org_id, bucket));
          Ok(())
        })
        .await?;
    }
    let mut out: Vec<(u64, u64)> = org_set.into_iter().collect();
    out.sort_unstable();
    Ok(out)
  }

  /// Deletes expired bills of every org active in `[begin_bucket, end_bucket)`.
  ///
  /// Both bounds are hourly bucket identifiers. Hourly and daily keyspaces keep
  /// their own identifiers, so the hourly upper bound is converted into the last
  /// fully expired day: `end_bucket * HOUR_MS / DAY_MS`. Feeding the hourly index
  /// straight into a daily range would delete about 24 times the expired window,
  /// including the current and future daily bills.
  ///
  /// For each directory hit this deletes the org-contiguous retention range
  /// of the given keyspaces, then removes the directory markers themselves. The
  /// cost therefore follows the active orgs of the window, not the whole
  /// historical org set.
  ///
  /// # Errors
  ///
  /// Forwards the store, timeout or cancellation failure.
  pub async fn sweep_expired<I: IntoIterator<Item = UsageTarget>>(
    &self,
    target_li: I,
    begin_bucket: u64,
    end_bucket: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    let daily_end = end_bucket.saturating_mul(HOUR_MS) / DAY_MS;
    let target_li: Vec<UsageTarget> = target_li.into_iter().collect();
    let mut ledger_cutoff_li = Vec::with_capacity(target_li.len());
    for target in &target_li {
      let cutoff = match target {
        UsageTarget::Sys => 0,
        UsageTarget::Engine(_) => {
          let snapshot = self.snapshot(*target, budget, abort).await?;
          let confirmed = snapshot.confirmed_hour_opt().await?.unwrap_or(0);
          end_bucket.min(confirmed)
        }
      };
      ledger_cutoff_li.push(cutoff);
    }
    let org_li = self
      .active_org_li(begin_bucket, end_bucket, budget, abort)
      .await?;
    let mut removed = 0_usize;
    let mut seen = HashSet::new();
    for &(org_id, _) in &org_li {
      // One org may appear in several hourly buckets; delete its retention
      // ranges once.
      if !seen.insert(org_id) {
        continue;
      }
      for (target, &ledger_cutoff) in target_li.iter().zip(&ledger_cutoff_li) {
        // Every row leads with the org, so one retention range per resolution
        // covers the whole expired window.
        let (hourly_table, daily_table) = match target {
          UsageTarget::Sys => (SYS_USAGE_ORG_HOURLY, SYS_USAGE_ORG_DAILY),
          UsageTarget::Engine(_) => (SYS_USAGE_ENGINE_HOURLY, SYS_USAGE_ENGINE_DAILY),
        };
        let hourly = org_retention_range(hourly_table, org_id, end_bucket);
        let daily = org_retention_range(daily_table, org_id, daily_end);
        cold_fut(|| self.delete_bounded(*target, &hourly, budget, abort)).await?;
        cold_fut(|| self.delete_bounded(*target, &daily, budget, abort)).await?;
        if matches!(target, UsageTarget::Engine(_)) && ledger_cutoff > 0 {
          let blocked = cold_fut(|| {
            self.checkpoint_storage(*target, org_id, ledger_cutoff, budget, abort)
          })
          .await?;
          for table in [
            SYS_USAGE_STORAGE_HOURLY,
            SYS_USAGE_CPU_HOURLY,
            SYS_USAGE_STORAGE_GAP,
          ] {
            let range = storage::ledger_org_range(table, org_id);
            cold_fut(|| {
              self.delete_bounded_filtered(
                *target,
                &range,
                |key| {
                  if ledger_hour(key, table)? >= ledger_cutoff {
                    return Ok(false);
                  }
                  if table != SYS_USAGE_CPU_HOURLY {
                    let owner = storage::row_owner_bytes(key)?;
                    if storage::owner_blocked(&blocked, owner) {
                      return Ok(false);
                    }
                  }
                  Ok(true)
                },
                budget,
                abort,
              )
            })
            .await?;
          }
        }
      }
      removed = removed.saturating_add(1);
    }
    for shard in 0..ACTIVE_SHARD_CNT as u8 {
      let range = active_shard_range(shard, begin_bucket, end_bucket);
      cold_fut(|| self.delete_bounded(UsageTarget::Sys, &range, budget, abort)).await?;
    }
    Ok(removed)
  }
}

/// Builds one scanned row.
fn row_of(target: UsageTarget, key: Vec<u8>, value: Vec<u8>) -> Result<UsageRow> {
  let mut key_buf = KeyBuf::with_capacity(key.len());
  key_buf.extend_from_slice(&key);
  let mut value_buf = KeyBuf::with_capacity(value.len());
  value_buf.extend_from_slice(&value);
  Ok(UsageRow {
    target,
    key: key_buf,
    value: value_buf,
  })
}

/// Decodes the UTC hour embedded in one production ledger key.
fn ledger_hour(key: &[u8], table: i64) -> Result<u64> {
  if key.len() != PREFIX_LEN + TAIL_LEN {
    return Err(Error::CorruptValue);
  }
  let offset = if table == SYS_USAGE_CPU_HOURLY {
    PREFIX_LEN + TAIL_LEN - 2 * ID_LEN
  } else {
    PREFIX_LEN + TAIL_LEN - ID_LEN
  };
  let bytes = key
    .get(offset..offset + ID_LEN)
    .ok_or(Error::CorruptValue)?;
  Ok(u64::from_be_bytes(
    bytes.try_into().map_err(|_| Error::CorruptValue)?,
  ))
}
