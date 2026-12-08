//! TiKV-backed usage store with strict single-keyspace, idempotent merges.
//!
//! `sys` owns `<prefix>_sys`, and `engine_slot` holds one optional client per
//! engine keyspace. Dispatch is a plain array lookup, never a trait object, and
//! every transaction touches exactly one keyspace because TiKV API v2 forbids
//! a distributed transaction across them.
//!
//! A flush first reads the committed [`FlushToken`] sequence and every target
//! row at one `start_ts`. If the stored sequence is at least the token's, the
//! batch already committed (a previous attempt may have timed out after commit)
//! and the replay returns `Ok(())` without touching a value. Otherwise the rows
//! are merged into their existing values and committed with the sequence fence
//! in one optimistic transaction, retried a bounded number of CAS rounds.

use core::array;
use std::time::Instant;

use anydb_base::{EngineKind, KeyBound, KeyRange, TimeoutBudget, cas_backoff_wait, strinc};
use anydb_catalog::{commit_mutation_li_at, is_cas_conflict};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_tuple::KeyBuf;
use hio_sync::AbortToken;

use crate::{
  bucket::{UsageRow, UsageTarget},
  cancel::{ensure_live, race},
  codec::USAGE_VALUE_LEN,
  error::{Error, Result},
  key::flush_seq_key,
  store::{FlushToken, UsageStore, merge_value},
};

/// Metrics label of every internal usage request; `internal_*` is not billed.
pub const REQUEST_SOURCE: &str = "internal_usage";
/// Bounded optimistic retry rounds of one target merge.
pub const MAX_CAS_ROUND: u32 = 16;
/// Rows fetched per pagination round of a scan or delete.
const SCAN_PAGE_CNT: u32 = 256;
/// Rows merged by one optimistic transaction.
const MERGE_CHUNK_CNT: usize = 256;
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
  fn client(&self, target: UsageTarget) -> Result<&B> {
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
    for (chunk_idx, chunk) in target_row_li.chunks(MERGE_CHUNK_CNT).enumerate() {
      let chunk_idx = u32::try_from(chunk_idx).map_err(|_| Error::Conflict {
        attempt: MAX_CAS_ROUND,
      })?;
      merge_chunk(
        backend,
        MergeChunk {
          target,
          token,
          row_li: chunk,
          chunk_idx,
          budget,
          abort,
        },
      )
      .await?;
    }
    Ok(())
  }

  /// Scans the rows of one keyspace page by page.
  async fn scan_bounded(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Vec<UsageRow>> {
    let backend = self.client(target)?;
    if range.is_empty() {
      return Ok(Vec::new());
    }
    let end = range_end(range);
    let mut cursor = begin_key(range);
    let mut row_li = Vec::new();
    // One snapshot timestamp keeps every page on the same MVCC view.
    let ts = backend.tso().await?;
    loop {
      ensure_live(budget, abort)?;
      if !end.is_empty() && cursor.as_slice() >= end.as_slice() {
        break;
      }
      let pair_li = backend
        .scan(ScanReq {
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
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let page_cnt = pair_li.len();
      let mut last_key = Vec::new();
      for (key, value) in pair_li {
        last_key = key.clone();
        row_li.push(row_of(target, key, value)?);
      }
      if page_cnt < SCAN_PAGE_CNT as usize {
        break;
      }
      cursor = after_key(&last_key);
      hio::yield_now().await;
    }
    Ok(row_li)
  }

  /// Deletes the rows of one keyspace page by page, one transaction per page.
  async fn delete_bounded(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    let backend = self.client(target)?;
    if range.is_empty() {
      return Ok(());
    }
    let end = range_end(range);
    let mut cursor = begin_key(range);
    loop {
      ensure_live(budget, abort)?;
      if !end.is_empty() && cursor.as_slice() >= end.as_slice() {
        break;
      }
      // A page transaction may lose a CAS race with a concurrent flush; retry
      // the same page at a fresh snapshot before advancing the cursor.
      let mut round = 0_u32;
      let (page_cnt, last_key) = loop {
        ensure_live(budget, abort)?;
        let ts = backend.tso().await?;
        let pair_li = backend
          .scan(ScanReq {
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
          .await?;
        if pair_li.is_empty() {
          return Ok(());
        }
        let page_cnt = pair_li.len();
        let mut mutation_li = Vec::with_capacity(page_cnt);
        let mut last_key = Vec::new();
        for (key, _) in pair_li {
          last_key = key.clone();
          mutation_li.push(MutationEntry::delete(&key));
        }
        match commit_mutation_li_at(backend, ts, mutation_li, &last_key, budget, REQUEST_SOURCE)
          .await
        {
          Ok(_) => break (page_cnt, last_key),
          Err(err) if is_cas_conflict(&err) && round + 1 < MAX_CAS_ROUND => {
            round = round.saturating_add(1);
            cas_backoff_wait(round, budget).await?;
          }
          Err(err) if is_cas_conflict(&err) => {
            return Err(Error::Conflict {
              attempt: MAX_CAS_ROUND,
            });
          }
          Err(err) => return Err(err.into()),
        }
      };
      cursor = after_key(&last_key);
      if page_cnt < SCAN_PAGE_CNT as usize {
        break;
      }
      hio::yield_now().await;
    }
    Ok(())
  }
}

/// One bounded merge chunk and its idempotency identity.
struct MergeChunk<'a> {
  target: UsageTarget,
  token: FlushToken,
  row_li: &'a [&'a UsageRow],
  chunk_idx: u32,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
}

/// Commits one bounded chunk under its own idempotency fence.
async fn merge_chunk<B: KvClient>(backend: &B, chunk: MergeChunk<'_>) -> Result<()> {
  let MergeChunk {
    target,
    token,
    row_li,
    chunk_idx,
    budget,
    abort,
  } = chunk;
  let seq_key = chunk_seq_key(target, token, chunk_idx);
  for round in 0..MAX_CAS_ROUND {
    ensure_live(budget, abort)?;
    let start_ts = backend.tso().await?;
    let mut key_li = Vec::with_capacity(row_li.len() + 1);
    key_li.push(seq_key.to_vec());
    for row in row_li {
      key_li.push(row.key.to_vec());
    }
    let value_li = backend
      .get(GetReq {
        key_li,
        ts: start_ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(REQUEST_SOURCE.into()),
      })
      .await?;
    // A missing sequence row is not the same as a stored zero: sequence zero is
    // a valid first flush and must still merge its delta.
    let remote_seq: Option<u64> = match value_li.first() {
      None | Some(None) => None,
      Some(Some(raw)) => Some(seq_of(raw)?),
    };
    if remote_seq.is_some_and(|seq| seq >= token.seq) {
      return Ok(());
    }
    let mut mutation_li = Vec::with_capacity(row_li.len() + 1);
    for (idx, row) in row_li.iter().enumerate() {
      let merged = match value_li.get(idx + 1).and_then(|value| value.as_deref()) {
        None => row.value,
        Some(existing) => {
          let mut base: [u8; USAGE_VALUE_LEN] =
            existing.try_into().map_err(|_| Error::CorruptValue)?;
          merge_value(target, &mut base, &row.value)?;
          base
        }
      };
      mutation_li.push(MutationEntry::put(row.key.as_slice(), &merged));
    }
    let assertion = if value_li.first().is_some_and(Option::is_some) {
      Assertion::Exist
    } else {
      Assertion::NotExist
    };
    mutation_li.push(
      MutationEntry::put(seq_key.as_slice(), &token.seq.to_be_bytes()).with_assertion(assertion),
    );
    match commit_mutation_li_at(
      backend,
      start_ts,
      mutation_li,
      seq_key.as_slice(),
      budget,
      REQUEST_SOURCE,
    )
    .await
    {
      Ok(_) => return Ok(()),
      Err(err) if is_cas_conflict(&err) && round + 1 < MAX_CAS_ROUND => {
        cas_backoff_wait(round.saturating_add(1), budget).await?;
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
  async fn merge_target(
    &self,
    target: UsageTarget,
    token: FlushToken,
    row_li: &[UsageRow],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    race(
      budget,
      abort,
      self.merge_bounded(target, token, row_li, budget, abort),
    )
    .await?
  }

  async fn scan_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Vec<UsageRow>> {
    race(
      budget,
      abort,
      self.scan_bounded(target, range, budget, abort),
    )
    .await?
  }

  async fn delete_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    race(
      budget,
      abort,
      self.delete_bounded(target, range, budget, abort),
    )
    .await?
  }
}

/// Begin key of one range; an excluded bound starts just after its key.
fn begin_key(range: &KeyRange) -> Vec<u8> {
  match &range.begin {
    KeyBound::Unbounded => Vec::new(),
    KeyBound::Included(key) => key.clone(),
    KeyBound::Excluded(key) => {
      let mut begin = key.clone();
      begin.push(0);
      begin
    }
  }
}

/// Exclusive end key of one range; empty means the keyspace upper bound.
fn range_end(range: &KeyRange) -> Vec<u8> {
  match &range.end {
    KeyBound::Unbounded => Vec::new(),
    KeyBound::Excluded(key) => key.clone(),
    KeyBound::Included(key) => {
      let mut end = key.clone();
      end.push(0);
      end
    }
  }
}

/// Smallest pagination cursor strictly after one fixed-width row key.
fn after_key(key: &[u8]) -> Vec<u8> {
  match strinc(key) {
    Some(next) => next,
    None => {
      let mut next = key.to_vec();
      next.push(0);
      next
    }
  }
}

/// Idempotency fence of one bounded merge chunk.
fn chunk_seq_key(target: UsageTarget, token: FlushToken, chunk_idx: u32) -> KeyBuf {
  let mut key = flush_seq_key(target, token.node_id, token.boot_epoch);
  key.extend_from_slice(&chunk_idx.to_be_bytes());
  key
}

/// Builds one scanned row, rejecting a value of the wrong width.
fn row_of(target: UsageTarget, key: Vec<u8>, value: Vec<u8>) -> Result<UsageRow> {
  let value: [u8; USAGE_VALUE_LEN] = value.try_into().map_err(|_| Error::CorruptValue)?;
  let mut key_buf = KeyBuf::with_capacity(key.len());
  key_buf.extend_from_slice(&key);
  Ok(UsageRow {
    target,
    key: key_buf,
    value,
  })
}

/// Reads the committed sequence stored in a flush row.
fn seq_of(raw: &[u8]) -> Result<u64> {
  let buf: [u8; 8] = raw.try_into().map_err(|_| Error::CorruptValue)?;
  Ok(u64::from_be_bytes(buf))
}
