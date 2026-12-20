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
    SYS_USAGE_FLUSH_SEQ, SYS_USAGE_ORG_DAILY, SYS_USAGE_ORG_HOURLY, SYS_USAGE_STORAGE_GAP,
    SYS_USAGE_STORAGE_HOURLY, active_shard_range, decode_active_key, decode_flush_state,
    flush_seq_key, flush_shard, org_retention_range, prefix_with, record_table_id,
  },
  owner::{TAIL_LEN, usage_hour},
  progress::{Checkpoint, MeterWriter, Progress},
  storage,
  store::{FlushToken, UsageStore, merge_value},
};

/// Metrics label of every internal usage request; `internal_*` is not billed.
mod ops;
mod snapshot;

pub(crate) use snapshot::{Snapshot, merged_row, sorted_chunks};
use snapshot::{MergeChunk, merge_chunk};

use ops::row_of;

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

type DeleteScope<'a> = (&'a KeyRange, Option<(u64, u64)>);

/// Tail discriminant of the independent persistent gap anchor row.
const GAP_ANCHOR_TAG: u8 = 0xFF;
const GAP_ANCHOR_TAIL_LEN: usize = 1 + 1 + 8;
const GAP_ANCHOR_MAGIC: [u8; 4] = *b"GA1\0";

/// Persistent identity anchor for a gap opened without an interrupted batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct GapAnchor {
  pub boot_epoch: u64,
  pub seq: u64,
}

pub(crate) fn gap_anchor_key(target: UsageTarget, node_id: u64) -> KeyBuf {
  let mut out = prefix_with(SYS_USAGE_FLUSH_SEQ, GAP_ANCHOR_TAIL_LEN);
  out.push(flush_shard(target, node_id));
  out.push(GAP_ANCHOR_TAG);
  out.extend_from_slice(&node_id.to_be_bytes());
  out
}

pub(crate) fn encode_gap_anchor(anchor: &GapAnchor) -> Vec<u8> {
  let mut out = Vec::with_capacity(GAP_ANCHOR_MAGIC.len() + 16);
  out.extend_from_slice(&GAP_ANCHOR_MAGIC);
  out.extend_from_slice(&anchor.boot_epoch.to_be_bytes());
  out.extend_from_slice(&anchor.seq.to_be_bytes());
  out
}

pub(crate) fn decode_gap_anchor(raw: &[u8]) -> Result<GapAnchor> {
  if raw.len() != GAP_ANCHOR_MAGIC.len() + 16 || raw[..GAP_ANCHOR_MAGIC.len()] != GAP_ANCHOR_MAGIC {
    return Err(Error::CorruptValue);
  }
  let boot_epoch = u64::from_be_bytes(raw[4..12].try_into().map_err(|_| Error::CorruptValue)?);
  let seq = u64::from_be_bytes(raw[12..20].try_into().map_err(|_| Error::CorruptValue)?);
  Ok(GapAnchor { boot_epoch, seq })
}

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
      .delete_bounded_filtered(target, (range, None), |_, _| Ok(true), budget, abort)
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
    scope: DeleteScope<'_>,
    mut include: F,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize>
  where
    F: FnMut(&[u8], &[KeyBuf]) -> Result<bool>,
  {
    let (range, gap_guard) = scope;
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
        let blocked = match gap_guard {
          Some((org_id, cutoff_hour)) => {
            self
              .blocked_storage_owner_li_at(target, (org_id, cutoff_hour, ts), budget, abort)
              .await?
          }
          None => Vec::new(),
        };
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
          if include(&last_key, &blocked)? {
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

