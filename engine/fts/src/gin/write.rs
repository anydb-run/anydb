//! Online indexing, tombstoning and generation-bounded delta compaction.
//!
//! A live or dead posting is appended as its own delta sub-key. The shard-local
//! document offset ends every delta key, so two writers that touch the same
//! hot lexeme and shard never contend for one row. The write path folds a
//! lexeme's sub-keys back into its compressed posting once enough of them
//! accumulate, and [`ShardedGin::compact_page_li`] remains the bounded pass a
//! background job can drive over the whole delta range.

use std::{
  collections::{BTreeMap, BTreeSet},
  time::Instant,
};

use anydb_base::{TimeoutBudget, next_key};
use anydb_fts_core::TsVector;
use anydb_index::Handle;
use roaring::RoaringBitmap;

use super::{
  ShardedGin,
  scan::{DeltaMap, merge_map_delta},
};
use crate::{
  KvPair,
  codec::{
    DeltaChunk, decode_chunk, decode_doc, decode_vector, doc_len, encode_chunk, encode_doc,
    encode_vector,
  },
  error::{Error, Result},
  key::{
    CHUNK_BITS, CHUNK_MASK, DELTA_LIVE, GinKeySpace, ScanSpan, past_end, push_lexeme, read_u64,
  },
  store::{GinDocAlloc, GinStore, GinWriteKey, SCAN_PAGE, batch_get_page, check_budget, put_page},
};

/// Width of the generation field stamped into every delta key.
///
/// [`generation_of`] truncates the caller timestamp to this width. A compaction
/// pass merges every generation not newer than the caller's bound and skips
/// newer rows, so concurrent writers never need a shared counter.
pub const DELTA_GEN_BITS: u32 = 20;

/// Pending delta rows of one lexeme above which the write path folds it.
///
/// A write checks every lexeme it touched, so a hot lexeme never waits for a
/// document-id sample and a direct-int index that reuses one document number
/// gets the same coverage as one with allocated numbers. The fold reduces the
/// lexeme below this threshold, which bounds its pending rows by
/// `DELTA_COMPACT_CNT + rows added by the current write` regardless of how many
/// documents the index holds.
pub const DELTA_COMPACT_CNT: u32 = 256;

/// Upper bound of lexeme counters kept between writes.
///
/// The counters are a schedule, not state: an evicted lexeme restarts at zero
/// on its next write, so the cap trades a later fold for bounded memory.
pub const DELTA_CANDIDATE_CNT: usize = 4096;

/// Wall-clock milliseconds charged against the caller budget per folded page.
///
/// One page costs one bounded range scan, one batched shard read and one shard
/// write. The write path derives its page allowance from the remaining
/// statement budget instead of a fixed page count, so a short statement never
/// overspends while a longer one may drain a larger backlog.
const DELTA_PAGE_COST_MS: u64 = 200;

/// Upper bound of pages one opportunistic fold may run.
///
/// The allowance is derived from the budget; this cap only bounds the case of
/// an unbounded budget, which has no remaining time to divide.
const DELTA_PAGE_CAP: u32 = 8;

/// Statistics of one compaction pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompactReport {
  /// Delta rows merged.
  pub delta_cnt: usize,
  /// Compressed shards written.
  pub chunk_write_cnt: usize,
  /// Compressed shards removed because they became empty.
  pub chunk_delete_cnt: usize,
  /// Delta rows left behind because their generation is newer than the bound.
  pub pending_cnt: usize,
  /// Whether the pass reached the end of its range.
  ///
  /// This says nothing about pending rows: a pass can reach the range end while
  /// leaving rows of a newer generation in place, and [`Self::pending_cnt`]
  /// counts them. A caller that must drain a range loops while a pass reaches
  /// the end and makes progress between passes; `done` alone never means the
  /// range is empty.
  pub done: bool,
}

/// One accumulated delta group of a compaction page.
struct DeltaGroup {
  /// Escaped lexeme shared by the group.
  escaped: Vec<u8>,
  /// Shard owning every document of the group.
  chunk: u64,
  /// Merged live and dead offsets.
  delta: DeltaChunk,
}

/// Generation stamped by one caller timestamp millisecond.
#[inline]
pub const fn generation_of(now_ms: u64) -> u32 {
  (now_ms >> DELTA_GEN_BITS) as u32
}

/// Per-lexeme pending delta counters bounded to [`DELTA_CANDIDATE_CNT`] entries.
///
/// The counter map answers updates by lexeme, while the second map groups
/// lexemes by count so eviction always removes the lowest counter in O(log n)
/// without scanning the whole vocabulary. Equal counters evict in lexeme byte
/// order, which keeps eviction deterministic.
#[derive(Default)]
pub(super) struct PendingCounter {
  /// Latest pending row count per escaped lexeme.
  count: BTreeMap<Vec<u8>, u32>,
  /// Escaped lexemes grouped by pending count.
  by_count: BTreeMap<u32, BTreeSet<Vec<u8>>>,
}

impl PendingCounter {
  /// Adds `row_cnt` rows to `escaped` and returns the lexeme once it crosses
  /// the fold threshold, resetting its counter to zero.
  fn bump(&mut self, escaped: Vec<u8>, row_cnt: u32) -> Option<Vec<u8>> {
    let old = self.count.get(escaped.as_slice()).copied();
    if let Some(old) = old
      && let Some(bucket) = self.by_count.get_mut(&old)
    {
      bucket.remove(escaped.as_slice());
      if bucket.is_empty() {
        self.by_count.remove(&old);
      }
    }
    let next = old.unwrap_or(0).saturating_add(row_cnt);
    if next <= DELTA_COMPACT_CNT {
      self.count.insert(escaped.clone(), next);
      self.by_count.entry(next).or_default().insert(escaped);
      return None;
    }
    self.count.insert(escaped.clone(), 0);
    self.by_count.entry(0).or_default().insert(escaped.clone());
    Some(escaped)
  }

  /// Drops the lowest-count lexemes until at most `max` entries remain.
  fn cap(&mut self, max: usize) {
    while self.count.len() > max {
      let Some(mut first) = self.by_count.first_entry() else {
        break;
      };
      let Some(escaped) = first.get_mut().pop_first() else {
        first.remove();
        continue;
      };
      if first.get().is_empty() {
        first.remove();
      }
      self.count.remove(&escaped);
    }
  }
}

/// Compaction pages one opportunistic fold may run under `budget`.
///
/// The allowance is the remaining statement budget divided by
/// [`DELTA_PAGE_COST_MS`], capped at [`DELTA_PAGE_CAP`]. A budget without a
/// deadline yields the cap; a budget with less than one page of time left
/// yields zero, which makes the write path skip the fold instead of failing.
fn compact_page_cnt(budget: TimeoutBudget) -> u32 {
  let Some(remaining) = budget.remaining_ms(Instant::now()) else {
    return DELTA_PAGE_CAP;
  };
  let page_cnt = remaining / DELTA_PAGE_COST_MS;
  u32::try_from(page_cnt.min(u64::from(DELTA_PAGE_CAP))).unwrap_or(DELTA_PAGE_CAP)
}

impl ShardedGin {
  /// Indexes `text` for `handle`, replacing any previous document of that handle.
  pub async fn insert_text<A: GinDocAlloc>(
    &self,
    store: &mut impl GinStore,
    alloc: &A,
    write: GinWriteKey,
    handle: &Handle,
    text: &str,
  ) -> Result<u64> {
    let vector = TsVector::from_text(text, self.tokenizer);
    self.insert(store, alloc, write, handle, &vector).await
  }

  /// Indexes a pre-tokenized vector for `handle`.
  ///
  /// A new document number is allocated even when the handle already exists,
  /// so an in-place update never resurrects a tombstoned offset or collides
  /// with a concurrent writer on another stateless node. A direct-int index
  /// reuses the non-negative integer handle itself as the document number.
  ///
  /// The previous document row and its vector are read with one batched read,
  /// and every row of the update is aggregated before one bounded commit pass,
  /// so a multi-lexeme write never issues one round trip per lexeme.
  pub async fn insert<A: GinDocAlloc>(
    &self,
    store: &mut impl GinStore,
    alloc: &A,
    write: GinWriteKey,
    handle: &Handle,
    vector: &TsVector,
  ) -> Result<u64> {
    let budget = write.budget;
    let cfg = self.key.config();
    let doc_id = if cfg.direct_int_doc_id {
      direct_doc_id(handle)?
    } else {
      let key = write.doc.scope(cfg.phys_table_id, cfg.index_id);
      alloc.next_doc_id(key, write.now_ms, budget).await?
    };
    let generation = generation_of(write.now_ms);
    let mut write_li = Vec::new();
    let old_vector = if cfg.direct_int_doc_id {
      // A direct document number may be re-indexed, so its old rows are
      // always probed: the batched read is a no-op for a fresh document.
      self
        .stage_tombstone(store, doc_id, generation, &mut write_li, budget)
        .await?
    } else if let Some(old_doc) = self.doc_of_handle(store, handle, budget).await? {
      self
        .stage_tombstone(store, old_doc, generation, &mut write_li, budget)
        .await?
    } else {
      None
    };
    let row_handle = if cfg.direct_int_doc_id {
      None
    } else {
      Some(handle)
    };
    write_li.push((
      self.key.doc_key(doc_id),
      encode_doc(doc_len(vector), row_handle),
    ));
    if !cfg.direct_int_doc_id {
      write_li.push((self.key.handle_key(handle), doc_id.to_be_bytes().to_vec()));
    }
    write_li.push((self.key.doc_vector_key(doc_id), encode_vector(vector)?));
    for lexeme in vector.lexeme_li() {
      stage_delta(
        self,
        generation,
        lexeme.text(),
        doc_id,
        DELTA_LIVE,
        &mut write_li,
      )?;
    }
    put_page(store, &write_li, budget).await?;
    self
      .maybe_compact(store, generation, Some(vector), old_vector.as_ref(), budget)
      .await?;
    Ok(doc_id)
  }

  /// Folds the pending deltas of every lexeme this write touched.
  ///
  /// Coverage is deterministic without one range scan per write: every write
  /// increments the per-lexeme counter of the rows it appended, and a lexeme
  /// is folded once its counter passes [`DELTA_COMPACT_CNT`]. The counter does
  /// not depend on the document number, so a reused or direct-int document id
  /// gets the same coverage as an allocated one, and a hot lexeme keeps at most
  /// [`DELTA_COMPACT_CNT`] plus the rows of the current write pending.
  ///
  /// Maintenance never turns into a user failure: the scan capability and the
  /// budget-derived page allowance are checked before the first read, and a
  /// counter that fired is re-validated against the store so a lexeme already
  /// folded by another transaction merely resets. Once the first fold starts
  /// its reads and writes are part of the caller transaction, so a failure from
  /// that point propagates and aborts the statement instead of committing a
  /// half-applied rewrite; that path is not recoverable here.
  async fn maybe_compact(
    &self,
    store: &mut impl GinStore,
    generation: u32,
    live: Option<&TsVector>,
    dead: Option<&TsVector>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    // One row per lexeme occurrence: a replaced vector adds its tombstone on
    // top of the new vector, so an update charges two rows per shared lexeme.
    let mut added: BTreeMap<&str, u32> = BTreeMap::new();
    for vector in [live, dead].into_iter().flatten() {
      for lexeme in vector.lexeme_li() {
        *added.entry(lexeme.text()).or_insert(0) += 1;
      }
    }
    if added.is_empty() {
      return Ok(());
    }
    let mut over_li: Vec<Vec<u8>> = Vec::new();
    {
      let mut pending = self.pending.borrow_mut();
      for (lexeme, row_cnt) in added {
        let mut escaped = Vec::with_capacity(lexeme.len());
        push_lexeme(&mut escaped, lexeme);
        if let Some(over) = pending.bump(escaped, row_cnt) {
          over_li.push(over);
        }
      }
      pending.cap(DELTA_CANDIDATE_CNT);
    }
    if over_li.is_empty() {
      return Ok(());
    }
    if !store.scan_supported() {
      log::debug!(
        lexeme_cnt = over_li.len();
        "gin opportunistic compaction skipped: range scan unsupported"
      );
      return Ok(());
    }
    let page_cnt = compact_page_cnt(budget);
    if page_cnt == 0 {
      log::debug!(
        lexeme_cnt = over_li.len();
        "gin opportunistic compaction skipped: budget exhausted"
      );
      return Ok(());
    }
    let mut folded = false;
    for escaped in over_li {
      let span = self.key.delta_escaped_span(&escaped);
      let row_cnt = match store
        .scan(
          &span.begin,
          span.end.as_deref(),
          DELTA_COMPACT_CNT.saturating_add(1),
          budget,
        )
        .await
      {
        Ok(page) => page.len(),
        // Nothing has been folded yet, so the maintenance read is dropped and
        // the user statement continues.
        Err(err) if !folded => {
          log::debug!(error:% = err; "gin opportunistic compaction skipped: scan failed");
          return Ok(());
        }
        Err(err) => return Err(err),
      };
      if row_cnt <= DELTA_COMPACT_CNT as usize {
        continue;
      }
      folded = true;
      let report = self
        .compact_span(store, span, generation, page_cnt, budget)
        .await?;
      log::debug!(
        "gin opportunistic compaction folded a lexeme: lexeme_bytes = {}, delta = {}, pending = {}, chunk_write = {}",
        escaped.len(),
        report.delta_cnt,
        report.pending_cnt,
        report.chunk_write_cnt
      );
    }
    Ok(())
  }

  /// Removes the document indexed for `handle` at the caller's PD TSO.
  ///
  /// `now_ms` is the statement's physical TSO millisecond, so insert and
  /// delete share one timestamp source and a tombstone never sorts before the
  /// insert it retires. The engine never samples a local clock.
  pub async fn delete_at(
    &self,
    store: &mut impl GinStore,
    handle: &Handle,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    let Some(doc_id) = self.doc_of_handle(store, handle, budget).await? else {
      return Ok(None);
    };
    if !self.key.config().direct_int_doc_id {
      store.delete(&self.key.handle_key(handle), budget).await?;
    }
    let mut write_li = Vec::new();
    let generation = generation_of(now_ms);
    let vector_opt = self
      .stage_tombstone(store, doc_id, generation, &mut write_li, budget)
      .await?;
    put_page(store, &write_li, budget).await?;
    if let Some(vector) = vector_opt {
      self
        .maybe_compact(store, generation, None, Some(&vector), budget)
        .await?;
    }
    Ok(Some(doc_id))
  }

  /// Stages the tombstones of one document and removes its payload rows.
  ///
  /// The document row and its vector are read in one batch, so the cleanup of a
  /// multi-lexeme document costs one read regardless of its vocabulary size.
  /// The document row is removed even when the stored vector is already gone,
  /// so a `Not` query never keeps a ghost document that no longer has an exact
  /// vector to recheck. The decoded vector is returned so a caller may reuse it
  /// for the opportunistic fold instead of reading it again.
  async fn stage_tombstone(
    &self,
    store: &mut impl GinStore,
    doc_id: u64,
    generation: u32,
    write_li: &mut Vec<KvPair>,
    budget: TimeoutBudget,
  ) -> Result<Option<TsVector>> {
    let doc_key = self.key.doc_key(doc_id);
    let vector_key = self.key.doc_vector_key(doc_id);
    let raw_li = batch_get_page(store, &[doc_key.clone(), vector_key.clone()], budget).await?;
    let mut found = None;
    // The vector row follows the document row in the batched result order.
    if let Some(raw) = raw_li.get(1).and_then(Option::as_deref) {
      let vector = decode_vector(raw)?;
      for lexeme in vector.lexeme_li() {
        stage_delta(
          self,
          generation,
          lexeme.text(),
          doc_id,
          -DELTA_LIVE,
          write_li,
        )?;
      }
      found = Some(vector);
    }
    store.delete(&vector_key, budget).await?;
    store.delete(&doc_key, budget).await?;
    Ok(found)
  }

  /// Document number currently mapped to `handle`.
  async fn doc_of_handle(
    &self,
    store: &mut impl GinStore,
    handle: &Handle,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    if self.key.config().direct_int_doc_id {
      let doc_id = direct_doc_id(handle)?;
      let key = self.key.doc_key(doc_id);
      return Ok(store.get(&key, budget).await?.map(|_| doc_id));
    }
    let Some(raw) = store.get(&self.key.handle_key(handle), budget).await? else {
      return Ok(None);
    };
    read_u64(&raw)
      .map(Some)
      .ok_or(Error::CorruptRow("handle row"))
  }

  /// Reads the stored vector of one document.
  pub async fn doc_vector(
    &self,
    store: &mut impl GinStore,
    doc_id: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<TsVector>> {
    let Some(raw) = store.get(&self.key.doc_vector_key(doc_id), budget).await? else {
      return Ok(None);
    };
    Ok(Some(decode_vector(&raw)?))
  }

  /// Reads the inlined document length of one document.
  pub async fn doc_len(
    &self,
    store: &mut impl GinStore,
    doc_id: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<u32>> {
    let Some(raw) = store.get(&self.key.doc_key(doc_id), budget).await? else {
      return Ok(None);
    };
    Ok(Some(decode_doc(&raw)?.0))
  }

  /// Merges every pending delta into compressed shards in one pass.
  ///
  /// Callers that must respect a TiKV transaction size or timeout bound use
  /// [`Self::compact_page_li`] and commit each bounded batch instead.
  pub async fn compact(
    &self,
    store: &mut impl GinStore,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<CompactReport> {
    self
      .compact_at(store, generation_of(now_ms), u32::MAX, budget)
      .await
  }

  /// Merges pending deltas into compressed shards in at most `max_page` pages.
  ///
  /// One page holds at most [`SCAN_PAGE`] delta keys. Returning after
  /// `max_page` pages keeps a single invocation inside the caller's transaction
  /// size and timeout bounds. A caller loops while a pass reaches the end of
  /// its range and makes progress between passes; [`CompactReport::done`] only
  /// reports the range end, and a pass that skipped newer generations reports
  /// zero merged rows with [`CompactReport::pending_cnt`] rows left behind.
  pub async fn compact_page_li(
    &self,
    store: &mut impl GinStore,
    now_ms: u64,
    max_page: u32,
    budget: TimeoutBudget,
  ) -> Result<CompactReport> {
    self
      .compact_at(store, generation_of(now_ms), max_page, budget)
      .await
  }

  /// Merges every delta generation not newer than `generation`.
  ///
  /// Delta rows are keyed by lexeme first, so this pass walks the whole delta
  /// range and skips (but never deletes) a row of a newer generation. A writer
  /// that already selected a newer generation therefore keeps its row for the
  /// next pass. The skipped rows are reported so a caller never mistakes an
  /// empty merge for a drained range.
  pub async fn compact_at(
    &self,
    store: &mut impl GinStore,
    generation: u32,
    max_page: u32,
    budget: TimeoutBudget,
  ) -> Result<CompactReport> {
    self
      .compact_span(store, self.key.delta_range(), generation, max_page, budget)
      .await
  }

  /// Merges the delta rows of one span into compressed shards.
  ///
  /// The write path passes the exact range of one lexeme; the public passes
  /// pass the whole delta range. Both share this merge, so a foreground and a
  /// background fold can never diverge in semantics.
  async fn compact_span(
    &self,
    store: &mut impl GinStore,
    span: ScanSpan,
    generation: u32,
    max_page: u32,
    budget: TimeoutBudget,
  ) -> Result<CompactReport> {
    let mut report = CompactReport::default();
    let mut cursor = span.begin;
    let mut page_n = 0_u32;
    let mut drained = false;
    while page_n < max_page && !past_end(&cursor, span.end.as_deref()) {
      check_budget(budget)?;
      let page = store
        .scan(&cursor, span.end.as_deref(), SCAN_PAGE, budget)
        .await?;
      let Some((last_key, _)) = page.last() else {
        drained = true;
        break;
      };
      let short = page.len() < SCAN_PAGE as usize;
      cursor = next_key(last_key);
      page_n += 1;
      let mut merged_key_li = Vec::new();
      // A malformed key aborts before any row of this page is deleted, so a
      // corrupt delta stays visible for repair instead of being destroyed.
      let group_li = group_page(
        &self.key,
        &page,
        generation,
        &mut merged_key_li,
        &mut report.pending_cnt,
      )?;
      report.delta_cnt += merged_key_li.len();
      if !group_li.is_empty() {
        let key_li: Vec<Vec<u8>> = group_li
          .iter()
          .map(|group| self.key.chunk_key_escaped(&group.escaped, group.chunk))
          .collect::<Result<Vec<_>>>()?;
        let raw_li = batch_get_page(store, &key_li, budget).await?;
        for ((group, chunk_key), raw_opt) in group_li.into_iter().zip(&key_li).zip(raw_li) {
          let (mut bitmap, existed) = match raw_opt {
            Some(raw) => (decode_chunk(&raw)?, true),
            None => (RoaringBitmap::new(), false),
          };
          group.delta.apply(&mut bitmap);
          if bitmap.is_empty() {
            if existed {
              store.delete(chunk_key, budget).await?;
              report.chunk_delete_cnt += 1;
            }
          } else {
            store
              .put(chunk_key, &encode_chunk(&bitmap)?, budget)
              .await?;
            report.chunk_write_cnt += 1;
          }
        }
      }
      for key in merged_key_li {
        store.delete(&key, budget).await?;
      }
      if short || past_end(&cursor, span.end.as_deref()) {
        drained = true;
        break;
      }
    }
    report.done = drained;
    log::debug!(
      delta = report.delta_cnt,
      pending = report.pending_cnt,
      chunk_write = report.chunk_write_cnt,
      chunk_delete = report.chunk_delete_cnt;
      "gin compaction finished"
    );
    Ok(report)
  }
}

/// Document number of one direct-int handle.
#[inline]
fn direct_doc_id(handle: &Handle) -> Result<u64> {
  match handle {
    Handle::Int(value) if *value >= 0 => Ok(*value as u64),
    _ => Err(Error::DirectDocId),
  }
}

/// Appends one live or dead posting as its own private delta row.
///
/// The shard-local offset makes the key unique inside its shard, so the row is
/// append-only: the writer never reads a row another writer may be updating.
fn stage_delta(
  gin: &ShardedGin,
  generation: u32,
  lexeme: &str,
  doc_id: u64,
  op: i8,
  write_li: &mut Vec<KvPair>,
) -> Result<()> {
  let chunk = doc_id >> CHUNK_BITS;
  let offset = (doc_id & CHUNK_MASK) as u32;
  let key = gin.key.delta_key(generation, lexeme, chunk, offset)?;
  let mut delta = DeltaChunk::default();
  delta.record(op, offset);
  write_li.push((key, delta.encode()?));
  Ok(())
}

/// Groups one page of delta rows by `(lexeme, chunk)` across generations.
///
/// Keys are scanned in ascending generation order, so every merge folds a newer
/// generation over an older one. Merging per page keeps one `BatchGet` result
/// per shard, so a later group can never apply a stale pre-page shard. Only the
/// rows of generations not newer than `generation` are merged and recorded in
/// `merged_key_li` for deletion; `pending_cnt` counts the skipped newer rows.
fn group_page(
  key: &GinKeySpace,
  page: &[KvPair],
  generation: u32,
  merged_key_li: &mut Vec<Vec<u8>>,
  pending_cnt: &mut usize,
) -> Result<Vec<DeltaGroup>> {
  let mut merged: DeltaMap = BTreeMap::new();
  for (raw_key, raw_value) in page {
    let (row_generation, escaped, chunk, _) = key.parse_delta(raw_key)?;
    if row_generation > generation {
      *pending_cnt += 1;
      continue;
    }
    let delta = DeltaChunk::decode(raw_value)?;
    merge_map_delta(&mut merged, escaped, chunk, delta);
    merged_key_li.push(raw_key.clone());
  }
  let mut out = Vec::new();
  for (escaped, by_chunk) in merged {
    for (chunk, delta) in by_chunk {
      out.push(DeltaGroup {
        escaped: escaped.clone(),
        chunk,
        delta,
      });
    }
  }
  Ok(out)
}
