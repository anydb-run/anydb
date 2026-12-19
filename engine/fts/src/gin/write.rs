//! Online indexing, tombstoning and generation-bounded delta compaction.
//!
//! A live or dead posting is appended as its own delta sub-key. The shard-local
//! document offset ends every delta key, so two writers that touch the same
//! hot lexeme and shard never contend for one row. Only a background job folds
//! closed generations back into compressed postings through
//! [`ShardedGin::compact_page_li`]; user DML never rewrites a shard row.

use std::collections::BTreeMap;

use anydb_base::{TimeoutBudget, next_key};
use anydb_fts_core::TsVector;
use anydb_index::Handle;
use anydb_store::Assertion;
use roaring::RoaringBitmap;

use super::{
  ShardedGin,
  scan::{DeltaMap, DeltaOverlay, merge_map_delta},
};
use crate::{
  KvPair,
  codec::{
    decode_chunk, decode_delta, decode_doc, decode_vector, doc_len, encode_chunk, encode_delta,
    encode_doc, encode_vector,
  },
  error::{Error, Result},
  key::{CHUNK_BITS, CHUNK_MASK, DELTA_LIVE, GinKeySpace, ScanSpan, past_end, read_u64},
  store::{GinDocAlloc, GinStore, GinWriteKey, SCAN_PAGE, batch_get_page, check_budget, put_page},
};

/// Width of the generation field stamped into every delta key.
///
/// [`generation_of`] truncates the caller timestamp to this width. A compaction
/// pass merges every generation not newer than the caller's bound and skips
/// newer rows, so concurrent writers never need a shared counter.
pub const DELTA_GEN_BITS: u32 = 20;

/// Pending delta rows of one lexeme above which a background pass should fold
/// it.
///
/// The write path never folds inline, so this threshold only guides the
/// background compaction schedule; pending rows stay append-only until then.
pub const DELTA_COMPACT_CNT: u32 = 256;

/// Statistics of one compaction pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompactReport {
  /// Delta rows merged.
  pub delta_cnt: usize,
  /// Compressed shards written.
  pub chunk_write_cnt: usize,
  /// Compressed shards removed because they became empty.
  pub chunk_delete_cnt: usize,
  /// Delta rows left behind because their generation is newer than the bound.
  pub pending_cnt: usize,
  /// Continuation key for the next pass, or `None` when this pass reached the
  /// end of its range.
  ///
  /// Pass this value back as the `cursor` argument of the next pass to resume
  /// monotonically after the last scanned page. A pass that stops at `max_page`
  /// returns the successor of its last scanned key, so an active-generation
  /// hotspot cannot starve later closed generations. A drained pass returns
  /// `None` and the next cycle restarts from the range beginning.
  pub next_cursor: Option<Vec<u8>>,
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
  delta: DeltaOverlay,
}

/// Bounds of one bounded compaction pass.
struct CompactPass<'a> {
  /// Newest delta generation merged by this pass.
  current_gen: u32,
  /// Maximum scan pages this pass may touch.
  max_page: u32,
  /// Monotonic resume key, or `None` to start at the range beginning.
  cursor: Option<&'a [u8]>,
}

/// Generation stamped by one caller timestamp millisecond.
#[inline]
pub const fn generation_of(now_ms: u64) -> u32 {
  (now_ms >> DELTA_GEN_BITS) as u32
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
  /// with a concurrent writer on another stateless node.
  ///
  /// The previous document row and its vector are read with one batched read,
  /// every document row of the update is aggregated before one bounded commit
  /// pass, and a non-direct handle row is asserted against the existence
  /// observed by the lookup so concurrent updates cannot orphan a document.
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
    let doc_id = {
      let key = write.doc.scope(cfg.phys_table_id, cfg.index_id);
      alloc.next_doc_id(key, write.now_ms, budget).await?
    };
    let generation = generation_of(write.now_ms);
    let mut write_li = Vec::new();
    let old_doc = self.doc_of_handle(store, handle, budget).await?;
    if let Some(old_doc) = old_doc {
      self
        .stage_tombstone(store, old_doc, generation, &mut write_li, budget)
        .await?;
    }
    write_li.push((
      self.key.doc_key(doc_id),
      encode_doc(doc_len(vector), Some(handle)),
    ));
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
    // The handle row is the mutable root of the mapping. Assert the existence
    // observed before the read-modify-write so a concurrent create or delete
    // cannot be overwritten into an unreferenced document.
    let assertion = if old_doc.is_some() {
      Assertion::Exist
    } else {
      Assertion::NotExist
    };
    store
      .put_with_assertion(
        &self.key.handle_key(handle),
        &doc_id.to_be_bytes(),
        assertion,
        budget,
      )
      .await?;
    Ok(doc_id)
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
    store
      .delete_with_assertion(&self.key.handle_key(handle), Assertion::Exist, budget)
      .await?;
    let mut write_li = Vec::new();
    let generation = generation_of(now_ms);
    self
      .stage_tombstone(store, doc_id, generation, &mut write_li, budget)
      .await?;
    put_page(store, &write_li, budget).await?;
    Ok(Some(doc_id))
  }

  /// Stages the tombstones of one document and removes its payload rows.
  ///
  /// The document row and its vector are read in one batch, so the cleanup of a
  /// multi-lexeme document costs one read regardless of its vocabulary size.
  /// The document row is removed even when the stored vector is already gone,
  /// so a `Not` query never keeps a ghost document that no longer has an exact
  /// vector to recheck.
  async fn stage_tombstone(
    &self,
    store: &mut impl GinStore,
    doc_id: u64,
    generation: u32,
    write_li: &mut Vec<KvPair>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let doc_key = self.key.doc_key(doc_id);
    let vector_key = self.key.doc_vector_key(doc_id);
    let raw_li = batch_get_page(store, &[doc_key.clone(), vector_key.clone()], budget).await?;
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
    }
    store.delete(&vector_key, budget).await?;
    store.delete(&doc_key, budget).await?;
    Ok(())
  }

  /// Document number currently mapped to `handle`.
  async fn doc_of_handle(
    &self,
    store: &mut impl GinStore,
    handle: &Handle,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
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

  /// Merges closed deltas into compressed shards in at most `max_page` pages.
  ///
  /// One page holds at most [`SCAN_PAGE`] delta keys. Returning after
  /// `max_page` pages keeps a single invocation inside the caller's transaction
  /// size and timeout bounds. A caller loops while a pass reaches the end of
  /// its range and makes progress between passes; [`CompactReport::done`] only
  /// reports the range end, and a pass that skipped the active or newer
  /// generations reports zero merged rows with [`CompactReport::pending_cnt`]
  /// rows left behind. Pass [`CompactReport::next_cursor`] as `cursor` to the
  /// next pass to continue monotonically across transactions.
  pub async fn compact_page_li(
    &self,
    store: &mut impl GinStore,
    now_ms: u64,
    max_page: u32,
    cursor: Option<&[u8]>,
    budget: TimeoutBudget,
  ) -> Result<CompactReport> {
    self
      .compact_at(store, generation_of(now_ms), max_page, cursor, budget)
      .await
  }

  /// Runs one tick of a periodic background compaction schedule.
  ///
  /// `cursor` is the schedule's persistent state across ticks. The first tick
  /// starts at the range beginning, every bounded tick writes the continuation
  /// cursor back, and a drained tick clears it so the next cycle rescans from
  /// the beginning. A background job only keeps this `Option<Vec<u8>>` and
  /// calls this method on its period.
  pub async fn compact_scheduled(
    &self,
    store: &mut impl GinStore,
    now_ms: u64,
    max_page: u32,
    cursor: &mut Option<Vec<u8>>,
    budget: TimeoutBudget,
  ) -> Result<CompactReport> {
    let report = self
      .compact_page_li(store, now_ms, max_page, cursor.as_deref(), budget)
      .await?;
    *cursor = report.next_cursor.clone();
    Ok(report)
  }

  /// Merges every delta generation strictly older than `current_gen`.
  ///
  /// Delta rows are keyed by lexeme first, so this pass walks the whole delta
  /// range and skips (but never deletes) a row of the active or a newer
  /// generation. A generation is closed only once `current_gen` has advanced
  /// past it, so concurrent writers of the active generation keep their rows
  /// for the next pass. The skipped rows are reported so a caller never
  /// mistakes an empty merge for a drained range.
  pub async fn compact_at(
    &self,
    store: &mut impl GinStore,
    current_gen: u32,
    max_page: u32,
    cursor: Option<&[u8]>,
    budget: TimeoutBudget,
  ) -> Result<CompactReport> {
    self
      .compact_span(
        store,
        self.key.delta_range(),
        CompactPass {
          current_gen,
          max_page,
          cursor,
        },
        budget,
      )
      .await
  }

  /// Merges the delta rows of one span into compressed shards.
  ///
  /// Only a background job drives this merge; user DML appends private delta
  /// rows and never rewrites a shared shard.
  async fn compact_span(
    &self,
    store: &mut impl GinStore,
    span: ScanSpan,
    pass: CompactPass<'_>,
    budget: TimeoutBudget,
  ) -> Result<CompactReport> {
    let CompactPass {
      current_gen,
      max_page,
      cursor,
    } = pass;
    let mut report = CompactReport::default();
    let end = span.end.as_deref();
    let mut cursor = match cursor {
      Some(cursor) if cursor > span.begin.as_slice() => cursor.to_vec(),
      _ => span.begin,
    };
    let mut page_n = 0_u32;
    let mut drained = past_end(&cursor, end);
    while page_n < max_page && !drained {
      check_budget(budget)?;
      let page = store.scan(&cursor, end, SCAN_PAGE, budget).await?;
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
        current_gen,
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
      if short || past_end(&cursor, end) {
        drained = true;
        break;
      }
    }
    report.done = drained;
    report.next_cursor = (!drained && page_n > 0).then_some(cursor);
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
  write_li.push((key, encode_delta(op)));
  Ok(())
}

/// Groups one page of delta rows by `(lexeme, chunk)` across generations.
///
/// Keys are scanned in ascending generation order, so every merge folds a newer
/// generation over an older one. Merging per page keeps one `BatchGet` result
/// per shard, so a later group can never apply a stale pre-page shard. Only the
/// rows of generations strictly older than `current_gen` are merged and
/// recorded in `merged_key_li` for deletion; `pending_cnt` counts the skipped
/// active and newer rows.
fn group_page(
  key: &GinKeySpace,
  page: &[KvPair],
  current_gen: u32,
  merged_key_li: &mut Vec<Vec<u8>>,
  pending_cnt: &mut usize,
) -> Result<Vec<DeltaGroup>> {
  let mut merged: DeltaMap = BTreeMap::new();
  for (raw_key, raw_value) in page {
    let (row_generation, escaped, chunk, offset) = key.parse_delta(raw_key)?;
    if row_generation >= current_gen {
      *pending_cnt += 1;
      continue;
    }
    let live = decode_delta(raw_value)?;
    merge_map_delta(&mut merged, escaped, chunk, offset, live);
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
