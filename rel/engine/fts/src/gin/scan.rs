//! Posting scans: chunk collection, delta overlay and chunk-skip intersection.
//!
//! A lexeme query scans that lexeme's compressed shards and reads only that
//! lexeme's pending delta range. A prefix query streams the chunk rows in
//! lexeme order and releases each lexeme run after its own deltas are overlaid,
//! so only one lexeme is resident at a time. A multi-term intersection instead
//! picks the first lexeme as the driver, keeps only the shards the driver
//! touches, and `BatchGet`s the same shard numbers for the other lexemes.
//! Lexemes whose documents live in disjoint shards are never scanned page by
//! page.

use std::collections::BTreeMap;

use anydb_base::TimeoutBudget;
use roaring::RoaringBitmap;

use super::ShardedGin;
use crate::{
  codec::{decode_chunk, decode_delta, intersect_chunk},
  doc_set::DocSet,
  error::{Error, Result},
  key::{ScanSpan, encode_lexeme},
  store::{GinStore, SCAN_PAGE, Scan, batch_get_page},
};

/// Final live and dead offsets of one `(lexeme, shard)` after generation merge.
#[derive(Debug, Default)]
pub(super) struct DeltaOverlay {
  /// Document offsets inserted by the newest operation.
  live: RoaringBitmap,
  /// Document offsets tombstoned by the newest operation.
  dead: RoaringBitmap,
}

impl DeltaOverlay {
  /// Applies one operation under the insert-once / tombstone-wins invariant.
  ///
  /// Each document allocation uses a fresh monotonic `doc_id`, so a tombstoned
  /// offset can never be legitimately re-inserted; keeping `dead` sticky prevents
  /// clock skew across delta buckets from resurrecting a deleted document.
  pub(super) fn record(&mut self, offset: u32, live: bool) {
    if live {
      if !self.dead.contains(offset) {
        self.live.insert(offset);
      }
    } else {
      self.live.remove(offset);
      self.dead.insert(offset);
    }
  }

  /// Overlays the accumulated delta onto one shard bitmap; a tombstone wins.
  pub(super) fn apply(&self, bitmap: &mut RoaringBitmap) {
    *bitmap |= &self.live;
    *bitmap -= &self.dead;
  }
}

type ShardDelta = BTreeMap<u64, DeltaOverlay>;

impl ShardedGin {
  /// Reads one term and its generation-ordered changes.
  pub async fn lexeme_doc_set(
    &self,
    store: &mut impl GinStore,
    lexeme: &str,
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    let term = encode_lexeme(lexeme);
    self
      .read_posting(
        store,
        self.key.chunk_escaped_span(&term),
        self.key.delta_escaped_span(&term),
        budget,
      )
      .await
  }

  /// Merge both ordered ranges once, retaining deltas for just one term.
  pub async fn prefix_doc_set(
    &self,
    store: &mut impl GinStore,
    prefix: &str,
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    if prefix.is_empty() {
      return Ok(DocSet::new());
    }
    self
      .read_posting(
        store,
        self.key.chunk_prefix_span(prefix),
        self.key.delta_prefix_span(prefix),
        budget,
      )
      .await
  }

  async fn read_posting(
    &self,
    store: &mut impl GinStore,
    chunk_span: ScanSpan,
    delta_span: ScanSpan,
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    let mut out = DocSet::new();
    let mut chunks = Scan::new(chunk_span);
    let mut changes = Scan::new(delta_span);
    let mut term = Vec::new();
    loop {
      let mut delta = ShardDelta::new();
      term.clear();
      while let Some((key, raw)) = changes.peek(store, budget).await? {
        let (_, escaped, shard, offset) = self.key.parse_delta(key)?;
        if delta.is_empty() {
          term.extend_from_slice(escaped);
        } else if escaped != term {
          break;
        }
        delta
          .entry(shard)
          .or_default()
          .record(offset, decode_delta(raw)?);
        changes.advance();
      }
      let drained = delta.is_empty();
      while let Some((key, raw)) = chunks.peek(store, budget).await? {
        let (escaped, shard) = self
          .key
          .parse_chunk_key(key)
          .ok_or(Error::CorruptRow("chunk key"))?;
        if !drained && escaped > term.as_slice() {
          break;
        }
        let mut bitmap = decode_chunk(raw)?;
        if escaped == term
          && let Some(change) = delta.remove(&shard)
        {
          change.apply(&mut bitmap);
        }
        out.union_chunk(shard, bitmap)?;
        chunks.advance();
      }
      if drained {
        return Ok(out);
      }
      // A delta-only shard contributes its live offsets. A tombstone cannot
      // remove a document already matched by another term of this prefix.
      for (shard, change) in delta {
        out.union_chunk(shard, change.live)?;
      }
    }
  }

  /// The first term drives the shard set. Probe one candidate page at a time.
  pub(super) async fn intersect_lexeme<'a>(
    &self,
    store: &mut impl GinStore,
    driver: &str,
    rest: impl Iterator<Item = &'a str>,
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    let mut candidate = self.lexeme_doc_set(store, driver, budget).await?;
    for term in rest {
      if candidate.is_empty() {
        break;
      }
      let term = encode_lexeme(term);
      let mut delta = ShardDelta::new();
      let mut changes = Scan::new(self.key.delta_escaped_span(&term));
      while let Some((key, raw)) = changes.peek(store, budget).await? {
        let (_, escaped, shard, offset) = self.key.parse_delta(key)?;
        if escaped != term {
          return Err(Error::CorruptRow("delta key lexeme"));
        }
        let live = decode_delta(raw)?;
        if candidate.contains_chunk(shard) {
          delta.entry(shard).or_default().record(offset, live);
        }
        changes.advance();
      }
      let shard_li: Vec<u64> = candidate.chunks().map(|(&shard, _)| shard).collect();
      for page_li in shard_li.chunks(SCAN_PAGE as usize) {
        let mut key_li = Vec::with_capacity(page_li.len());
        let mut page = Vec::with_capacity(page_li.len());
        for &shard in page_li {
          if let Some(bitmap) = candidate.take_chunk(shard) {
            key_li.push(self.key.chunk_key_escaped(&term, shard)?);
            page.push((shard, bitmap));
          }
        }
        let raw_li = batch_get_page(store, &key_li, budget).await?;
        for ((shard, mut bitmap), raw) in page.into_iter().zip(raw_li) {
          match (raw, delta.remove(&shard)) {
            (Some(raw), None) => intersect_chunk(&mut bitmap, &raw)?,
            (None, None) => bitmap.clear(),
            (None, Some(change)) => bitmap &= &change.live,
            (Some(raw), Some(change)) => {
              // Intersect first so newly live offsets cannot introduce a
              // document outside the original candidate set.
              let added = &bitmap & &change.live;
              intersect_chunk(&mut bitmap, &raw)?;
              bitmap -= &change.dead;
              bitmap |= &added;
            }
          }
          candidate.union_chunk(shard, bitmap)?;
        }
      }
    }
    Ok(candidate)
  }
}
