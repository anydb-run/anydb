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

use core::cmp::Ordering;
use std::collections::{BTreeMap, btree_map::Entry};

use anydb_base::TimeoutBudget;
use roaring::RoaringBitmap;

use super::ShardedGin;
use crate::{
  codec::{decode_chunk, decode_delta, intersect_chunk},
  doc_set::DocSet,
  error::{Error, Result},
  key::{DELTA_SEP, ScanSpan, push_lexeme},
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
  /// Applies one operation in ascending generation order.
  pub(super) fn record(&mut self, offset: u32, live: bool) {
    if live {
      self.dead.remove(offset);
      self.live.insert(offset);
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

/// A term is ordered with its separator. An escaped zero sorts before it.
fn term_order(a: &[u8], b: &[u8]) -> Ordering {
  a.iter()
    .chain([&DELTA_SEP])
    .cmp(b.iter().chain([&DELTA_SEP]))
}

fn union_chunk(out: &mut DocSet, chunk: u64, bitmap: RoaringBitmap) {
  if bitmap.is_empty() {
    return;
  }
  match out.chunk_li.entry(chunk) {
    Entry::Vacant(entry) => {
      entry.insert(bitmap);
    }
    Entry::Occupied(mut entry) => *entry.get_mut() |= bitmap,
  }
}

impl ShardedGin {
  /// Reads one term and its generation-ordered changes.
  pub async fn lexeme_doc_set(
    &self,
    store: &mut impl GinStore,
    lexeme: &str,
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    let term = escape(lexeme);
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
        if !drained && term_order(escaped, &term) == Ordering::Greater {
          break;
        }
        let mut bitmap = decode_chunk(raw)?;
        if escaped == term
          && let Some(change) = delta.remove(&shard)
        {
          change.apply(&mut bitmap);
        }
        union_chunk(&mut out, shard, bitmap);
        chunks.advance();
      }
      if drained {
        return Ok(out);
      }
      // A delta-only shard contributes its live offsets. A tombstone cannot
      // remove a document already matched by another term of this prefix.
      for (shard, change) in delta {
        union_chunk(&mut out, shard, change.live);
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
      let term = escape(term);
      let mut delta = ShardDelta::new();
      let mut changes = Scan::new(self.key.delta_escaped_span(&term));
      while let Some((key, raw)) = changes.peek(store, budget).await? {
        let (_, escaped, shard, offset) = self.key.parse_delta(key)?;
        if escaped != term {
          return Err(Error::CorruptRow("delta key lexeme"));
        }
        let live = decode_delta(raw)?;
        if candidate.chunk_li.contains_key(&shard) {
          delta.entry(shard).or_default().record(offset, live);
        }
        changes.advance();
      }
      let mut iter = candidate.chunk_li.iter_mut();
      let mut key_li = Vec::with_capacity(iter.len().min(SCAN_PAGE as usize));
      let mut page = Vec::with_capacity(key_li.capacity());
      while iter.len() > 0 {
        for (&shard, bitmap) in iter.by_ref().take(SCAN_PAGE as usize) {
          key_li.push(self.key.chunk_key_escaped(&term, shard)?);
          page.push((shard, bitmap));
        }
        let raw_li = batch_get_page(store, &key_li, budget).await?;
        for ((shard, bitmap), raw) in page.drain(..).zip(raw_li) {
          match (raw, delta.remove(&shard)) {
            (Some(raw), None) => intersect_chunk(bitmap, &raw)?,
            (None, None) => bitmap.clear(),
            (None, Some(change)) => *bitmap &= change.live,
            (Some(raw), Some(change)) => {
              // Intersect first so newly live offsets cannot introduce a
              // document outside the original candidate set.
              let added = &*bitmap & change.live;
              intersect_chunk(bitmap, &raw)?;
              *bitmap -= change.dead;
              *bitmap |= added;
            }
          }
        }
        key_li.clear();
      }
      candidate.chunk_li.retain(|_, bitmap| !bitmap.is_empty());
    }
    Ok(candidate)
  }
}

/// Escapes one lexeme into its key form.
fn escape(lexeme: &str) -> Vec<u8> {
  let mut out = Vec::with_capacity(lexeme.len());
  push_lexeme(&mut out, lexeme);
  out
}
