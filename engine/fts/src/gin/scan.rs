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

use std::{collections::BTreeMap, mem, ops::BitOrAssign};

use anydb_base::{TimeoutBudget, next_key};
use roaring::RoaringBitmap;

use super::ShardedGin;
use crate::{
  codec::{decode_chunk, decode_delta},
  doc_set::DocSet,
  error::{Error, Result},
  key::{past_end, push_lexeme},
  store::{GinStore, SCAN_PAGE, batch_get_page},
};

/// Final live and dead offsets of one `(lexeme, shard)` after generation merge.
#[derive(Debug, Default)]
pub(crate) struct DeltaOverlay {
  /// Document offsets inserted by the newest operation.
  live: RoaringBitmap,
  /// Document offsets tombstoned by the newest operation.
  dead: RoaringBitmap,
}

impl DeltaOverlay {
  /// Applies one operation in ascending generation order.
  pub(crate) fn record(&mut self, offset: u32, live: bool) {
    if live {
      self.dead.remove(offset);
      self.live.insert(offset);
    } else {
      self.live.remove(offset);
      self.dead.insert(offset);
    }
  }

  /// Overlays the accumulated delta onto one shard bitmap; a tombstone wins.
  pub(crate) fn apply(&self, bitmap: &mut RoaringBitmap) {
    *bitmap |= &self.live;
    *bitmap -= &self.dead;
  }
}

/// Pending delta rows grouped by escaped lexeme and shard.
pub(crate) type DeltaMap = BTreeMap<Vec<u8>, BTreeMap<u64, DeltaOverlay>>;

impl ShardedGin {
  /// Posting set of one lexeme: compressed shards overlaid with live deltas.
  pub async fn lexeme_doc_set(
    &self,
    store: &mut impl GinStore,
    lexeme: &str,
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    let mut delta = BTreeMap::new();
    let escaped = escape(lexeme);
    self
      .lexeme_delta(store, &escaped, &mut delta, budget)
      .await?;
    let chunk_li = self
      .lexeme_chunk_li(store, &escaped, &delta, budget)
      .await?;
    Ok(doc_set_of(chunk_li))
  }

  /// Posting set of every lexeme starting with `prefix`.
  ///
  /// The chunk rows are walked in lexeme order: one lexeme's shards are
  /// overlaid with that lexeme's pending deltas and merged into the result as
  /// soon as its run ends, so only one lexeme stays resident. A lexeme that
  /// exists only in an un-compacted delta contributes afterwards.
  pub async fn prefix_doc_set(
    &self,
    store: &mut impl GinStore,
    prefix: &str,
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    if prefix.is_empty() {
      return Ok(DocSet::new());
    }
    let mut out = DocSet::new();
    let has_chunk = self
      .chunk_prefix_run(store, prefix, &mut out, budget)
      .await?;
    self
      .delta_only_run(store, prefix, has_chunk, &mut out, budget)
      .await?;
    Ok(out)
  }

  /// Streams the chunk rows of `prefix`, one lexeme run at a time.
  ///
  /// Returns whether the prefix has any compressed chunk row at all.
  async fn chunk_prefix_run(
    &self,
    store: &mut impl GinStore,
    prefix: &str,
    out: &mut DocSet,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let span = self.key.chunk_prefix_span(prefix);
    let mut cursor = span.begin;
    let mut run_escaped = Vec::new();
    let mut run: BTreeMap<u64, RoaringBitmap> = BTreeMap::new();
    let mut has_chunk = false;
    loop {
      let page = store
        .scan(&cursor, span.end.as_deref(), SCAN_PAGE, budget)
        .await?;
      let Some((last_key, _)) = page.last() else {
        break;
      };
      let short = page.len() < SCAN_PAGE as usize;
      cursor = next_key(last_key);
      for (key, value) in page {
        has_chunk = true;
        let (escaped, chunk) = self
          .key
          .parse_chunk_key(&key)
          .ok_or(Error::CorruptRow("chunk key"))?;
        if !run.is_empty() && escaped != run_escaped.as_slice() {
          let done = mem::take(&mut run);
          self
            .overlay_run(store, &run_escaped, done, out, budget)
            .await?;
        }
        if run.is_empty() {
          run_escaped.clear();
          run_escaped.extend_from_slice(escaped);
        }
        run.insert(chunk, decode_chunk(&value)?);
      }
      if short || past_end(&cursor, span.end.as_deref()) {
        break;
      }
    }
    if !run.is_empty() {
      self
        .overlay_run(store, &run_escaped, run, out, budget)
        .await?;
    }
    Ok(has_chunk)
  }

  /// Overlays one lexeme's deltas onto its chunk run and merges it into `out`.
  async fn overlay_run(
    &self,
    store: &mut impl GinStore,
    escaped: &[u8],
    mut run: BTreeMap<u64, RoaringBitmap>,
    out: &mut DocSet,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let mut delta = BTreeMap::new();
    self
      .lexeme_delta(store, escaped, &mut delta, budget)
      .await?;
    // A delta may cover a shard that has not been compacted yet, so it also
    // introduces shard numbers the chunk scan did not see.
    for (&chunk, chunk_delta) in &delta {
      chunk_delta.apply(run.entry(chunk).or_default());
    }
    merge_run(out, run);
    Ok(())
  }

  /// Appends the lexemes that exist only as pending deltas.
  async fn delta_only_run(
    &self,
    store: &mut impl GinStore,
    prefix: &str,
    has_chunk: bool,
    out: &mut DocSet,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let span = self.key.delta_prefix_span(prefix);
    let mut cursor = span.begin;
    let mut run_escaped = Vec::new();
    let mut run: BTreeMap<u64, DeltaOverlay> = BTreeMap::new();
    loop {
      let page = store
        .scan(&cursor, span.end.as_deref(), SCAN_PAGE, budget)
        .await?;
      let Some((last_key, _)) = page.last() else {
        break;
      };
      let short = page.len() < SCAN_PAGE as usize;
      cursor = next_key(last_key);
      for (key, value) in page {
        let (_, escaped, chunk, offset) = self.key.parse_delta(&key)?;
        let live = decode_delta(&value)?;
        if !run.is_empty() && escaped != run_escaped.as_slice() {
          let done = mem::take(&mut run);
          self
            .merge_delta_only(store, &run_escaped, (done, has_chunk), out, budget)
            .await?;
        }
        if run.is_empty() {
          run_escaped.clear();
          run_escaped.extend_from_slice(escaped);
        }
        merge_chunk_delta(&mut run, chunk, offset, live);
      }
      if short || past_end(&cursor, span.end.as_deref()) {
        break;
      }
    }
    if !run.is_empty() {
      self
        .merge_delta_only(store, &run_escaped, (run, has_chunk), out, budget)
        .await?;
    }
    Ok(())
  }

  /// Merges one delta-only lexeme run unless its chunk rows were already read.
  async fn merge_delta_only(
    &self,
    store: &mut impl GinStore,
    escaped: &[u8],
    delta: (BTreeMap<u64, DeltaOverlay>, bool),
    out: &mut DocSet,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let (run, has_chunk) = delta;
    if has_chunk {
      // A lexeme with a chunk row was overlaid by the chunk walk, so its
      // deltas are already part of `out`. One bounded probe keeps the check
      // independent of how many lexemes the prefix covers.
      let span = self.key.chunk_escaped_span(escaped);
      let probe = store
        .scan(&span.begin, span.end.as_deref(), 1, budget)
        .await?;
      if !probe.is_empty() {
        return Ok(());
      }
    }
    for (chunk, delta) in run {
      let mut bitmap = RoaringBitmap::new();
      delta.apply(&mut bitmap);
      if !bitmap.is_empty() {
        out.chunk_li.entry(chunk).or_default().bitor_assign(&bitmap);
      }
    }
    Ok(())
  }

  /// Intersects several lexemes with a chunk-skip `BatchGet` plan.
  ///
  /// The first lexeme drives the shard set; every other lexeme is fetched only
  /// for the shard numbers the driver already touches.
  pub(crate) async fn intersect_lexeme(
    &self,
    store: &mut impl GinStore,
    lexeme_li: &[&str],
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    let escaped_li: Vec<Vec<u8>> = lexeme_li.iter().map(|lexeme| escape(lexeme)).collect();
    let Some((driver, rest)) = escaped_li.split_first() else {
      return Ok(DocSet::new());
    };
    let mut driver_delta = BTreeMap::new();
    self
      .lexeme_delta(store, driver, &mut driver_delta, budget)
      .await?;
    let mut candidate = self
      .lexeme_chunk_li(store, driver, &driver_delta, budget)
      .await?;
    for escaped in rest {
      if candidate.is_empty() {
        break;
      }
      let mut delta = BTreeMap::new();
      self
        .lexeme_delta(store, escaped, &mut delta, budget)
        .await?;
      candidate = self
        .and_chunk_li(store, escaped, candidate, &delta, budget)
        .await?;
    }
    Ok(doc_set_of(candidate))
  }

  /// Reads the pending delta rows of one lexeme into `out`.
  pub(crate) async fn lexeme_delta(
    &self,
    store: &mut impl GinStore,
    escaped: &[u8],
    out: &mut BTreeMap<u64, DeltaOverlay>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let span = self.key.delta_escaped_span(escaped);
    let mut cursor = span.begin;
    loop {
      let page = store
        .scan(&cursor, span.end.as_deref(), SCAN_PAGE, budget)
        .await?;
      let Some((last_key, _)) = page.last() else {
        break;
      };
      let short = page.len() < SCAN_PAGE as usize;
      cursor = next_key(last_key);
      for (key, value) in page {
        let (_, found, chunk, offset) = self.key.parse_delta(&key)?;
        if found != escaped {
          return Err(Error::CorruptRow("delta key lexeme"));
        }
        let live = decode_delta(&value)?;
        merge_chunk_delta(out, chunk, offset, live);
      }
      if short || past_end(&cursor, span.end.as_deref()) {
        break;
      }
    }
    Ok(())
  }

  /// Compressed shards of one escaped lexeme overlaid with its deltas.
  async fn lexeme_chunk_li(
    &self,
    store: &mut impl GinStore,
    escaped: &[u8],
    delta: &BTreeMap<u64, DeltaOverlay>,
    budget: TimeoutBudget,
  ) -> Result<Vec<(u64, RoaringBitmap)>> {
    let span = self.key.chunk_escaped_span(escaped);
    let mut by_chunk: BTreeMap<u64, RoaringBitmap> = BTreeMap::new();
    let mut cursor = span.begin;
    loop {
      let page = store
        .scan(&cursor, span.end.as_deref(), SCAN_PAGE, budget)
        .await?;
      let Some((last_key, _)) = page.last() else {
        break;
      };
      let short = page.len() < SCAN_PAGE as usize;
      cursor = next_key(last_key);
      for (key, value) in page {
        let (found, chunk) = self
          .key
          .parse_chunk_key(&key)
          .ok_or(Error::CorruptRow("chunk key"))?;
        if found != escaped {
          return Err(Error::CorruptRow("chunk key lexeme"));
        }
        let bitmap = decode_chunk(&value)?;
        if !bitmap.is_empty() {
          by_chunk.insert(chunk, bitmap);
        }
      }
      if short || past_end(&cursor, span.end.as_deref()) {
        break;
      }
    }
    // Deltas may cover a shard that has not been compacted yet, so they also
    // introduce shard numbers the driver scan did not see.
    for (&chunk, delta) in delta.iter() {
      delta.apply(by_chunk.entry(chunk).or_default());
    }
    by_chunk.retain(|_, bitmap| !bitmap.is_empty());
    Ok(by_chunk.into_iter().collect())
  }

  /// Intersects one lexeme into the surviving `(shard, bitmap)` pairs.
  async fn and_chunk_li(
    &self,
    store: &mut impl GinStore,
    escaped: &[u8],
    candidate: Vec<(u64, RoaringBitmap)>,
    delta: &BTreeMap<u64, DeltaOverlay>,
    budget: TimeoutBudget,
  ) -> Result<Vec<(u64, RoaringBitmap)>> {
    let mut key_li = Vec::with_capacity(candidate.len());
    for (chunk, _) in &candidate {
      key_li.push(self.key.chunk_key_escaped(escaped, *chunk)?);
    }
    let raw_li = batch_get_page(store, &key_li, budget).await?;
    let mut out = Vec::with_capacity(candidate.len());
    for ((chunk, mut bitmap), raw) in candidate.into_iter().zip(raw_li) {
      let mut other = match raw {
        Some(raw) => decode_chunk(&raw)?,
        None => RoaringBitmap::new(),
      };
      if let Some(delta) = delta.get(&chunk) {
        delta.apply(&mut other);
      }
      bitmap &= other;
      if !bitmap.is_empty() {
        out.push((chunk, bitmap));
      }
    }
    Ok(out)
  }
}

/// Collects one shard bitmap list into a document set.
fn doc_set_of(chunk_li: Vec<(u64, RoaringBitmap)>) -> DocSet {
  let mut out = DocSet::new();
  for (chunk, bitmap) in chunk_li {
    if !bitmap.is_empty() {
      out.chunk_li.entry(chunk).or_default().bitor_assign(&bitmap);
    }
  }
  out
}

/// Merges one lexeme run of shard bitmaps into the document set.
fn merge_run(out: &mut DocSet, run: BTreeMap<u64, RoaringBitmap>) {
  for (chunk, bitmap) in run {
    if !bitmap.is_empty() {
      out.chunk_li.entry(chunk).or_default().bitor_assign(&bitmap);
    }
  }
}

/// Applies one delta row operation to its accumulated shard delta.
///
/// The scan visits delta keys in ascending generation order, so recording
/// each key's `(offset, operation)` leaves the newest operation per offset.
fn merge_chunk_delta(out: &mut BTreeMap<u64, DeltaOverlay>, chunk: u64, offset: u32, live: bool) {
  out.entry(chunk).or_default().record(offset, live);
}

/// Applies one delta row of `(lexeme, shard)` to the lexeme-major map.
pub(crate) fn merge_map_delta(
  out: &mut DeltaMap,
  escaped: &[u8],
  chunk: u64,
  offset: u32,
  live: bool,
) {
  merge_chunk_delta(
    out.entry(escaped.to_vec()).or_default(),
    chunk,
    offset,
    live,
  );
}

/// Escapes one lexeme into its key form.
fn escape(lexeme: &str) -> Vec<u8> {
  let mut out = Vec::with_capacity(lexeme.len());
  push_lexeme(&mut out, lexeme);
  out
}
