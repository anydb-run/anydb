//! Online indexing, tombstoning and bounded delta compaction.

use anydb_base::TimeoutBudget;
use anydb_fts_core::TsVector;
use anydb_index::Handle;
use roaring::RoaringBitmap;

use super::ShardedGin;
use crate::{
  error::{Error, Result},
  key::{
    CHUNK_BITS, CHUNK_MASK, DELTA_DEAD, DELTA_LIVE, after_key, encode_handle, past_end, read_u64,
  },
  stat::DocStat,
  store::{GinDocAlloc, GinStore, GinWriteKey, SCAN_PAGE, batch_get_page, check_budget},
};

/// Statistics of one compaction pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompactReport {
  /// Delta keys merged.
  pub delta_cnt: usize,
  /// Compressed shards written.
  pub chunk_write_cnt: usize,
  /// Compressed shards removed because they became empty.
  pub chunk_delete_cnt: usize,
}

/// One delta group of a compaction page.
struct DeltaGroup {
  /// Escaped lexeme shared by the group.
  escaped: Vec<u8>,
  /// Shard owning every document of the group.
  chunk: u64,
  /// `(doc_id, op)` pairs in page order.
  op_li: Vec<(u64, i8)>,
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
  pub async fn insert<A: GinDocAlloc>(
    &self,
    store: &mut impl GinStore,
    alloc: &A,
    write: GinWriteKey,
    handle: &Handle,
    vector: &TsVector,
  ) -> Result<u64> {
    let budget = write.budget;
    let doc_id = alloc.next_doc_id(write.doc, write.now_ms, budget).await?;
    if let Some(old_doc) = self.doc_of_handle(store, handle, budget).await? {
      self.tombstone_doc(store, old_doc, budget).await?;
    }
    store
      .put(
        &self.key.doc_handle_key(doc_id),
        &encode_handle(handle),
        budget,
      )
      .await?;
    store
      .put(&self.key.handle_key(handle), &doc_id.to_be_bytes(), budget)
      .await?;
    store
      .put(&self.key.doc_vector_key(doc_id), &vector.encode()?, budget)
      .await?;
    // `doc_len` and the per-term frequencies are all a BM25 scorer needs, so
    // ranking never has to reload the position lists.
    store
      .put(
        &self.key.doc_stat_key(doc_id),
        &DocStat::from_vector(vector).encode()?,
        budget,
      )
      .await?;
    for lexeme in vector.lexeme_li() {
      store
        .put(
          &self.key.delta_key(lexeme.text(), doc_id),
          &[DELTA_LIVE as u8],
          budget,
        )
        .await?;
    }
    Ok(doc_id)
  }

  /// Removes the document indexed for `handle`.
  pub async fn delete(
    &self,
    store: &mut impl GinStore,
    handle: &Handle,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    let handle_key = self.key.handle_key(handle);
    let Some(raw) = store.get(&handle_key, budget).await? else {
      return Ok(None);
    };
    let doc_id = read_u64(&raw).ok_or(Error::CorruptRow("handle row"))?;
    store.delete(&handle_key, budget).await?;
    self.tombstone_doc(store, doc_id, budget).await?;
    Ok(Some(doc_id))
  }

  /// Stages tombstones for every lexeme of one document.
  ///
  /// The document-handle row is removed even when the stored vector is already
  /// gone, so a `Not` query never keeps a ghost document that no longer has an
  /// exact vector to recheck.
  async fn tombstone_doc(
    &self,
    store: &mut impl GinStore,
    doc_id: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let vector_key = self.key.doc_vector_key(doc_id);
    if let Some(raw) = store.get(&vector_key, budget).await? {
      let vector = TsVector::decode(&raw)?;
      for lexeme in vector.lexeme_li() {
        store
          .put(
            &self.key.delta_key(lexeme.text(), doc_id),
            &[DELTA_DEAD as u8],
            budget,
          )
          .await?;
      }
      store.delete(&vector_key, budget).await?;
    }
    store
      .delete(&self.key.doc_handle_key(doc_id), budget)
      .await?;
    store.delete(&self.key.doc_stat_key(doc_id), budget).await?;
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
    Ok(Some(TsVector::decode(&raw)?))
  }

  /// Reads the compact BM25 statistics of one document.
  pub async fn doc_stat(
    &self,
    store: &mut impl GinStore,
    doc_id: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<DocStat>> {
    let Some(raw) = store.get(&self.key.doc_stat_key(doc_id), budget).await? else {
      return Ok(None);
    };
    Ok(Some(DocStat::decode(&raw)?))
  }

  /// Merges every pending delta into compressed shards in one pass.
  ///
  /// Callers that must respect a TiKV transaction size or timeout bound use
  /// [`Self::compact_pages`] and commit each bounded batch instead.
  pub async fn compact(
    &self,
    store: &mut impl GinStore,
    budget: TimeoutBudget,
  ) -> Result<CompactReport> {
    self.compact_pages(store, u32::MAX, budget).await
  }

  /// Merges pending deltas into compressed shards in at most `max_page` pages.
  ///
  /// One page holds at most [`SCAN_PAGE`] delta keys. Returning after
  /// `max_page` pages keeps a single invocation inside the caller's transaction
  /// size and timeout bounds; a caller loops until a pass reports
  /// [`CompactReport::delta_cnt`] zero.
  pub async fn compact_pages(
    &self,
    store: &mut impl GinStore,
    max_page: u32,
    budget: TimeoutBudget,
  ) -> Result<CompactReport> {
    let span = self.key.delta_scan_span();
    let mut report = CompactReport::default();
    let mut cursor = span.begin.clone();
    let mut page_n = 0_u32;
    while page_n < max_page && !past_end(&cursor, &span.end) {
      check_budget(budget)?;
      let page = store.scan(&cursor, &span.end, SCAN_PAGE, budget).await?;
      let Some((last_key, _)) = page.last() else {
        break;
      };
      let short = page.len() < SCAN_PAGE as usize;
      cursor = after_key(last_key);
      page_n += 1;
      report.delta_cnt += page.len();
      let mut group_li: Vec<DeltaGroup> = Vec::new();
      for (key, value) in &page {
        let Some((escaped, doc_id)) = self.key.parse_delta(key) else {
          continue;
        };
        let Some(&raw) = value.first() else {
          return Err(Error::CorruptRow("empty delta value"));
        };
        let op = raw as i8;
        if op != DELTA_LIVE && op != DELTA_DEAD {
          return Err(Error::CorruptRow("unknown delta operation"));
        }
        let chunk = doc_id >> CHUNK_BITS;
        match group_li.last_mut() {
          Some(last) if last.escaped.as_slice() == escaped && last.chunk == chunk => {
            last.op_li.push((doc_id, op));
          }
          _ => group_li.push(DeltaGroup {
            escaped: escaped.to_vec(),
            chunk,
            op_li: vec![(doc_id, op)],
          }),
        }
      }
      if !group_li.is_empty() {
        let key_li: Vec<Vec<u8>> = group_li
          .iter()
          .map(|group| self.key.chunk_key_escaped(&group.escaped, group.chunk))
          .collect::<Result<Vec<_>>>()?;
        let raw_li = batch_get_page(store, &key_li, budget).await?;
        for ((group, chunk_key), raw_opt) in group_li.iter().zip(&key_li).zip(raw_li) {
          let (mut bitmap, existed) = match raw_opt {
            Some(raw) => (RoaringBitmap::deserialize_from(raw.as_slice())?, true),
            None => (RoaringBitmap::new(), false),
          };
          for &(doc_id, op) in &group.op_li {
            let offset = (doc_id & CHUNK_MASK) as u32;
            if op == DELTA_LIVE {
              bitmap.insert(offset);
            } else {
              bitmap.remove(offset);
            }
          }
          if bitmap.is_empty() {
            if existed {
              store.delete(chunk_key, budget).await?;
              report.chunk_delete_cnt += 1;
            }
          } else {
            let mut raw = Vec::with_capacity(bitmap.serialized_size());
            bitmap.serialize_into(&mut raw)?;
            store.put(chunk_key, &raw, budget).await?;
            report.chunk_write_cnt += 1;
          }
        }
      }
      for (key, _) in page {
        store.delete(&key, budget).await?;
      }
      if short {
        break;
      }
    }
    log::debug!(
      delta = report.delta_cnt,
      chunk_write = report.chunk_write_cnt,
      chunk_delete = report.chunk_delete_cnt;
      "gin compaction finished"
    );
    Ok(report)
  }
}
