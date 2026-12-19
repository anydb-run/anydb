//! Table reads: point probes, batched probes and scoped scans.

use anydb_base::{ColId, LockStrength, LockWait, OwnedDatum, next_key};
use anydb_catalog::IndexMeta;
use anydb_index::Handle;
use anydb_kv::KvClient;

use super::{ScanBound, TableStore};
use crate::{
  error::{Error, Result},
  txn::SqlTxn,
};

impl TableStore {
  /// Reads one row, filling absent columns from their catalog default.
  pub async fn get<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    handle: &Handle,
    projection: &[ColId],
  ) -> Result<Option<Vec<(ColId, OwnedDatum)>>> {
    let key = self.row_key(handle);
    let Some(raw) = txn.get(&key).await? else {
      return Ok(None);
    };
    Ok(Some(self.decode(&raw, projection)?))
  }

  /// Reads one row directly into dense projection-order values.
  pub async fn get_projected_row<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    handle: &Handle,
    projection: &[ColId],
  ) -> Result<Option<Vec<OwnedDatum>>> {
    let key = self.row_key(handle);
    let Some(raw) = txn.get(&key).await? else {
      return Ok(None);
    };
    Ok(Some(self.decode_projected(&raw, projection)?))
  }

  /// Reads several rows by handle, filling absent columns from their default.
  ///
  /// The transaction overlay wins over the snapshot for every key, and the
  /// remaining keys are fetched in one batched snapshot round. A missing row
  /// yields `None`; an existing row always returns one value per projected
  /// column, including catalog defaults for columns the payload omits.
  pub async fn batch_get<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    handle_li: &[Handle],
    projection: &[ColId],
  ) -> Result<Vec<Option<Vec<(ColId, OwnedDatum)>>>> {
    // A single-handle probe is the common ORM shape; it skips the key list and
    // the decode loop of the multi-row path.
    if let [handle] = handle_li {
      let key = self.row_key(handle);
      let Some(raw) = txn.get(&key).await? else {
        return Ok(vec![None]);
      };
      return Ok(vec![Some(self.decode(&raw, projection)?)]);
    }
    let key_li: Vec<Vec<u8>> = handle_li
      .iter()
      .map(|handle| self.row_key(handle))
      .collect();
    let raw_li = txn.batch_get(&key_li).await?;
    let mut out = Vec::with_capacity(raw_li.len());
    for raw in raw_li {
      out.push(
        raw
          .as_deref()
          .map(|raw| self.decode(raw, projection))
          .transpose()?,
      );
    }
    Ok(out)
  }

  /// Locks several rows by handle and returns their latest committed values.
  ///
  /// Every row key of `handle_li` and its usage owner record are locked
  /// pessimistically in one batch and decoded into one value per projected
  /// column, including catalog defaults for columns the payload omits. The
  /// single-handle shape probes [`SqlTxn::get_for_update_row`] directly. A
  /// missing row yields `None`; a row locked by another transaction is waited
  /// for.
  pub async fn batch_get_for_update<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    handle_li: &[Handle],
    projection: &[ColId],
  ) -> Result<Vec<Option<Vec<(ColId, OwnedDatum)>>>> {
    if let [handle] = handle_li {
      let key = self.row_key(handle);
      let Some(raw) = txn
        .get_for_update_row(&key, LockStrength::Update, LockWait::Block)
        .await?
      else {
        return Ok(vec![None]);
      };
      return Ok(vec![Some(self.decode(&raw, projection)?)]);
    }
    let key_li: Vec<Vec<u8>> = handle_li
      .iter()
      .map(|handle| self.row_key(handle))
      .collect();
    let raw_li = txn
      .batch_get_for_update_row_li(&key_li, LockStrength::Update, LockWait::Block)
      .await?;
    let mut out = Vec::with_capacity(raw_li.len());
    for raw in raw_li {
      out.push(
        raw
          .as_deref()
          .map(|raw| self.decode(raw, projection))
          .transpose()?,
      );
    }
    Ok(out)
  }

  /// Reads several rows by handle directly into dense projection-order values.
  pub async fn batch_get_projected_row_li<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    handle_li: &[Handle],
    projection: &[ColId],
  ) -> Result<Vec<Option<Vec<OwnedDatum>>>> {
    if let [handle] = handle_li {
      let key = self.row_key(handle);
      let Some(raw) = txn.get(&key).await? else {
        return Ok(vec![None]);
      };
      return Ok(vec![Some(self.decode_projected(&raw, projection)?)]);
    }
    let key_li: Vec<Vec<u8>> = handle_li
      .iter()
      .map(|handle| self.row_key(handle))
      .collect();
    let raw_li = txn.batch_get(&key_li).await?;
    let mut out = Vec::with_capacity(raw_li.len());
    for raw in raw_li {
      out.push(
        raw
          .as_deref()
          .map(|raw| self.decode_projected(raw, projection))
          .transpose()?,
      );
    }
    Ok(out)
  }

  /// Scans raw key-value pairs inside a handle range, tracking exact SSI range epochs when required.
  pub async fn scan_raw_dir<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    range: ScanBound<'_>,
    limit: u32,
    reverse: bool,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let (start, stop) = self.row_span(range.0, range.1);
    if !stop.is_empty() && start >= stop {
      return Ok(Vec::new());
    }
    txn
      .scan_scoped(
        (self.meta.phys_table_id, self.meta.scope_id),
        (&start, &stop),
        limit,
        reverse,
      )
      .await
  }

  /// Scans a handle range inside the table scope, decoding dense projection-order rows.
  pub async fn scan_projected_row_li<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    range: ScanBound<'_>,
    limit: u32,
    projection: &[ColId],
  ) -> Result<Vec<Vec<OwnedDatum>>> {
    self
      .scan_projected_row_li_dir(txn, range, limit, projection, false)
      .await
  }

  /// Scans one bounded page from each handle range inside the table scope.
  ///
  /// Returns `(row_li, next_begin)` aligned with `range_li`. `next_begin` is
  /// `None` when that range is exhausted, otherwise it is the exclusive start
  /// key of the next page. Every page is bounded by `limit` rows per range and
  /// by `byte_max` raw key/value bytes across all ranges.
  pub async fn scan_projected_row_range_page_li<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    range_li: &[ScanBound<'_>],
    limit: u32,
    byte_max: usize,
    projection: &[ColId],
  ) -> Result<Vec<(Vec<Vec<OwnedDatum>>, Option<Vec<u8>>)>> {
    let mut span_li = Vec::with_capacity(range_li.len());
    for range in range_li {
      span_li.push(self.row_span(range.0, range.1));
    }
    let page_li = txn
      .scan_scoped_multi_page(
        (self.meta.phys_table_id, self.meta.scope_id),
        &span_li,
        limit,
        byte_max,
      )
      .await?;
    let mut out_li = Vec::with_capacity(span_li.len());
    for (pair_li, has_more) in page_li {
      let mut row_li = Vec::with_capacity(pair_li.len());
      let mut next_begin = None;
      for (key, raw) in pair_li {
        row_li.push(self.decode_projected(&raw, projection)?);
        let handle_key = key
          .strip_prefix(self.cached_row_prefix.as_slice())
          .ok_or(Error::CorruptRow("row key prefix mismatch"))?;
        next_begin = Some(next_key(handle_key));
      }
      out_li.push((row_li, if has_more { next_begin } else { None }));
    }
    Ok(out_li)
  }

  /// Scans a handle range in reverse order, decoding dense projection-order rows.
  pub async fn scan_projected_row_li_reverse<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    range: ScanBound<'_>,
    limit: u32,
    projection: &[ColId],
  ) -> Result<Vec<Vec<OwnedDatum>>> {
    self
      .scan_projected_row_li_dir(txn, range, limit, projection, true)
      .await
  }

  async fn scan_projected_row_li_dir<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    range: ScanBound<'_>,
    limit: u32,
    projection: &[ColId],
    reverse: bool,
  ) -> Result<Vec<Vec<OwnedDatum>>> {
    let pair_li = self.scan_raw_dir(txn, range, limit, reverse).await?;
    let mut out = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      out.push(self.decode_projected(&raw, projection)?);
    }
    Ok(out)
  }

  /// Scans a handle range inside the table scope.
  ///
  /// Under `SERIALIZABLE` the call also registers the table predicate epoch,
  /// which commit revalidates before accepting the transaction.
  pub async fn scan<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    begin: Option<&[u8]>,
    end: Option<&[u8]>,
    limit: u32,
    projection: &[ColId],
  ) -> Result<Vec<(Vec<u8>, Vec<(ColId, OwnedDatum)>)>> {
    self
      .scan_dir(txn, (begin, end), limit, projection, false)
      .await
  }

  /// Scans rows inside `[begin, end)` in descending primary-key order.
  pub async fn scan_reverse<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    begin: Option<&[u8]>,
    end: Option<&[u8]>,
    limit: u32,
    projection: &[ColId],
  ) -> Result<Vec<(Vec<u8>, Vec<(ColId, OwnedDatum)>)>> {
    self
      .scan_dir(txn, (begin, end), limit, projection, true)
      .await
  }

  async fn scan_dir<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    range: ScanBound<'_>,
    limit: u32,
    projection: &[ColId],
    reverse: bool,
  ) -> Result<Vec<(Vec<u8>, Vec<(ColId, OwnedDatum)>)>> {
    let pair_li = self.scan_raw_dir(txn, range, limit, reverse).await?;
    let mut out = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      out.push((key, self.decode(&raw, projection)?));
    }
    Ok(out)
  }

  /// Inclusive start and exclusive end key bounds for sparse scans.
  pub async fn scan_sparse<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    range: ScanBound<'_>,
    limit: u32,
    projection: &[ColId],
    decode_slot_li: &[usize],
  ) -> Result<Vec<(Vec<u8>, Vec<OwnedDatum>)>> {
    self
      .scan_sparse_dir(txn, range, limit, (projection, decode_slot_li), false)
      .await
  }

  /// Scans sparse columns in descending primary-key order.
  pub async fn scan_sparse_reverse<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    range: ScanBound<'_>,
    limit: u32,
    projection: &[ColId],
    decode_slot_li: &[usize],
  ) -> Result<Vec<(Vec<u8>, Vec<OwnedDatum>)>> {
    self
      .scan_sparse_dir(txn, range, limit, (projection, decode_slot_li), true)
      .await
  }

  async fn scan_sparse_dir<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    range: ScanBound<'_>,
    limit: u32,
    col_span: (&[ColId], &[usize]),
    reverse: bool,
  ) -> Result<Vec<(Vec<u8>, Vec<OwnedDatum>)>> {
    let (projection, decode_slot_li) = col_span;
    let pair_li = self.scan_raw_dir(txn, range, limit, reverse).await?;
    let mut out = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      out.push((key, self.decode_sparse(&raw, projection, decode_slot_li)?));
    }
    Ok(out)
  }

  /// Scans one index inside the table scope.
  ///
  /// `range` narrows the index key space, and `reverse` scans in descending key
  /// order. Both bounds are clamped to the index prefix so a caller can never
  /// escape into another index or table.
  pub async fn scan_index<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    index: &IndexMeta,
    range: ScanBound<'_>,
    limit: u32,
    reverse: bool,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let index_range = self.index_range(index)?;
    let (index_start, index_stop) = index_range.to_kv_bounds();
    let Some((start, stop)) = clamp_index_bounds(index_start, index_stop, range) else {
      return Ok(Vec::new());
    };
    txn
      .scan_scoped(
        (self.meta.phys_table_id, self.meta.scope_id),
        (&start, &stop),
        limit,
        reverse,
      )
      .await
  }
}

/// Owned half-open key interval produced by one clamped scan.
type OwnedScanBound = (Vec<u8>, Vec<u8>);

/// Clamps a caller range to the index prefix bounds.
///
/// An empty `index_stop` is the wire convention for an unbounded upper edge,
/// so the caller's own end bound must still apply. Returns `None` when the
/// clamped half-open interval is empty.
fn clamp_index_bounds(
  index_start: Vec<u8>,
  index_stop: Vec<u8>,
  range: ScanBound<'_>,
) -> Option<OwnedScanBound> {
  let start = match range.0 {
    Some(begin) if begin > index_start.as_slice() => begin.to_vec(),
    _ => index_start,
  };
  let stop = match range.1 {
    Some(end) if index_stop.is_empty() || end < index_stop.as_slice() => end.to_vec(),
    _ => index_stop,
  };
  let empty = !stop.is_empty() && start >= stop;
  (!empty).then_some((start, stop))
}

#[cfg(test)]
mod r9k11a_test {
  use super::clamp_index_bounds;

  type ByteRange<'a> = (Option<&'a [u8]>, Option<&'a [u8]>);

  fn clamp(range: ByteRange<'_>) -> Option<super::OwnedScanBound> {
    clamp_index_bounds(b"idx_a".to_vec(), b"idx_b".to_vec(), range)
  }

  #[test]
  fn r9k11a_empty_index_stop_applies_caller_end() {
    let bounds = clamp_index_bounds(b"idx_a".to_vec(), Vec::new(), (None, Some(b"idx_z")))
      .expect("non-empty range");
    assert_eq!(bounds, (b"idx_a".to_vec(), b"idx_z".to_vec()));

    let bounds = clamp_index_bounds(
      b"idx_a".to_vec(),
      Vec::new(),
      (Some(b"idx_b"), Some(b"idx_c")),
    )
    .expect("non-empty range");
    assert_eq!(bounds, (b"idx_b".to_vec(), b"idx_c".to_vec()));
  }

  #[test]
  fn r9k11a_empty_index_stop_without_end_stays_unbounded() {
    let bounds =
      clamp_index_bounds(b"idx_a".to_vec(), Vec::new(), (None, None)).expect("non-empty range");
    assert_eq!(bounds, (b"idx_a".to_vec(), Vec::new()));
  }

  #[test]
  fn r9k11a_index_stop_clamps_inner_end() {
    assert_eq!(
      clamp((Some(b"idx_a"), Some(b"idx_a1"))),
      Some((b"idx_a".to_vec(), b"idx_a1".to_vec()))
    );
    assert_eq!(
      clamp((Some(b"idx_a"), Some(b"idx_c"))),
      Some((b"idx_a".to_vec(), b"idx_b".to_vec()))
    );
    assert_eq!(
      clamp((Some(b"a"), Some(b"idx_z"))),
      Some((b"idx_a".to_vec(), b"idx_b".to_vec()))
    );
  }

  #[test]
  fn r9k11a_empty_range_yields_none() {
    assert_eq!(clamp((Some(b"idx_c"), Some(b"idx_b"))), None);
    assert_eq!(clamp((Some(b"idx_b"), Some(b"idx_b"))), None);
    assert_eq!(
      clamp_index_bounds(
        b"idx_a".to_vec(),
        Vec::new(),
        (Some(b"idx_b"), Some(b"idx_b"))
      ),
      None
    );
  }
}
