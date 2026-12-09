//! Table reads: point probes, batched probes and scoped scans.

use anydb_base::{ColId, LockStrength, LockWait, OwnedDatum};
use anydb_catalog::IndexMeta;
use anydb_index::Handle;
use anydb_kv::KvClient;

use super::{ScanBound, TableStore, range_pair};
use crate::{error::Result, txn::SqlTxn};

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
  /// Every row key of `handle_li` is locked pessimistically in one batch and
  /// decoded into one value per projected column, including catalog defaults
  /// for columns the payload omits. The single-handle shape probes
  /// [`SqlTxn::get_for_update`] directly. A missing row yields `None`; a row
  /// locked by another transaction is waited for.
  pub async fn batch_get_for_update<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    handle_li: &[Handle],
    projection: &[ColId],
  ) -> Result<Vec<Option<Vec<(ColId, OwnedDatum)>>>> {
    if let [handle] = handle_li {
      let key = self.row_key(handle);
      let Some(raw) = txn
        .get_for_update(&key, LockStrength::Update, LockWait::Block)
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
      .batch_get_for_update(&key_li, LockStrength::Update, LockWait::Block)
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

  /// Scans raw key-value pairs inside a handle range, tracking SSI epochs when required.
  pub async fn scan_raw_dir<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    range: ScanBound<'_>,
    limit: u32,
    reverse: bool,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    if txn.isolation().is_serializable() {
      txn
        .track_epoch(self.meta.phys_table_id, self.meta.scope_id)
        .await?;
    }
    let (start, stop) = self.row_span(range.0, range.1);
    if !stop.is_empty() && start >= stop {
      return Ok(Vec::new());
    }
    if reverse {
      txn.scan_reverse(&start, &stop, limit).await
    } else {
      txn.scan(&start, &stop, limit).await
    }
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
    if txn.isolation().is_serializable() {
      txn
        .track_epoch(self.meta.phys_table_id, self.meta.scope_id)
        .await?;
    }
    let index_range = self.index_range(index)?;
    let (index_start, index_stop) = range_pair(&index_range);
    let start = match range.0 {
      Some(begin) if begin > index_start.as_slice() => begin.to_vec(),
      _ => index_start,
    };
    let stop = match range.1 {
      Some(end) if !index_stop.is_empty() && end < index_stop.as_slice() => end.to_vec(),
      _ => index_stop,
    };
    if !stop.is_empty() && start >= stop {
      return Ok(Vec::new());
    }
    if reverse {
      txn.scan_reverse(&start, &stop, limit).await
    } else {
      txn.scan(&start, &stop, limit).await
    }
  }
}
