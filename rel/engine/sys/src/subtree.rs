//! Breadth-first tenant subtree discovery over `tenant_child` rows.

use core::future::Future;
use std::collections::{BTreeSet, VecDeque};

use anydb_spi_kv::{KeyRange, KvTxn};
use anydb_spi_rel::{
  RelErr, RelResult, RelRow, RowKeyAad, decode_static_row_with_aad, prefix_upper, row_prefix,
};
use anydb_spi_type::{KeyspaceId, RowScratch, TenantId};

use crate::TenantChildRow;

const TENANT_CHILD_PAGE_CNT: usize = 256;

/// Snapshot reader yielding raw `tenant_child` rows for one parent tenant.
pub trait TenantChildReader {
  /// Scans one page of `(physical_key, raw_value)` `tenant_child` rows under `parent`.
  ///
  /// `cursor` starts empty for each parent and is advanced by the implementation;
  /// it is left empty when no further page remains.
  fn scan_tenant_child_page(
    &mut self,
    parent: TenantId,
    cursor: &mut Vec<u8>,
    limit: usize,
  ) -> impl Future<Output = RelResult<Vec<(Vec<u8>, Vec<u8>)>>>;
}

impl<T: KvTxn> TenantChildReader for T {
  async fn scan_tenant_child_page(
    &mut self,
    parent: TenantId,
    cursor: &mut Vec<u8>,
    limit: usize,
  ) -> RelResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let prefix = row_prefix(true, &parent.get().to_be_bytes(), TenantChildRow::TABLE)?;
    let end = prefix_upper(&prefix)?;
    let mut start = prefix.clone();
    start.extend_from_slice(cursor);
    if !end.is_empty() && start >= end {
      cursor.clear();
      return Ok(Vec::new());
    }
    let pairs = self
      .scan(&KeyRange::forward(start, end, limit), None)
      .await?;
    cursor.clear();
    if pairs.len() == limit
      && let Some(last) = pairs.last()
      && let Some(suffix) = last.key.get(prefix.len()..)
    {
      cursor.extend_from_slice(suffix);
      cursor.push(0);
    }
    Ok(pairs.into_iter().map(|pair| (pair.key, pair.val)).collect())
  }
}

/// Discovers `root_tenant` and all descendants via `tenant_child` inside one snapshot transaction.
pub async fn collect_tenant_subtree_in_txn<R: TenantChildReader>(
  reader: &mut R,
  root_tenant: TenantId,
) -> RelResult<Vec<TenantId>> {
  let mut out = vec![root_tenant];
  let mut seen = BTreeSet::new();
  seen.insert(root_tenant.get());
  let mut queue = VecDeque::from([root_tenant]);
  let mut scratch = RowScratch::new();
  while let Some(parent_id) = queue.pop_front() {
    let mut cursor = Vec::new();
    loop {
      let page = reader
        .scan_tenant_child_page(parent_id, &mut cursor, TENANT_CHILD_PAGE_CNT)
        .await?;
      let page_cnt = page.len();
      for (key, val) in page {
        let aad = RowKeyAad::new(KeyspaceId::default(), &key);
        let child = decode_static_row_with_aad::<TenantChildRow>(&val, &mut scratch, aad)?;
        let Some(child_id) = TenantId::new(child.child_id) else {
          return Err(RelErr::TypeMismatch(Box::from(
            "corrupt tenant_child row: zero child_id",
          )));
        };
        if seen.insert(child_id.get()) {
          out.push(child_id);
          queue.push_back(child_id);
        }
      }
      if page_cnt < TENANT_CHILD_PAGE_CNT || cursor.is_empty() {
        break;
      }
    }
  }
  Ok(out)
}
