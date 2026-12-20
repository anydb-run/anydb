//! Batched in-transaction index backfill tests (`r8p8`).
//!
//! One page encodes entries once, batches usage owner reads, and rejects a
//! strict unique duplicate that only appears on a later page through the
//! transaction write set.

use std::error;

use anydb_base::{ColId, IndexId, OwnedDatum, TierPolicy};
use anydb_catalog::{FIRST_USER_OID, IndexMeta};
use anydb_index::{Error as AnydbIndexError, Handle};
use anydb_kv_mock::MockCluster;
use anydb_store::{Error, SqlTxnCfg, TableStore};
use hio::MockRuntime;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type IndexedStoreResult = Result<(TableStore, IndexMeta), Box<dyn error::Error>>;

fn indexed_store() -> IndexedStoreResult {
  let mut meta = support::table_meta(None);
  meta.tier_policy = TierPolicy::HOT_ONLY;
  meta.index_li.push(IndexMeta::new(
    IndexId::new(10),
    "idx_name",
    FIRST_USER_OID + 23,
    vec![ColId::new(2)],
  ));
  meta.index_li[0].unique = true;
  let index = meta.index_li[0].clone();
  Ok((TableStore::new(meta, ColId::new(1))?, index))
}

#[test]
fn r8p8_page_rejects_duplicate_from_previous_page_through_write_set() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let base = TableStore::new(support::table_meta(None), ColId::new(1))?;
    let (indexed, index) = indexed_store()?;
    let spec = indexed.prepare_backfill(&index)?;
    let projection = spec.referenced_col_li();
    let mut txn = support::begin(&cluster, SqlTxnCfg::new()).await?;
    for (id, name) in [(1_i64, "dup"), (2_i64, "other"), (3_i64, "dup")] {
      base.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text(name.into())),
        ],
      )?;
    }
    indexed
      .backfill_index_page(
        &mut txn,
        &spec,
        &projection,
        vec![(Handle::Int(1), vec![OwnedDatum::Text("dup".into())])],
      )
      .await?;
    indexed
      .backfill_index_page(
        &mut txn,
        &spec,
        &projection,
        vec![(Handle::Int(2), vec![OwnedDatum::Text("other".into())])],
      )
      .await?;
    let err = indexed
      .backfill_index_page(
        &mut txn,
        &spec,
        &projection,
        vec![(Handle::Int(3), vec![OwnedDatum::Text("dup".into())])],
      )
      .await
      .err()
      .ok_or("duplicate on a later page must fail")?;
    assert!(matches!(
      err,
      Error::Index(AnydbIndexError::UniqueViolation(_))
    ));
    assert_eq!(err.sqlstate(), "23505");
    txn.rollback().await?;
    assert!(txn.usage_pending().is_zero());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r8p8_flushed_uncommitted_rows_feed_page_backfill() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let base = TableStore::new(support::table_meta(None), ColId::new(1))?;
    let (indexed, index) = indexed_store()?;
    let spec = indexed.prepare_backfill(&index)?;
    let projection = spec.referenced_col_li();
    let mut txn = support::begin(
      &cluster,
      SqlTxnCfg::new().optimistic().with_owner(Some(101)),
    )
    .await?;
    for id in 1_i64..=3 {
      base.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text(format!("v{id}").into())),
        ],
      )?;
    }
    txn.flush_chunk().await?;
    assert!(txn.is_flushed());

    let raw_li = base.scan_raw_dir(&mut txn, (None, None), 16, false).await?;
    assert_eq!(raw_li.len(), 3);
    let mut page_li = Vec::with_capacity(raw_li.len());
    for (raw_key, raw) in raw_li {
      let handle = base.decode_row_handle(&raw_key)?;
      let val_li = base.decode_projected(
        &raw,
        &projection,
        anydb_store::RowKeyAad::new(txn.keyspace_id(), &raw_key),
      )?;
      page_li.push((handle, val_li));
    }
    indexed
      .backfill_index_page(&mut txn, &spec, &projection, page_li)
      .await?;
    let entry_li = base
      .scan_index(&mut txn, &index, (None, None), 16, false)
      .await?;
    assert_eq!(entry_li.len(), 3);
    assert!(!txn.usage_pending().is_zero());
    txn.commit().await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
