//! Explicit data probes meter only committed logical storage responses.
use anydb_base::{ColId, LockStrength, LockWait, RawUsageDelta};
use anydb_index::Handle;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_store::{IsolationLevel, SqlTxnCfg, TableStore};
use anydb_tuple::push_index_prefix;
use hio::MockRuntime;
use support::{TestResult, begin, table_meta};

mod support;

#[test]
fn scan_charges_only_visible_committed_rows_after_overlay_merge() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let key = |id| store.row_key(&Handle::Int(id));
    let mut seed = begin(&cluster, SqlTxnCfg::new()).await?;
    for id in 2..=5 {
      seed.put(&key(id), b"old")?;
    }
    seed.commit().await?;
    for flush in [false, true] {
      let cfg = SqlTxnCfg::new()
        .optimistic()
        .with_isolation(IsolationLevel::ReadCommitted);
      let mut txn = begin(&cluster, cfg).await?;
      txn.put(&key(1), b"first")?;
      txn.put(&key(3), b"replacement")?;
      txn.delete(&key(4))?;
      if flush {
        txn.flush_chunk().await?;
      }
      txn.begin_stmt_snapshot().await?;
      {
        let mut probe = txn.meter_reads();
        let first = store
          .scan_raw_dir(&mut probe, (None, None), 1, false)
          .await?;
        assert_eq!(first[0].0, key(1));
        assert_eq!(probe.usage_pending().read_byte, 0);
        let start = Handle::Int(2).encode_handle();
        let rest = store
          .scan_raw_dir(&mut probe, (Some(&start), None), 8, false)
          .await?;
        assert_eq!(rest.len(), 3);
        assert_eq!(rest[1].1, b"replacement");
        let expected = u64::try_from(key(2).len() + key(5).len() + 2 * b"old".len())?;
        let usage = probe.usage_pending();
        assert_eq!(
          (usage.read_row_cnt, usage.read_byte),
          (2, expected),
          "flush={flush}"
        );
        let reverse = store
          .scan_raw_dir(&mut probe, (None, None), 8, true)
          .await?;
        assert_eq!(reverse.len(), 4);
        let usage = probe.usage_pending();
        assert_eq!((usage.read_row_cnt, usage.read_byte), (4, expected * 2));
      }
      let metered = txn.usage_pending();
      store.scan_raw_dir(&mut txn, (None, None), 8, false).await?;
      assert_eq!(txn.usage_pending(), metered);
      txn.rollback().await?;
    }
    Ok(())
  }))
}

#[test]
fn range_continuations_do_not_charge_byte_trimmed_rows_twice() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = table_meta();
    let table = meta.phys_table_id;
    let store = TableStore::new(meta, ColId::new(1))?;
    let key = |id| store.row_key(&Handle::Int(id));
    let mut seed = begin(&cluster, SqlTxnCfg::new()).await?;
    for id in 1..=4 {
      seed.put(&key(id), b"row")?;
    }
    seed.commit().await?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let row_byte = u64::try_from(key(1).len() + b"row".len())?;
    for start in [1, 2] {
      let range_li = [(key(start), key(3)), (key(start + 2), key(5))];
      let page_li = txn
        .meter_reads()
        .scan_scoped_multi_page(table, &range_li, 8, 1)
        .await?;
      for ((page, more), (begin, _)) in page_li.iter().zip(&range_li) {
        assert_eq!(page.len(), 1);
        assert_eq!(&page[0].0, begin);
        assert_eq!(*more, start == 1);
      }
      let usage = txn.usage_pending();
      let count = u64::try_from(start)? * 2;
      assert_eq!(
        (usage.read_row_cnt, usage.read_byte),
        (count, count * row_byte)
      );
    }
    txn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn lock_validation_does_not_charge_overwritten_rows() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let key = store.row_key(&Handle::Int(1));
    let mut seed = begin(&cluster, SqlTxnCfg::new()).await?;
    seed.put(&key, b"old")?;
    seed.commit().await?;

    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    txn.put(&key, b"new")?;
    {
      let mut probe = txn.meter_reads();
      let single = probe
        .get_for_update(&key, LockStrength::KeyShare, LockWait::Block)
        .await?;
      let batch = probe
        .batch_get_for_update(&[key], LockStrength::KeyShare, LockWait::Block)
        .await?;
      assert_eq!(single.as_deref(), Some(b"new".as_slice()));
      assert_eq!(batch, [single]);
    }
    let usage = txn.commit().await?.usage;
    assert_eq!((usage.read_row_cnt, usage.read_byte), (0, 0));
    Ok(())
  }))
}

#[test]
fn probe_usage_follows_lock_dedup_overlay_and_savepoint() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = table_meta();
    let table = meta.phys_table_id;
    let store = TableStore::new(meta, ColId::new(1))?;
    let key = store.row_key(&Handle::Int(1));
    let other = store.row_key(&Handle::Int(2));
    let absent = store.row_key(&Handle::Int(3));
    let mut index = Vec::new();
    push_index_prefix(&mut index, table, 1);
    index.push(1);
    let raw = b"stored";
    let row_byte = u64::try_from(key.len() + raw.len())?;
    let index_byte = u64::try_from(index.len() + key.len())?;
    let mut seed = begin(&cluster, SqlTxnCfg::new()).await?;
    seed.put(&key, raw)?;
    seed.put(&index, &key)?;
    seed.commit().await?;

    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    txn.put(&other, b"local")?;
    let row = RawUsageDelta::new(1, 0, 0).with_io_byte(row_byte, 0);
    {
      let mut probe = txn.meter_reads();
      let requested = [key.clone(), key.clone(), other.clone(), absent.clone()];
      let got = probe
        .batch_get_for_update(&requested, LockStrength::KeyShare, LockWait::Block)
        .await?;
      assert_eq!(got[0], got[1]);
      assert_eq!(got[2].as_deref(), Some(b"local".as_slice()));
      assert_eq!(got[3], None);
      assert_eq!(probe.usage_pending(), row);
      probe.savepoint("s")?;
      probe
        .meter_reads()
        .batch_get(&[index.clone(), other, absent])
        .await?;
      assert_eq!(probe.usage_pending().read_byte, row_byte + index_byte);
      let page = store
        .scan_raw_dir(&mut probe, (None, None), 8, false)
        .await?;
      assert_eq!(page.len(), 2);
      assert_eq!(
        probe.usage_pending(),
        RawUsageDelta::new(2, 0, 0).with_io_byte(row_byte * 2 + index_byte, 0)
      );
      probe.rollback_to_savepoint("s").await?;
      assert_eq!(probe.usage_pending(), row);
      probe.get(&index).await?;
      probe.release_savepoint("s")?;
    }
    txn.get(&key).await?;
    assert_eq!(
      txn.commit().await?.usage,
      row.with_io_byte(row_byte + index_byte, 0)
    );
    Ok(())
  }))
}
