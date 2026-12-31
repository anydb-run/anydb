use std::{error, rc::Rc};

use anydb_base::{ColId, OwnedDatum};
use anydb_catalog::ColumnMeta;
use anydb_exec::{IndexLookUpExec, PhysExec, ScanExec};
use anydb_index::{Handle, LOCAL_INCLUDE_TAG, index_prefix};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_plan::opt::index::{CoveringCheck, build_covering_scan_plan};
use anydb_spi_type::SqlType;
use anydb_store::{SqlTxn, SqlTxnOwner, TableStore};
use anydb_tuple::{KeyDatum, encode_key, encode_value};
use hio::MockRuntime;

use super::{CountingStore, ReadCounter, TestResult, begin, collect_rows, table_meta};

#[test]
fn covering_scan_rejects_out_of_range_date_and_bool() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let counter = Rc::new(ReadCounter::default());
    let mut meta = table_meta(vec![ColId::new(3)]);
    meta.column_li[1] = ColumnMeta::new(ColId::new(2), "k", SqlType::Bool);
    meta.column_li[2] = ColumnMeta::new(ColId::new(3), "x", SqlType::Date);
    let idx = meta.index_li[0].clone();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let proj = vec![ColId::new(2), ColId::new(3)];
    let cov_plan = build_covering_scan_plan(&CoveringCheck {
      table: &meta,
      index: &idx,
      projection_li: &proj,
      used_slot_li: None,
      sys_col_li: &[],
      has_lock: false,
    })
    .ok_or("covering plan")?;

    let put_raw =
      |txn: &mut SqlTxn<CountingStore>, id: i64, bool_wire: i64, date_wire: i64| -> TestResult {
        let mut col_raw = Vec::new();
        encode_key(&KeyDatum::Int(bool_wire), &mut col_raw)?;
        let mut tail = Vec::new();
        Handle::Int(id).write_index_tail(&mut tail);
        let mut key = index_prefix(meta.phys_table_id, idx.index_id)?;
        key.extend_from_slice(&col_raw);
        key.extend_from_slice(&tail);
        let mut val = vec![LOCAL_INCLUDE_TAG];
        encode_value(&KeyDatum::Int(date_wire), &mut val)?;
        txn.put(&key, &val)?;
        Ok(())
      };
    let scan_once = |txn: SqlTxn<CountingStore>| {
      let meta = meta.clone();
      let idx = idx.clone();
      let proj = proj.clone();
      let cov_plan = cov_plan.clone();
      async move {
        let mut exec = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(
          IndexLookUpExec::from_index(
            TableStore::new(meta, ColId::new(1))?,
            SqlTxnOwner::new(txn).handle(),
            idx,
            proj,
            vec![SqlType::Bool, SqlType::Date],
          )?
          .with_covering(cov_plan),
        )));
        collect_rows(&mut exec).await
      }
    };

    // Valid round-trip for bool (0, 1) and date (extremes + interior).
    let mut writer = begin(&cluster, &counter).await?;
    let valid_date_li = [i32::MIN, i32::MIN + 1, 0, i32::MAX - 1, i32::MAX];
    for (i, &day) in valid_date_li.iter().enumerate() {
      let id = i64::try_from(i)?;
      let flag = i % 2 == 1;
      store.insert(
        &mut writer,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Bool(flag)),
          (ColId::new(3), OwnedDatum::Date(day)),
          (ColId::new(4), OwnedDatum::Text("ok".into())),
        ],
      )?;
    }
    writer.commit().await?;
    let got = scan_once(begin(&cluster, &counter).await?).await?;
    assert_eq!(got.len(), valid_date_li.len());

    // Invalid date wires on a covering INCLUDE column must be rejected.
    let bad_date_li = [
      i64::from(i32::MIN),
      i64::from(i32::MAX),
      i64::from(i32::MIN) - 1,
      i64::from(i32::MAX) + 1,
      i64::MIN + 1,
      i64::MAX - 1,
    ];
    for (i, &bad) in bad_date_li.iter().enumerate() {
      let c = MockKvCluster::new();
      let mut txn = begin(&c, &counter).await?;
      put_raw(&mut txn, i64::try_from(i)? + 100, 0, bad)?;
      assert!(
        matches!(
          scan_once(txn).await,
          Err(anydb_exec::Error::Invalid(
            "covering index date is out of range"
          ))
        ),
        "date wire {bad}"
      );
    }

    // Invalid bool wires on a covering key column must be rejected.
    for (i, &bad) in [-1_i64, 2, i64::MIN, i64::MAX].iter().enumerate() {
      let c = MockKvCluster::new();
      let mut txn = begin(&c, &counter).await?;
      put_raw(&mut txn, i64::try_from(i)? + 200, bad, 0)?;
      assert!(
        matches!(
          scan_once(txn).await,
          Err(anydb_exec::Error::Invalid(
            "covering index scalar integer mismatch"
          ))
        ),
        "bool wire {bad}"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
