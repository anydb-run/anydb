//! r13p4: bounded multi-range prefix continuation scans keep the overlay,
//! byte budget and effective SSI intervals correct across pages and topology
//! changes.

use anydb_base::{ColId, OwnedDatum, next_key};
use anydb_index::Handle;
use anydb_kv_mock::MockCluster;
use anydb_store::{
  IsolationLevel, SqlTxnCfg, TableStore, ssi_range_bounds,
};
use hio::MockRuntime;

mod support;

use support::{TestResult, begin, table_meta};

const PHYS_TABLE: i64 = 1024;

fn row(id: i64, name: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

fn id_of(row: &[OwnedDatum]) -> i64 {
  match row.first() {
    Some(OwnedDatum::Int8(id)) => *id,
    _ => panic!("projected row is missing its int8 id"),
  }
}

fn name_of(row: &[OwnedDatum]) -> &str {
  match row.get(1) {
    Some(OwnedDatum::Text(name)) => name.as_str(),
    _ => panic!("projected row is missing its text name"),
  }
}

#[test]
fn multi_page_scan_keeps_overlay_and_respects_byte_budget() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta(None);
    let store = TableStore::new(meta, ColId::new(1))?;
    let projection = [ColId::new(1), ColId::new(2)];
    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    for id in 1..=20_i64 {
      store.insert(&mut writer, &Handle::Int(id), &row(id, &format!("n{id}")))?;
    }
    writer.commit().await?;

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    store
      .update(&mut reader, &Handle::Int(5), &row(5, "overlay"))
      .await?;
    assert!(store.delete(&mut reader, &Handle::Int(10)).await?);
    store.insert(&mut reader, &Handle::Int(25), &row(25, "new"))?;

    let low = Handle::Int(1).encode_handle();
    let high = Handle::Int(30).encode_handle();
    let mut expected: Vec<i64> = (1..=20).filter(|&id| id != 10).collect();
    expected.push(25);

    for byte_max in [0usize, 1] {
      let mut cursor = low.clone();
      let mut rows = Vec::new();
      let mut page_cnt = 0usize;
      loop {
        let page_li = store
          .scan_projected_row_range_page_li(
            &mut reader,
            &[(Some(cursor.as_slice()), Some(high.as_slice()))],
            16,
            byte_max,
            &projection,
          )
          .await?;
        let (page, next) = page_li
          .into_iter()
          .next()
          .ok_or("page list must align with the requested range")?;
        if byte_max != 0 {
          assert_eq!(page.len(), 1, "byte budget must stop after one row");
        }
        page_cnt += 1;
        rows.extend(page);
        match next {
          Some(next) => {
            assert!(next > cursor);
            cursor = next;
          }
          None => break,
        }
      }
      let ids: Vec<i64> = rows.iter().map(|item| id_of(item)).collect();
      assert_eq!(ids, expected);
      assert!(page_cnt > 1, "multi-row range must span several pages");
      let updated = rows
        .iter()
        .find(|item| id_of(item) == 5)
        .ok_or("updated row missing")?;
      assert_eq!(name_of(updated), "overlay");
    }
    reader.rollback().await?;
    Ok(())
  })
}

#[test]
fn multi_page_scan_tracks_actual_ssi_interval_across_region_split() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta(None);
    let store = TableStore::new(meta, ColId::new(1))?;
    let projection = [ColId::new(1), ColId::new(2)];
    let cfg = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::Serializable);
    let mut writer = begin(&cluster, cfg.clone()).await?;
    for id in 1..=10_i64 {
      store.insert(&mut writer, &Handle::Int(id), &row(id, &format!("n{id}")))?;
    }
    writer.commit().await?;

    let mut reader = begin(&cluster, cfg).await?;
    let low = Handle::Int(1).encode_handle();
    let high = Handle::Int(11).encode_handle();
    let page_li = store
      .scan_projected_row_range_page_li(
        &mut reader,
        &[(Some(low.as_slice()), Some(high.as_slice()))],
        3,
        0,
        &projection,
      )
      .await?;
    let (page_li, next) = page_li
      .into_iter()
      .next()
      .ok_or("page list must align with the requested range")?;
    assert_eq!(page_li.len(), 3);
    let first_page_end = next.ok_or("the first page must continue")?;
    assert_eq!(
      reader.range_epoch_li(),
      &[ssi_range_bounds(
        PHYS_TABLE,
        None,
        &store.row_key(&Handle::Int(1)),
        &next_key(&store.row_key(&Handle::Int(3))),
      )]
    );
    assert!(
      cluster
        .split_region(&store.row_key(&Handle::Int(6)))
        .is_some()
    );

    let mut ids: Vec<i64> = page_li.iter().map(|item| id_of(item)).collect();
    let mut cursor = first_page_end;
    loop {
      let page_li = store
        .scan_projected_row_range_page_li(
          &mut reader,
          &[(Some(cursor.as_slice()), Some(high.as_slice()))],
          3,
          0,
          &projection,
        )
        .await?;
      let (page, next) = page_li
        .into_iter()
        .next()
        .ok_or("page list must align with the requested range")?;
      ids.extend(page.iter().map(|item| id_of(item)));
      match next {
        Some(next) => {
          assert!(next > cursor);
          cursor = next;
        }
        None => break,
      }
    }
    assert_eq!(ids, (1..=10).collect::<Vec<_>>());
    assert_eq!(
      reader.range_epoch_li(),
      &[ssi_range_bounds(
        PHYS_TABLE,
        None,
        &store.row_key(&Handle::Int(1)),
        &store.row_key(&Handle::Int(11)),
      )]
    );
    reader.rollback().await?;
    Ok(())
  })
}
