//! r11k9 old-row checksum verification before index maintenance.
use std::error;

use anydb_base::{ColId, IndexId, OwnedDatum};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, IndexMeta};
use anydb_index::{Handle, Row};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_type::{KeyspaceId, SqlType};
use anydb_store::{Error, SqlTxnCfg, TableStore, decode_row, encode_row_xmin};
use anydb_tuple::{Error as TupleError, RowCell, RowKeyAad, RowSchema, RowV2};
use hio::MockRuntime;

mod support;

use support::{TestResult, begin, table_meta};

fn int_row(id: i64, value: i64) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Int4(value as i32)),
  ]
}

fn indexed_meta() -> anydb_catalog::TableMeta {
  let mut meta = table_meta();
  meta.column_li[1] = ColumnMeta::new(ColId::new(2), "v", SqlType::Int4);
  meta.index_li.push(IndexMeta::new(
    IndexId::new(7),
    "idx_v",
    FIRST_USER_OID + 20,
    vec![ColId::new(2)],
  ));
  meta
}

fn payload_offset(
  raw: &[u8],
  col_id: ColId,
  schema: Option<&RowSchema>,
  aad: RowKeyAad<'_>,
) -> Result<usize, Box<dyn error::Error>> {
  let row = RowV2::parse_auto(raw, schema, aad)?;
  let id = i64::from(col_id.get());
  let payload = match schema {
    Some(schema) => {
      let slot = schema.slot_of(id).ok_or("missing schema slot")?;
      match row.get_slot(schema, slot)? {
        RowCell::Value(bytes) => bytes,
        _ => return Err("missing row payload for column".into()),
      }
    }
    None => row.get(id)?.ok_or("missing row payload for column")?,
  };
  Ok(payload.as_ptr() as usize - raw.as_ptr() as usize)
}

fn flipped(
  raw: &[u8],
  col_id: ColId,
  old: u8,
  new: u8,
  schema: Option<&RowSchema>,
  aad: RowKeyAad<'_>,
) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let offset = payload_offset(raw, col_id, schema, aad)?;
  let mut out = raw.to_vec();
  if out[offset] != old {
    return Err("unexpected payload byte".into());
  }
  out[offset] = new;
  Ok(out)
}

#[test]
fn r11k9_corrupt_old_row_aborts_indexed_update_and_replays_cleanly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = indexed_meta();
    let index = meta.index_li[0].clone();
    let store = TableStore::new(meta, ColId::new(1))?;
    let handle = Handle::Int(1);

    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    store.insert(&mut writer, &handle, &int_row(1, 2))?;
    writer.commit().await?;

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    let key = store.row_key(&handle);
    let aad = RowKeyAad::new(reader.keyspace_id(), &key);
    let old_raw = reader.get(&key).await?.ok_or("missing inserted row")?;
    let spec = store.prepare_backfill(&index)?;
    let old_entry = spec
      .entry(&Row::from_field_li(int_row(1, 2)), &handle)?
      .ok_or("missing old index entry")?;
    let new_entry = spec
      .entry(&Row::from_field_li(int_row(1, 3)), &handle)?
      .ok_or("missing new index entry")?;

    // Corrupt v from 2 to 3 while leaving the trailer and index intact.
    let corrupt = flipped(&old_raw, ColId::new(2), 2, 3, Some(store.row_schema()), aad)?;
    let projection = [ColId::new(1), ColId::new(2)];
    let err = decode_row(&corrupt, &projection, store.meta(), aad)
      .err()
      .ok_or("direct decode must reject the corrupt payload")?;
    assert!(matches!(
      err,
      Error::Tuple(TupleError::ChecksumMismatch { .. })
    ));
    assert!(matches!(
      store.prepare_row(&corrupt, aad),
      Err(Error::Tuple(TupleError::ChecksumMismatch { .. }))
    ));
    assert!(matches!(
      store.decode(&corrupt, &projection, aad),
      Err(Error::Tuple(TupleError::ChecksumMismatch { .. }))
    ));
    assert!(matches!(
      store.decode_projected(&corrupt, &projection, aad),
      Err(Error::Tuple(TupleError::ChecksumMismatch { .. }))
    ));
    assert!(matches!(
      store.decode_with_xmin(&corrupt, &projection, aad),
      Err(Error::Tuple(TupleError::ChecksumMismatch { .. }))
    ));
    assert!(matches!(
      store.decode_projected_with_xmin(&corrupt, &projection, aad),
      Err(Error::Tuple(TupleError::ChecksumMismatch { .. }))
    ));
    // A sparse projection that never selects v still authenticates the row.
    assert!(matches!(
      store.decode_sparse(&corrupt, &projection, &[0], aad),
      Err(Error::Tuple(TupleError::ChecksumMismatch { .. }))
    ));

    let mut updater = begin(&cluster, SqlTxnCfg::new()).await?;
    let err = store
      .update_with_old(&mut updater, &handle, &int_row(1, 3), Some(&corrupt))
      .await
      .err()
      .ok_or("indexed update must reject the corrupt old row")?;
    assert!(matches!(
      err,
      Error::Tuple(TupleError::ChecksumMismatch { .. })
    ));
    assert!(updater.overlay().is_none_or(|overlay| overlay.is_empty()));
    assert!(updater.usage_pending().is_zero());
    updater.rollback().await?;

    // Main row and index survive the aborted attempt untouched.
    let mut after_fail = begin(&cluster, SqlTxnCfg::new()).await?;
    assert_eq!(
      store.get(&mut after_fail, &handle, &projection).await?,
      Some(int_row(1, 2))
    );
    let entry_li = store
      .scan_index(&mut after_fail, &index, (None, None), 10, false)
      .await?;
    assert_eq!(entry_li.len(), 1);
    assert_eq!(entry_li[0].0, old_entry.key);
    after_fail.rollback().await?;

    // Replaying the same update with an intact old row keeps only index 3.
    let mut replay = begin(&cluster, SqlTxnCfg::new()).await?;
    let raw = replay
      .get(&store.row_key(&handle))
      .await?
      .ok_or("missing row for replay")?;
    let updated = store
      .update_with_old(&mut replay, &handle, &int_row(1, 3), Some(&raw))
      .await?;
    assert!(updated);
    replay.commit().await?;

    let mut after_replay = begin(&cluster, SqlTxnCfg::new()).await?;
    assert_eq!(
      store.get(&mut after_replay, &handle, &projection).await?,
      Some(int_row(1, 3))
    );
    let entry_li = store
      .scan_index(&mut after_replay, &index, (None, None), 10, false)
      .await?;
    assert_eq!(entry_li.len(), 1);
    assert_eq!(entry_li[0].0, new_entry.key);
    assert_ne!(old_entry.key, new_entry.key);
    after_replay.rollback().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r11k9_sparse_projection_dropped_column_and_null_still_verify() -> TestResult {
  let mut meta = table_meta();
  meta.column_li[1] = ColumnMeta::new(ColId::new(2), "v", SqlType::Int4);
  let mut dropped = ColumnMeta::new(ColId::new(3), "gone", SqlType::Int4);
  dropped.dropped = true;
  meta.column_li.push(dropped);
  meta
    .column_li
    .push(ColumnMeta::new(ColId::new(4), "note", SqlType::Text));
  let store = TableStore::new(meta.clone(), ColId::new(1))?;
  let key = store.row_key(&Handle::Int(1));
  let aad = RowKeyAad::new(KeyspaceId::default(), &key);
  assert_eq!(
    store.full_projection(),
    vec![ColId::new(1), ColId::new(2), ColId::new(4)]
  );

  let raw = encode_row_xmin(
    &[
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Int4(2)),
      (ColId::new(3), OwnedDatum::Int4(5)),
      (ColId::new(4), OwnedDatum::Null),
    ],
    7,
    aad,
  )?;
  let live_projection = [ColId::new(1), ColId::new(2), ColId::new(4)];
  let (dense, xmin) = store.decode_projected_with_xmin(&raw, &live_projection, aad)?;
  assert_eq!(xmin, 7);
  assert_eq!(
    dense,
    vec![OwnedDatum::Int8(1), OwnedDatum::Int4(2), OwnedDatum::Null]
  );
  let sparse = store.decode_sparse(&raw, &live_projection, &[0], aad)?;
  assert_eq!(sparse[0], OwnedDatum::Int8(1));
  assert_eq!(sparse[1], OwnedDatum::Null);
  assert_eq!(sparse[2], OwnedDatum::Null);

  // Corruption in a dropped column is still inside checksum coverage.
  let dropped_corrupt = flipped(&raw, ColId::new(3), 5, 6, None, aad)?;
  assert!(matches!(
    store.decode(&dropped_corrupt, &[ColId::new(1)], aad),
    Err(Error::Tuple(TupleError::ChecksumMismatch { .. }))
  ));

  // Sparse projection and empty projection also authenticate the full row.
  let value_corrupt = flipped(&raw, ColId::new(2), 2, 3, None, aad)?;
  assert!(matches!(
    store.decode_sparse(&value_corrupt, &live_projection, &[0], aad),
    Err(Error::Tuple(TupleError::ChecksumMismatch { .. }))
  ));
  assert!(matches!(
    store.decode_projected(&value_corrupt, &[], aad),
    Err(Error::Tuple(TupleError::ChecksumMismatch { .. }))
  ));
  assert!(matches!(
    decode_row(&value_corrupt, &[ColId::new(1)], &meta, aad),
    Err(Error::Tuple(TupleError::ChecksumMismatch { .. }))
  ));
  Ok(())
}
