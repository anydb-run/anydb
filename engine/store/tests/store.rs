//! Row v2, Mode A scoping, SAVEPOINT, locking, SSI and pipelined DML tests.

use std::{
  error, slice,
  time::{Duration, Instant},
};

use anydb_base::{
  ColId, DatabaseId, IndexId, LockStrength, LockWait, OwnedDatum, RoleId, SchemaId, ScopeId,
  SqlType, TableId, TenantId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, IndexMeta, ReplicaIdentity, TableMeta, obj_key};
use anydb_index::{Handle, Maintainer, Row};
use anydb_kv::{CdcPollReq, CdcSource, MockCluster, ReadMode, TiKvTxn, TxnCfg, TxnMode};
use anydb_store::{
  Error, IsolationLevel, SqlTxn, SqlTxnCfg, TableStore, TxnDdlPolicy, TxnStateTag, decode_row,
  decode_row_projected, encode_row, parse_prepared_row,
};
use anydb_tuple::{
  Error as TupleError, RowChecksumSpec, RowColumn, RowV2, encode_row as encode_row_v2,
  encode_row_with_checksum_stream,
};
use crc32fast::Hasher;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn table_meta(scope: Option<u64>) -> TableMeta {
  TableMeta {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1024,
    scope_id: scope.map(ScopeId::new),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
    ],
    constraint_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn indexed_meta() -> TableMeta {
  let mut meta = table_meta(None);
  meta.index_li.push(IndexMeta::new(
    IndexId::new(7),
    "idx",
    FIRST_USER_OID + 20,
    vec![ColId::new(2)],
  ));
  meta
}

fn row_a() -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Text("alpha".into())),
  ]
}

async fn begin(cluster: &MockCluster, cfg: SqlTxnCfg) -> Result<SqlTxn, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  Ok(SqlTxn::begin_mock(cluster.clone(), codec, cfg).await?)
}

#[test]
fn row_v2_roundtrip_default_backfill_and_checksum() -> TestResult {
  let mut meta = table_meta(None);
  let mut big = ColumnMeta::new(ColId::new(300), "big", SqlType::Int4);
  big.default_val = Some(OwnedDatum::Int4(7));
  meta.column_li.push(big);
  let raw = encode_row(&[
    (ColId::new(1), OwnedDatum::Int8(9)),
    (ColId::new(2), OwnedDatum::Text("beta".into())),
    (ColId::new(300), OwnedDatum::Int4(11)),
  ])?;
  assert_eq!(raw[1] & 0x01, 1);
  let value_li = decode_row(
    &raw,
    &[ColId::new(1), ColId::new(2), ColId::new(300)],
    &meta,
  )?;
  assert_eq!(value_li[0].1, OwnedDatum::Int8(9));
  assert_eq!(value_li[1].1, OwnedDatum::Text("beta".into()));
  assert_eq!(value_li[2].1, OwnedDatum::Int4(11));

  // A historical row that predates column 300 is filled from the catalog
  // default without rewriting the payload.
  let old_raw = encode_row(&row_a())?;
  let backfilled = decode_row(&old_raw, &[ColId::new(300)], &meta)?;
  assert_eq!(backfilled[0].1, OwnedDatum::Int4(7));
  assert_eq!(backfilled[0].0, ColId::new(300));

  let mut corrupt = old_raw;
  let last = corrupt.len() - 6;
  corrupt[last] ^= 0xFF;
  let err = decode_row(&corrupt, &[ColId::new(1)], &meta).err();
  assert!(err.is_some());
  Ok(())
}

#[test]
fn row_v2_payloads_are_tagless_and_checksum_matches_tikv() -> TestResult {
  // A signed integer uses its minimal little-endian width; a v1 datum tag or
  // varint here would make TiKV decode 42 as 21512.
  let row = encode_row(&[
    (ColId::new(1), OwnedDatum::Int8(42)),
    (ColId::new(2), OwnedDatum::Text("hi".into())),
    (ColId::new(3), OwnedDatum::Vector(vec![1.5, -2.0])),
  ])?;
  let parsed = RowV2::parse(&row)?;
  assert_eq!(parsed.get(1)?, Some([42_u8].as_slice()));
  assert_eq!(parsed.get(2)?, Some(b"hi".as_slice()));
  let vector_raw = parsed.get(3)?.ok_or("missing vector")?;
  let mut expected_vector = 2_u32.to_le_bytes().to_vec();
  expected_vector.extend_from_slice(&1.5_f32.to_le_bytes());
  expected_vector.extend_from_slice(&(-2.0_f32).to_le_bytes());
  assert_eq!(vector_raw, expected_vector.as_slice());

  // Canonical checksum bytes: i64_le/u64_le for integers, u32_le(len) || raw
  // for variable-length values, matching TiKV's `encode_for_checksum`.
  let mut hasher = Hasher::new();
  hasher.update(&42_u64.to_le_bytes());
  hasher.update(&2_u32.to_le_bytes());
  hasher.update(b"hi");
  hasher.update(&u32::try_from(expected_vector.len())?.to_le_bytes());
  hasher.update(&expected_vector);
  let trailer = &row[row.len() - 5..];
  assert_eq!(
    u32::from_le_bytes([trailer[1], trailer[2], trailer[3], trailer[4]]),
    hasher.finalize()
  );
  Ok(())
}

#[test]
fn partial_projection_hashes_raw_slices_without_decoding_other_columns() -> TestResult {
  let mut meta = table_meta(None);
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
    ColumnMeta::new(ColId::new(2), "bad", SqlType::Text),
    ColumnMeta::new(ColId::new(3), "big", SqlType::Text),
    ColumnMeta::new(ColId::new(4), "emb", SqlType::Vector),
  ];
  let id_raw = [42_u8];
  // Invalid UTF-8: decoding column 2 must fail, but a projection that does not
  // ask for it must never touch the payload.
  let bad_raw = [0xFF_u8, 0xFE];
  let big_raw = vec![b'x'; 64 * 1024];
  let mut vector_raw = 2_u32.to_le_bytes().to_vec();
  vector_raw.extend_from_slice(&1.5_f32.to_le_bytes());
  vector_raw.extend_from_slice(&(-2.0_f32).to_le_bytes());
  let col_li = [
    RowColumn::new(1, Some(id_raw.as_slice())),
    RowColumn::new(2, Some(bad_raw.as_slice())),
    RowColumn::new(3, Some(big_raw.as_slice())),
    RowColumn::new(4, Some(vector_raw.as_slice())),
  ];
  let raw =
    encode_row_with_checksum_stream(&col_li, RowChecksumSpec::new(0, None), |id, value, sink| {
      if id == 1 {
        sink.update(&42_u64.to_le_bytes());
      } else {
        let len = u32::try_from(value.len()).map_err(|_| TupleError::InvalidLength {
          kind: "test column",
          actual: value.len(),
        })?;
        sink.update(&len.to_le_bytes());
        sink.update(value);
      }
      Ok(())
    })?;
  let projected = decode_row(&raw, &[ColId::new(1)], &meta)?;
  assert_eq!(projected, vec![(ColId::new(1), OwnedDatum::Int8(42))]);
  // Asking for the invalid text column still reports the corrupt payload.
  assert!(decode_row(&raw, &[ColId::new(2)], &meta).is_err());
  let vector = decode_row(&raw, &[ColId::new(4)], &meta)?;
  assert_eq!(
    vector,
    vec![(ColId::new(4), OwnedDatum::Vector(vec![1.5_f32, -2.0_f32]))]
  );
  Ok(())
}

#[test]
fn row_v2_decode_reads_the_tagless_layout() -> TestResult {
  let mut meta = table_meta(None);
  meta
    .column_li
    .push(ColumnMeta::new(ColId::new(3), "emb", SqlType::Vector));
  let raw = encode_row(&[
    (ColId::new(1), OwnedDatum::Int8(-7)),
    (ColId::new(2), OwnedDatum::Text("payload".into())),
    (ColId::new(3), OwnedDatum::Vector(vec![0.5, 4.0, -1.0])),
  ])?;
  let value_li = decode_row(&raw, &[ColId::new(1), ColId::new(2), ColId::new(3)], &meta)?;
  assert_eq!(value_li[0].1, OwnedDatum::Int8(-7));
  assert_eq!(value_li[1].1, OwnedDatum::Text("payload".into()));
  assert_eq!(value_li[2].1, OwnedDatum::Vector(vec![0.5, 4.0, -1.0]));
  Ok(())
}

#[test]
fn float_v2_payload_requires_eight_byte_width() -> TestResult {
  let mut meta = table_meta(None);
  meta.column_li = vec![ColumnMeta::new(ColId::new(1), "score", SqlType::Float8)];
  let raw = encode_row_v2(&[RowColumn::new(1, Some(&[0_u8; 9]))])?;
  assert!(decode_row(&raw, &[ColId::new(1)], &meta).is_err());
  Ok(())
}

#[test]
fn batch_get_layers_overlay_and_catalog_defaults() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut meta = table_meta(None);
    let mut extra = ColumnMeta::new(ColId::new(3), "qty", SqlType::Int4);
    extra.default_val = Some(OwnedDatum::Int4(7));
    meta.column_li.push(extra);
    let store = TableStore::new(meta, ColId::new(1))?;
    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    for id in 1..=3_i64 {
      let raw = vec![
        (ColId::new(1), OwnedDatum::Int8(id)),
        (ColId::new(2), OwnedDatum::Text(format!("row-{id}").into())),
      ];
      store.put_row(&mut writer, &Handle::Int(id), &raw)?;
    }
    writer.commit().await?;

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    // Handle 2 is rewritten in the local overlay; handles 1 and 3 come from
    // the snapshot, and handle 4 does not exist.
    store.put_row(
      &mut reader,
      &Handle::Int(2),
      &[
        (ColId::new(1), OwnedDatum::Int8(2)),
        (ColId::new(2), OwnedDatum::Text("overlay".into())),
      ],
    )?;
    let projection = [ColId::new(1), ColId::new(2), ColId::new(3)];
    let row_li = store
      .batch_get(
        &mut reader,
        &[
          Handle::Int(1),
          Handle::Int(2),
          Handle::Int(3),
          Handle::Int(4),
        ],
        &projection,
      )
      .await?;
    assert_eq!(row_li.len(), 4);
    let first = row_li[0].as_ref().ok_or("missing row 1")?;
    assert_eq!(first[1].1, OwnedDatum::Text("row-1".into()));
    assert_eq!(first[2].1, OwnedDatum::Int4(7));
    let second = row_li[1].as_ref().ok_or("missing row 2")?;
    assert_eq!(second[1].1, OwnedDatum::Text("overlay".into()));
    assert_eq!(second[2].1, OwnedDatum::Int4(7));
    let third = row_li[2].as_ref().ok_or("missing row 3")?;
    assert_eq!(third[1].1, OwnedDatum::Text("row-3".into()));
    assert!(row_li[3].is_none());
    reader.rollback().await?;
    Ok(())
  })
}

#[test]
fn single_handle_batch_get_matches_point_get_and_overlay() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_a())?;
    writer.commit().await?;

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    let projection = [ColId::new(1), ColId::new(2)];
    let handle = Handle::Int(1);
    let absent = Handle::Int(9);
    let single = slice::from_ref(&handle);
    let point = store.get(&mut reader, &handle, &projection).await?;
    let batch = store.batch_get(&mut reader, single, &projection).await?;
    assert_eq!(batch, vec![point.clone()]);
    let projected = store
      .batch_get_projected_row_li(&mut reader, single, &projection)
      .await?;
    let expected = point.as_ref().map(|value_li| {
      value_li
        .iter()
        .map(|(_, value)| value.clone())
        .collect::<Vec<_>>()
    });
    assert_eq!(projected, vec![expected]);

    let missing = store
      .batch_get(&mut reader, slice::from_ref(&absent), &projection)
      .await?;
    assert_eq!(missing, vec![None]);

    store
      .update(
        &mut reader,
        &handle,
        &[
          (ColId::new(1), OwnedDatum::Int8(1)),
          (ColId::new(2), OwnedDatum::Text("beta".into())),
        ],
      )
      .await?;
    let overlay = store.batch_get(&mut reader, single, &projection).await?;
    let row = overlay[0].as_ref().ok_or("missing overlaid row")?;
    assert_eq!(row[1].1, OwnedDatum::Text("beta".into()));
    reader.rollback().await?;
    Ok(())
  })
}

#[test]
fn mode_a_scope_isolates_row_and_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store_one = TableStore::new(table_meta(Some(1)), ColId::new(1))?;
    let store_two = TableStore::new(table_meta(Some(2)), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    store_one.insert(&mut txn, &Handle::Int(1), &row_a())?;
    txn.commit().await?;

    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let projection = [ColId::new(1), ColId::new(2)];
    let own = store_one
      .get(&mut txn, &Handle::Int(1), &projection)
      .await?;
    assert!(own.is_some());
    let foreign = store_two
      .get(&mut txn, &Handle::Int(1), &projection)
      .await?;
    assert!(foreign.is_none());
    let own_li = store_one
      .scan(&mut txn, None, None, 100, &projection)
      .await?;
    assert_eq!(own_li.len(), 1);
    let foreign_li = store_two
      .scan(&mut txn, None, None, 100, &projection)
      .await?;
    assert!(foreign_li.is_empty());
    txn.rollback().await?;

    let codec = cluster.codec("anydb")?;
    let physical = codec.pack_key(&store_one.row_key(&Handle::Int(1)));
    let scope_datum = anydb_tuple::encode_scope_datum(1);
    assert!(
      physical
        .windows(scope_datum.len())
        .any(|window| window == scope_datum)
    );
    assert!(cluster.get_value(&physical, u64::MAX).is_some());
    Ok(())
  })
}

#[test]
fn savepoint_rolls_back_only_new_lock_and_write() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    txn
      .lock_key_li(&[b"row-a".to_vec()], LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(txn.first_locked_depth(b"row-a"), Some(0));
    txn.savepoint("s1")?;
    txn
      .lock_key_li(&[b"row-b".to_vec()], LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(txn.first_locked_depth(b"row-b"), Some(1));
    txn.put(b"row-a", b"a-new")?;
    txn.put(b"row-b", b"b-new")?;
    txn.notify(b"payload".to_vec())?;
    let start_ts = txn.start_ts();
    assert_eq!(
      cluster.lock_owner(&codec.pack_key(b"row-b")),
      Some(start_ts)
    );

    let report = txn.rollback_to_savepoint("s1").await?;
    assert_eq!(report.released_lock_n, 1);
    assert_eq!(report.removed_write_n, 2);
    assert_eq!(report.removed_notice_n, 1);
    assert_eq!(txn.state_tag(), TxnStateTag::Active);
    assert_eq!(txn.first_locked_depth(b"row-a"), Some(0));
    assert_eq!(txn.first_locked_depth(b"row-b"), None);
    assert_eq!(
      cluster.lock_owner(&codec.pack_key(b"row-a")),
      Some(start_ts)
    );
    assert_eq!(cluster.lock_owner(&codec.pack_key(b"row-b")), None);
    assert!(txn.notice_li().is_empty());
    assert!(txn.overlay().is_empty());
    txn.rollback().await?;
    assert_eq!(cluster.lock_cnt(), 0);
    Ok(())
  })
}

#[test]
fn release_savepoint_merges_lock_into_parent_depth() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    txn.savepoint("s1")?;
    txn
      .lock_key_li(&[b"row-c".to_vec()], LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(txn.first_locked_depth(b"row-c"), Some(1));
    txn.release_savepoint("s1")?;
    assert_eq!(txn.depth(), 0);
    assert_eq!(txn.first_locked_depth(b"row-c"), Some(0));
    txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn failed_state_rejects_everything_but_rollback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    txn.savepoint("s1")?;
    txn.put(b"k", b"v")?;
    txn.mark_failed();
    assert_eq!(txn.state_tag(), TxnStateTag::Failed);
    assert_eq!(txn.state_tag().as_char(), 'E');
    let err = txn.get(b"k").await.err().ok_or("expected failure")?;
    assert_eq!(err.sqlstate(), "25P02");
    let err = txn.put(b"k", b"v2").err().ok_or("expected failure")?;
    assert_eq!(err.sqlstate(), "25P02");
    txn.rollback_to_savepoint("s1").await?;
    assert_eq!(txn.state_tag(), TxnStateTag::Active);
    txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn nowait_skip_locked_and_for_share_upgrade() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut holder = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    holder
      .lock_key_li(&[b"row-1".to_vec()], LockStrength::Update, LockWait::Block)
      .await?;

    let mut waiter = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let err = waiter
      .lock_key_li(&[b"row-1".to_vec()], LockStrength::Update, LockWait::NoWait)
      .await
      .err()
      .ok_or("expected a lock error")?;
    assert_eq!(err.sqlstate(), "55P03");
    waiter.rollback().await?;

    let mut skipper = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let acquired = skipper
      .lock_key_li(
        &[b"row-1".to_vec(), b"row-2".to_vec()],
        LockStrength::Update,
        LockWait::SkipLocked,
      )
      .await?;
    assert_eq!(acquired, vec![b"row-2".to_vec()]);
    assert_eq!(skipper.first_locked_depth(b"row-1"), None);
    assert_eq!(skipper.first_locked_depth(b"row-2"), Some(0));
    // The skipped first key must not stay as the transaction primary.
    let lock_li = cluster.txn_lock_li(skipper.start_ts());
    assert_eq!(lock_li.len(), 1);
    assert_eq!(lock_li[0].key, codec.pack_key(b"row-2"));
    assert_eq!(lock_li[0].primary, codec.pack_key(b"row-2"));

    let mut sharer = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let acquired = sharer
      .lock_key_li(&[b"row-3".to_vec()], LockStrength::Share, LockWait::Block)
      .await?;
    assert_eq!(acquired, vec![b"row-3".to_vec()]);
    assert_eq!(sharer.first_locked_depth(b"row-3"), Some(0));
    sharer.rollback().await?;
    skipper.rollback().await?;
    holder.rollback().await?;
    Ok(())
  })
}

#[test]
fn for_share_locks_coexist_and_exclude_for_update() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut left = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let mut right = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    left
      .lock_key_li(&[b"share-1".to_vec()], LockStrength::Share, LockWait::Block)
      .await?;
    right
      .lock_key_li(
        &[b"share-1".to_vec()],
        LockStrength::KeyShare,
        LockWait::Block,
      )
      .await?;
    // TiKV 9 shared locks coexist, so both holders own the key.
    assert_eq!(cluster.lock_cnt(), 2);

    let mut writer = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let err = writer
      .lock_key_li(
        &[b"share-1".to_vec()],
        LockStrength::Update,
        LockWait::NoWait,
      )
      .await
      .err()
      .ok_or("FOR UPDATE must conflict with shared holders")?;
    assert_eq!(err.sqlstate(), "55P03");

    left.rollback().await?;
    right.rollback().await?;
    // Once every shared holder is gone, the exclusive lock succeeds.
    let mut writer = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    writer
      .lock_key_li(
        &[b"share-1".to_vec()],
        LockStrength::NoKeyUpdate,
        LockWait::NoWait,
      )
      .await?;
    writer.rollback().await?;
    Ok(())
  })
}

#[test]
fn point_write_skew_passes_rr_and_fails_serializable() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let rr = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::RepeatableRead);
    let mut left = begin(&cluster, rr.clone()).await?;
    let mut right = begin(&cluster, rr.clone()).await?;
    left.get(b"row-1").await?;
    left.get(b"row-2").await?;
    right.get(b"row-1").await?;
    right.get(b"row-2").await?;
    left.put(b"row-2", b"left")?;
    right.put(b"row-1", b"right")?;
    left.commit().await?;
    right.commit().await?;

    let cluster = MockCluster::new();
    let serial = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::Serializable);
    let mut left = begin(&cluster, serial.clone()).await?;
    let mut right = begin(&cluster, serial.clone()).await?;
    left.get(b"row-1").await?;
    left.get(b"row-2").await?;
    right.get(b"row-1").await?;
    right.get(b"row-2").await?;
    left.put(b"row-2", b"left")?;
    right.put(b"row-1", b"right")?;
    left.commit().await?;
    let err = right.commit().await.err().ok_or("expected write skew")?;
    assert_eq!(err.sqlstate(), "40001");
    assert!(matches!(err, Error::Serialization(_)));
    Ok(())
  })
}

#[test]
fn predicate_epoch_rejects_serializable_range_write_skew() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for isolation in [IsolationLevel::RepeatableRead, IsolationLevel::Serializable] {
      let cluster = MockCluster::new();
      let store = TableStore::new(table_meta(None), ColId::new(1))?;
      let cfg = SqlTxnCfg::new().optimistic().with_isolation(isolation);
      let projection = [ColId::new(1)];
      let mut left = begin(&cluster, cfg.clone()).await?;
      let mut right = begin(&cluster, cfg.clone()).await?;
      store.scan(&mut left, None, None, 100, &projection).await?;
      store.scan(&mut right, None, None, 100, &projection).await?;
      store.insert(&mut left, &Handle::Int(1), &row_a())?;
      store.insert(
        &mut right,
        &Handle::Int(2),
        &[
          (ColId::new(1), OwnedDatum::Int8(2)),
          (ColId::new(2), OwnedDatum::Text("beta".into())),
        ],
      )?;
      left.commit().await?;
      let outcome = right.commit().await;
      if isolation.is_serializable() {
        let err = outcome.err().ok_or("expected predicate conflict")?;
        assert_eq!(err.sqlstate(), "40001");
      } else {
        outcome?;
      }
    }
    Ok(())
  })
}

#[test]
fn txn_source_marks_replication_and_pipelined_flush_blocks_savepoint() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = SqlTxnCfg::new().optimistic().with_txn_source(0x101);
    assert_eq!(cfg.kv.txn_source, 1);
    let mut txn = begin(&cluster, cfg.clone()).await?;
    txn.put(b"repl", b"value")?;
    txn.commit().await?;
    let codec = cluster.codec("anydb")?;
    let (start, end) = codec.mce_bound();
    let filtered = cluster
      .poll_commit(CdcPollReq {
        observed_start: start.clone(),
        observed_end: end.clone(),
        checkpoint_ts: 0,
        filter_loop: true,
        extra_op_old_value: false,
      })
      .await?;
    assert!(filtered.row_li.is_empty());
    let unfiltered = cluster
      .poll_commit(CdcPollReq {
        observed_start: start,
        observed_end: end,
        checkpoint_ts: 0,
        filter_loop: false,
        extra_op_old_value: false,
      })
      .await?;
    assert!(unfiltered.row_li.iter().any(|row| row.txn_source == 1));

    let cluster = MockCluster::new();
    let mut bulk = begin(&cluster, SqlTxnCfg::new().optimistic()).await?;
    for index in 0..5_u8 {
      bulk.put(&[b'k', index], &[index])?;
    }
    assert_eq!(bulk.flush_chunk().await?, 5);
    assert!(bulk.is_flushed());
    bulk.savepoint("late")?;
    let err = bulk
      .rollback_to_savepoint("late")
      .await
      .err()
      .ok_or("expected")?;
    assert_eq!(err.sqlstate(), "0A000");
    assert_eq!(bulk.state_tag(), TxnStateTag::Failed);
    bulk.rollback().await?;

    let mut committed = begin(&cluster, SqlTxnCfg::new().optimistic()).await?;
    for index in 0..3_u8 {
      committed.put(&[b'c', index], &[index])?;
    }
    assert_eq!(committed.flush_chunk().await?, 3);
    committed.commit().await?;

    let cfg = SqlTxnCfg::new().pessimistic();
    let mut locked = begin(&cluster, cfg.clone()).await?;
    locked
      .lock_key_li(&[b"k0".to_vec()], LockStrength::Update, LockWait::Block)
      .await?;
    locked.put(b"k1", b"x")?;
    let err = locked.flush_chunk().await.err().ok_or("expected")?;
    assert_eq!(err.sqlstate(), "0A000");
    locked.rollback().await?;
    Ok(())
  })
}

#[test]
fn timeout_budget_maps_every_sqlstate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let past = Instant::now() - Duration::from_millis(5);
    let case_li = [
      (TimeoutBudget::new(Some(past), None, None), "57014"),
      (TimeoutBudget::new(None, None, Some(past)), "55P03"),
      (TimeoutBudget::new(None, Some(past), None), "25P04"),
    ];
    for (budget, code) in case_li {
      let cfg = SqlTxnCfg::new().with_budget(budget);
      let mut txn = begin(&cluster, cfg.clone()).await?;
      let err = txn.get(b"k").await.err().ok_or("expected timeout")?;
      assert_eq!(err.sqlstate(), code);
    }
    let cfg = SqlTxnCfg::new().with_idle_deadline(Some(past));
    let mut txn = begin(&cluster, cfg.clone()).await?;
    let err = txn.get(b"k").await.err().ok_or("expected idle timeout")?;
    assert_eq!(err.sqlstate(), "25P03");
    // A zero-copy default config leaves TSO-driven transactions untouched.
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    txn.put(b"k", b"v")?;
    txn.commit().await?;
    Ok(())
  })
}

#[test]
fn row_default_is_not_written_at_insert_time() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut meta = table_meta(None);
    let mut column = ColumnMeta::new(ColId::new(3), "qty", SqlType::Int4);
    column.default_val = Some(OwnedDatum::Int4(42));
    meta.column_li.push(column);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    // Historical row written before column 3 existed.
    store.put_row(&mut txn, &Handle::Int(1), &row_a())?;
    txn.commit().await?;
    let key = store.row_key(&Handle::Int(1));
    let codec = cluster.codec("anydb")?;
    let raw = cluster
      .get_value(&codec.pack_key(&key), u64::MAX)
      .ok_or("missing row")?;
    let parsed = RowV2::parse(&raw)?;
    assert!(parsed.get(3)?.is_none());

    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let value_li = store
      .get(&mut txn, &Handle::Int(1), &[ColId::new(3)])
      .await?
      .ok_or("missing row")?;
    assert_eq!(value_li[0].1, OwnedDatum::Int4(42));
    // The metadata default is the only source of the value.
    assert_eq!(
      meta
        .column(ColId::new(3))
        .and_then(|col| col.default_val.clone()),
      Some(OwnedDatum::Int4(42))
    );
    txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn catalog_meta_key_roundtrips_through_encoded_descriptor() -> TestResult {
  let meta = table_meta(Some(5));
  let raw = meta.encode(7)?;
  let decoded = TableMeta::decode(&raw)?;
  assert_eq!(decoded.scope_id, meta.scope_id);
  assert_eq!(decoded.table_version, meta.table_version);
  assert!(obj_key(1, 2, 3, 4).starts_with(b"t"));
  Ok(())
}

#[test]
fn scan_reaches_limit_past_overlay_delete() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    for index in 1..=5_u8 {
      writer.put(&[b'r', b'0' + index], &[index])?;
    }
    writer.commit().await?;

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    reader.delete(b"r1")?;
    reader.delete(b"r2")?;
    let pair_li = reader.scan(b"r", b"s", 3).await?;
    assert_eq!(pair_li.len(), 3);
    let key_li: Vec<Vec<u8>> = pair_li.into_iter().map(|(key, _)| key).collect();
    assert_eq!(
      key_li,
      vec![vec![b'r', b'3'], vec![b'r', b'4'], vec![b'r', b'5']]
    );
    reader.rollback().await?;
    Ok(())
  })
}

#[test]
fn scan_index_serializable_rejects_predicate_write_skew() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = indexed_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let serial = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::Serializable);
    let mut reader = begin(&cluster, serial.clone()).await?;
    let scanned = store
      .scan_index(&mut reader, &meta.index_li[0], (None, None), 100, false)
      .await?;
    assert!(scanned.is_empty());

    let mut writer = begin(&cluster, serial.clone()).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_a())?;
    writer.commit().await?;
    let err = reader
      .commit()
      .await
      .err()
      .ok_or("expected predicate conflict")?;
    assert_eq!(err.sqlstate(), "40001");
    Ok(())
  })
}

#[test]
fn row_v2_round_trip_extension_types_and_arrays() {
  use anydb_base::SqlArray;

  let spec_li = [
    (1, "pk", SqlType::Int8, None),
    (2, "c_i8", SqlType::Int1, None),
    (3, "c_u8", SqlType::Uint1, None),
    (4, "c_u16", SqlType::Uint2, None),
    (5, "c_u32", SqlType::Uint4, None),
    (6, "c_u64", SqlType::Uint8, None),
    (7, "c_i128", SqlType::Int128, None),
    (8, "c_u128", SqlType::Uint128, None),
    (9, "c_vec", SqlType::Vector, None),
    (10, "c_i8a", SqlType::AnyArray, Some(SqlType::Int1)),
    (11, "c_u64a", SqlType::AnyArray, Some(SqlType::Uint8)),
    (12, "c_i128a", SqlType::AnyArray, Some(SqlType::Int128)),
    (13, "c_u128a", SqlType::AnyArray, Some(SqlType::Uint128)),
    (14, "c_veca", SqlType::AnyArray, Some(SqlType::Vector)),
  ];
  let mut col_li = Vec::with_capacity(spec_li.len());
  for (id, name, ty, elem) in spec_li {
    let mut col = ColumnMeta::new(ColId::new(id), name, ty);
    if let Some(elem_ty) = elem {
      col = col.with_elem_type(elem_ty);
    }
    col_li.push(col);
  }
  let mut meta = table_meta(None);
  meta.name = "ext_all".into();
  meta.column_li = col_li;

  let i8_arr = SqlArray::from_owned_slice(
    SqlType::Int1,
    &[OwnedDatum::Int1(i8::MIN), OwnedDatum::Null],
  )
  .unwrap();
  let u64_arr = SqlArray::from_owned_slice(SqlType::Uint8, &[OwnedDatum::Uint8(u64::MAX)]).unwrap();
  let i128_arr =
    SqlArray::from_owned_slice(SqlType::Int128, &[OwnedDatum::Int128(i128::MIN)]).unwrap();
  let u128_arr =
    SqlArray::from_owned_slice(SqlType::Uint128, &[OwnedDatum::Uint128(u128::MAX)]).unwrap();
  let vec_arr =
    SqlArray::from_owned_slice(SqlType::Vector, &[OwnedDatum::Vector(vec![1.5, -2.5])]).unwrap();

  let row_val_li = vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Int1(i8::MIN)),
    (ColId::new(3), OwnedDatum::Uint1(u8::MAX)),
    (ColId::new(4), OwnedDatum::Uint2(u16::MAX)),
    (ColId::new(5), OwnedDatum::Uint4(u32::MAX)),
    (ColId::new(6), OwnedDatum::Uint8(u64::MAX)),
    (ColId::new(7), OwnedDatum::Int128(i128::MIN)),
    (ColId::new(8), OwnedDatum::Uint128(u128::MAX)),
    (ColId::new(9), OwnedDatum::Vector(vec![0.25, -0.5, 1.25])),
    (ColId::new(10), OwnedDatum::Array(i8_arr)),
    (ColId::new(11), OwnedDatum::Array(u64_arr)),
    (ColId::new(12), OwnedDatum::Array(i128_arr)),
    (ColId::new(13), OwnedDatum::Array(u128_arr)),
    (ColId::new(14), OwnedDatum::Array(vec_arr)),
  ];
  let encoded = encode_row(&row_val_li).unwrap();
  let proj: Vec<ColId> = spec_li.iter().map(|(id, ..)| ColId::new(*id)).collect();
  let decoded = decode_row(&encoded, &proj, &meta).unwrap();
  assert_eq!(decoded, row_val_li);
}

#[test]
fn lock_and_fetch_and_rc_check_ts_mode() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let keyspace = cluster.codec("anydb")?;

    let mut writer = TiKvTxn::begin_mock(
      cluster.clone(),
      keyspace.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    writer.put(b"k1", b"v1")?;
    writer.put(b"k2", b"v2")?;
    writer.commit().await?;

    let mut locker = TiKvTxn::begin_mock(
      cluster.clone(),
      keyspace.clone(),
      TxnCfg {
        mode: TxnMode::Pessimistic,
        ..TxnCfg::new()
      },
      TimeoutBudget::empty(),
    )
    .await?;
    locker.ensure_primary(b"k1");
    let locked_val_li = locker
      .lock_and_fetch_li(
        &[b"k1".to_vec(), b"k2".to_vec(), b"missing".to_vec()],
        false,
        false,
      )
      .await?;
    assert_eq!(
      locked_val_li,
      vec![Some(b"v1".to_vec()), Some(b"v2".to_vec()), None]
    );
    locker.rollback().await?;

    let rc_cfg = SqlTxnCfg::new()
      .with_isolation(IsolationLevel::ReadCommitted)
      .with_rc_check_ts(true);
    let rc_txn = SqlTxn::begin_mock(cluster, keyspace, rc_cfg).await?;
    assert_eq!(rc_txn.isolation(), IsolationLevel::ReadCommitted);
    assert_eq!(ReadMode::RcCheckTs.isolation_level(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn table_store_checksum_toggle_empty_proj_and_two_phase_prepared_decode() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta(None);
    let raw = encode_row(&row_a())?;

    // Empty projection with checksum disabled avoids parsing corrupted payload.
    let mut corrupt_empty = vec![0xFF; 8];
    corrupt_empty[0] = raw[0];
    let fast_empty = decode_row_projected(&corrupt_empty, &[], &meta, &[], false)?;
    assert!(fast_empty.is_empty());

    // Two-phase selective PreparedRow decode matches full decode.
    let proj = [ColId::new(1), ColId::new(2)];
    let prepared = parse_prepared_row(&raw, &meta, &[], true)?;
    let mut partial = vec![OwnedDatum::Null; 2];
    prepared.decode_slot_li(&proj, &[0], &mut partial)?;
    assert_eq!(partial[0], OwnedDatum::Int8(1));
    assert_eq!(partial[1], OwnedDatum::Null);
    prepared.decode_slot_li(&proj, &[1], &mut partial)?;
    assert_eq!(partial[1], OwnedDatum::Text("alpha".into()));

    // Store verify_checksum defaults to false and enforces corruption check when opted in.
    let default_store = TableStore::new(meta.clone(), ColId::new(1))?;
    assert!(!default_store.verify_checksum());
    let checked_store = TableStore::new(meta, ColId::new(1))?.with_verify_checksum(true);
    assert!(checked_store.verify_checksum());

    let mut corrupt = raw.clone();
    let last = corrupt.len() - 6;
    corrupt[last] ^= 0xFF;
    assert!(checked_store.decode_projected(&corrupt, &proj).is_err());

    // Roundtrip scan_projected_row_li against MockCluster overlay + snapshot.
    let mut txn =
      SqlTxn::begin_mock(cluster.clone(), cluster.codec("anydb")?, SqlTxnCfg::new()).await?;
    default_store.insert(&mut txn, &Handle::Int(1), &row_a())?;
    let cnt_only = default_store
      .scan_projected_row_li(&mut txn, (None, None), 10, &[])
      .await?;
    assert_eq!(cnt_only.len(), 1);
    assert!(cnt_only[0].is_empty());
    let rows = default_store
      .scan_projected_row_li(&mut txn, (None, None), 10, &proj)
      .await?;
    assert_eq!(
      rows,
      vec![vec![OwnedDatum::Int8(1), OwnedDatum::Text("alpha".into())]]
    );
    txn.commit().await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn row_v2_native_temporal_and_decimal_roundtrip() -> TestResult {
  use anydb_base::SqlDecimal;
  use jiff::Timestamp as JiffTimestamp;

  let mut meta = table_meta(None);
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
    ColumnMeta::new(ColId::new(2), "d", SqlType::Date),
    ColumnMeta::new(ColId::new(3), "t", SqlType::Time),
    ColumnMeta::new(ColId::new(4), "ts", SqlType::Timestamp),
    ColumnMeta::new(ColId::new(5), "n", SqlType::Numeric),
  ];
  let stamp = JiffTimestamp::from_microsecond(1_700_000_000_123_456)?;
  let numeric: SqlDecimal = "123.4500".parse()?;
  let value_li = vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::Date(19_000)),
    (ColId::new(3), OwnedDatum::Time(12_345_678)),
    (ColId::new(4), OwnedDatum::Timestamp(stamp)),
    (ColId::new(5), OwnedDatum::Numeric(numeric)),
  ];
  let projection: Vec<ColId> = value_li.iter().map(|(id, _)| *id).collect();
  let raw = encode_row(&value_li)?;
  // `decode_row` verifies the CRC32 trailer by default.
  let decoded = decode_row(&raw, &projection, &meta)?;
  assert_eq!(decoded, value_li);
  Ok(())
}

#[test]
fn row_v2_extension_types_and_concrete_arrays_roundtrip() -> TestResult {
  use anydb_base::SqlArray;

  let mut meta = table_meta(None);
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "year", SqlType::Year),
    ColumnMeta::new(ColId::new(2), "set64", SqlType::Set64),
    ColumnMeta::new(ColId::new(3), "bf", SqlType::BinaryFloat),
    ColumnMeta::new(ColId::new(4), "bd", SqlType::BinaryDouble),
    ColumnMeta::new(ColId::new(5), "clob", SqlType::Clob),
    ColumnMeta::new(ColId::new(6), "raw", SqlType::Raw),
    ColumnMeta::new(ColId::new(7), "blob", SqlType::Blob),
    ColumnMeta::new(ColId::new(8), "arr", SqlType::Int4Array),
  ];
  let array =
    SqlArray::from_owned_slice(SqlType::Int4, &[OwnedDatum::Int4(1), OwnedDatum::Int4(-2)])?;
  let value_li = vec![
    (ColId::new(1), OwnedDatum::Int2(2024)),
    (ColId::new(2), OwnedDatum::Uint8(7)),
    (ColId::new(3), OwnedDatum::Float4(1.25)),
    (ColId::new(4), OwnedDatum::Float8(-2.5)),
    (ColId::new(5), OwnedDatum::Text("clob".into())),
    (ColId::new(6), OwnedDatum::Bytea(vec![1, 2, 3].into())),
    (ColId::new(7), OwnedDatum::Bytea(vec![4, 5].into())),
    (ColId::new(8), OwnedDatum::Array(array)),
  ];
  let projection: Vec<ColId> = value_li.iter().map(|(id, _)| *id).collect();
  let raw = encode_row(&value_li)?;
  let decoded = decode_row(&raw, &projection, &meta)?;
  assert_eq!(decoded, value_li);
  Ok(())
}

#[test]
fn corrupt_integer_width_is_rejected_instead_of_truncated() -> TestResult {
  let mut meta = table_meta(None);
  meta.column_li = vec![ColumnMeta::new(ColId::new(1), "x", SqlType::Int1)];
  let raw = encode_row(&[(ColId::new(1), OwnedDatum::Int2(300))])?;
  assert!(decode_row(&raw, &[ColId::new(1)], &meta).is_err());
  Ok(())
}

#[test]
fn decode_epoch_rejects_corrupt_width() -> TestResult {
  assert_eq!(anydb_store::decode_epoch(None)?, 0);
  assert_eq!(anydb_store::decode_epoch(Some(&7_u64.to_be_bytes()))?, 7);
  assert!(anydb_store::decode_epoch(Some(&[1, 2, 3])).is_err());
  Ok(())
}

#[test]
fn read_committed_refreshes_each_statement_snapshot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let projection = [ColId::new(1), ColId::new(2)];
    let cfg = SqlTxnCfg::new().with_isolation(IsolationLevel::ReadCommitted);
    let mut reader = begin(&cluster, cfg.clone()).await?;

    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    store.insert(&mut writer, &Handle::Int(1), &row_a())?;
    writer.commit().await?;
    // The reader started before this commit and must still see it.
    assert!(
      store
        .get(&mut reader, &Handle::Int(1), &projection)
        .await?
        .is_some()
    );

    reader.begin_stmt_snapshot().await?;
    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    store
      .update(
        &mut writer,
        &Handle::Int(1),
        &[
          (ColId::new(1), OwnedDatum::Int8(1)),
          (ColId::new(2), OwnedDatum::Text("beta".into())),
        ],
      )
      .await?;
    writer.commit().await?;
    let pinned = store
      .get(&mut reader, &Handle::Int(1), &projection)
      .await?
      .ok_or("missing pinned row")?;
    assert_eq!(pinned[1].1, OwnedDatum::Text("alpha".into()));
    reader.end_stmt_snapshot();
    let refreshed = store
      .get(&mut reader, &Handle::Int(1), &projection)
      .await?
      .ok_or("missing refreshed row")?;
    assert_eq!(refreshed[1].1, OwnedDatum::Text("beta".into()));
    reader.rollback().await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn failed_index_evaluation_leaves_no_partial_row_or_usage() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut meta = table_meta(None);
    meta.index_li.push(IndexMeta::new(
      IndexId::new(7),
      "ok",
      FIRST_USER_OID + 20,
      vec![ColId::new(2)],
    ));
    // The second index references a column the row does not carry, so its
    // evaluation fails after the first index already produced a mutation.
    meta.index_li.push(IndexMeta::new(
      IndexId::new(8),
      "bad",
      FIRST_USER_OID + 21,
      vec![ColId::new(99)],
    ));
    let store = TableStore::new(meta, ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    assert!(store.insert(&mut txn, &Handle::Int(1), &row_a()).is_err());
    assert!(txn.overlay().is_empty());
    assert!(txn.usage_pending().is_zero());
    txn.rollback().await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn backfill_honors_the_ddl_state_and_reuses_one_spec() -> TestResult {
  use anydb_catalog::IndexState;

  let mut meta = table_meta(None);
  meta.index_li.push(IndexMeta::new(
    IndexId::new(7),
    "idx",
    FIRST_USER_OID + 20,
    vec![ColId::new(2)],
  ));
  let store = TableStore::new(meta, ColId::new(1))?;
  let mut index = store.meta().index_li[0].clone();
  // The cached descriptor is still `Public`, which rejects backfill; the DDL
  // job's newer `WriteReorg` state must win.
  index.state = IndexState::WriteReorg;
  let prepared = store.prepare_backfill(&index)?;
  let row = Row::from_field_li(row_a());
  let write =
    Maintainer::new(&prepared).backfill(&row, &Handle::from_pk_tuple(&1_i64.to_be_bytes()))?;
  assert!(write.is_some());
  assert_eq!(prepared.state, IndexState::WriteReorg);
  Ok(())
}

#[test]
fn read_only_serializable_point_and_range_commit_cleanly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::Serializable);
    let mut point = begin(&cluster, cfg.clone()).await?;
    point.get(b"row-1").await?;
    let outcome = point.commit().await?;
    assert_eq!(outcome.commit_ts, point.start_ts());

    let mut range = begin(&cluster, cfg.clone()).await?;
    range.scan(b"row", b"row~", 10).await?;
    let outcome = range.commit().await?;
    assert_eq!(outcome.commit_ts, range.start_ts());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn implicit_ddl_commit_restarts_and_returns_the_outcome() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    txn.put(b"pending", b"value")?;
    txn.notify(b"payload".to_vec())?;
    let outcome = txn
      .ddl_pre_commit(TxnDdlPolicy::ImplicitCommitBeforeAfter)
      .await?
      .ok_or("missing pre-commit outcome")?;
    assert_eq!(outcome.notice_li.len(), 1);
    assert_eq!(txn.state_tag(), TxnStateTag::Active);
    // The restarted transaction accepts the DDL write and commits it.
    txn.put(b"ddl", b"x")?;
    let outcome = txn
      .ddl_post_commit(TxnDdlPolicy::ImplicitCommitBeforeAfter)
      .await?
      .ok_or("missing post-commit outcome")?;
    assert!(outcome.commit_ts > 0);
    assert_eq!(txn.state_tag(), TxnStateTag::Idle);

    let mut pg = begin(&cluster, SqlTxnCfg::new()).await?;
    assert!(
      pg.ddl_pre_commit(TxnDdlPolicy::Transactional)
        .await?
        .is_none()
    );
    pg.rollback().await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn numeric_non_finite_and_wide_values_stay_lossless_locally() -> TestResult {
  use anydb_base::SqlDecimal;

  let mut meta = table_meta(None);
  meta.column_li = vec![ColumnMeta::new(ColId::new(1), "n", SqlType::Numeric)];
  let nan: SqlDecimal = "NaN".parse()?;
  let wide: SqlDecimal = format!("1{}", "0".repeat(80)).parse()?;
  let tiny: SqlDecimal = "0.0000000000000000000000000000001".parse()?;
  for value in [nan, wide, tiny] {
    let row = vec![(ColId::new(1), OwnedDatum::Numeric(value))];
    let raw = encode_row(&row)?;
    let decoded = decode_row(&raw, &[ColId::new(1)], &meta)?;
    assert_eq!(decoded, row);
  }
  Ok(())
}
