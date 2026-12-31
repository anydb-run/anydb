//! Regression tests for GV2_26: `IndexLookUpExec` seen-handle `work_mem` accounting
//! and compact `Hash16`/`Hash32` columnar & spill codec round-trips.

use core::num::NonZeroU32;
use std::error;

use anydb_base::{
  ColId, DatabaseId, Hash16, Hash32, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, TableId,
  TierPolicy, TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta,
  ReplicaIdentity, TableMeta,
};
use anydb_exec::{
  DataChunk, Error, ExecContext, HashJoinExec, IndexLookUpExec, JoinKind, PhysExec, ScalarExpr,
  ScanExec, ValuesExec, decode_chunk, encode_chunk_range,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnOwner, TableStore};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn non_unique_table_meta() -> Result<TableMeta, Box<dyn error::Error>> {
  Ok(TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t_lookup".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4097,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "tag", SqlType::Text),
    ],
    constraint_li: vec![ConstraintMeta {
      name: "t_lookup_pkey".into(),
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).ok_or("non-zero oid")?,
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      conperiod: false,
      convalidated: true,
      col_li: vec![ColId::new(1)],
      expr_raw: None,
    }],
    foreign_key_li: Vec::new(),
    index_li: vec![IndexMeta::new(
      IndexId::new(1),
      "idx_tag",
      FIRST_USER_OID + 2,
      vec![ColId::new(2)],
    )],
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  })
}

#[test]
fn gv2_26_index_lookup_seen_handles_enforce_work_mem_and_reset() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID)?;

    let meta = non_unique_table_meta()?;
    let index = meta.index_li[0].clone();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    for id in 1..=8_i64 {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text("dup-tag".into())),
        ],
      )?;
    }
    let owner = SqlTxnOwner::new(txn);

    // Low context work_mem rejects unbounded seen-handle growth deterministically.
    let lookup_low_ctx = IndexLookUpExec::from_index(
      TableStore::new(meta.clone(), ColId::new(1))?,
      owner.handle(),
      index.clone(),
      vec![ColId::new(1)],
      vec![SqlType::Int8],
    )?;
    let mut low_ctx_exec = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(lookup_low_ctx)));
    let mut low_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_work_mem(32);
    let err = low_ctx_exec.next_chunk(&mut low_ctx).await;
    assert!(
      matches!(err, Err(Error::WorkMemExceeded)),
      "expected Error::WorkMemExceeded under tiny work_mem, got {err:?}"
    );

    // Explicit with_work_mem on IndexLookUpExec also enforces the cap.
    let lookup_low_exec = IndexLookUpExec::from_index(
      TableStore::new(meta.clone(), ColId::new(1))?,
      owner.handle(),
      index.clone(),
      vec![ColId::new(1)],
      vec![SqlType::Int8],
    )?
    .with_work_mem(32);
    let mut exec_capped = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(lookup_low_exec)));
    let mut normal_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let err2 = exec_capped.next_chunk(&mut normal_ctx).await;
    assert!(
      matches!(err2, Err(Error::WorkMemExceeded)),
      "expected Error::WorkMemExceeded under executor with_work_mem, got {err2:?}"
    );

    // Sufficient work_mem succeeds and clears seen accounting across reset().
    let ok_lookup = IndexLookUpExec::from_index(
      TableStore::new(meta, ColId::new(1))?,
      owner.handle(),
      index,
      vec![ColId::new(1)],
      vec![SqlType::Int8],
    )?
    .with_work_mem(4096);
    let mut ok_exec = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(ok_lookup)));
    for _pass in 0..2 {
      let mut cnt = 0usize;
      while let Some(chunk) = ok_exec.next_chunk(&mut normal_ctx).await? {
        cnt = cnt.saturating_add(chunk.row_len());
      }
      assert_eq!(cnt, 8);
      ok_exec.reset()?;
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv2_26_hash16_and_hash32_use_compact_columnar_lane_and_spill_roundtrip() -> TestResult {
  let col_ty = vec![SqlType::Hash16, SqlType::Hash32];
  let row_li = vec![
    vec![
      OwnedDatum::Hash16(Hash16::new([0x11_u8; 16])),
      OwnedDatum::Hash32(Box::new(Hash32::new([0x22_u8; 32]))),
    ],
    vec![
      OwnedDatum::Null,
      OwnedDatum::Hash32(Box::new(Hash32::new([0x33_u8; 32]))),
    ],
    vec![
      OwnedDatum::Hash16(Hash16::new([0x44_u8; 16])),
      OwnedDatum::Null,
    ],
  ];

  let chunk = DataChunk::from_row_iter(col_ty.clone(), row_li.clone())?;
  assert!(
    chunk.byte_buf(0).is_some() && chunk.byte_buf(1).is_some(),
    "Hash16 and Hash32 lanes must stay on compact ByteBuf storage"
  );

  let raw = encode_chunk_range(&col_ty, &chunk, 0, chunk.row_len())?;
  assert_eq!(raw.get(8), Some(&0xFE));
  assert_eq!(raw.get(9), Some(&24));

  let back = decode_chunk(&col_ty, &raw, row_li.len())?;
  assert!(back.byte_buf(0).is_some() && back.byte_buf(1).is_some());
  assert_eq!(back.row_iter().collect::<Vec<_>>(), row_li);
  Ok(())
}

#[test]
fn gv2_26_bytea_family_mismatch_falls_back_cleanly() -> TestResult {
  let h16_a = OwnedDatum::Hash16(Hash16::new([0x11_u8; 16]));
  let h16_b = OwnedDatum::Hash16(Hash16::new([0x22_u8; 16]));
  let h32_a = OwnedDatum::Hash32(Box::new(Hash32::new([0x33_u8; 32])));
  let raw_short = OwnedDatum::Bytea(vec![0xaa, 0xbb, 0xcc].into());

  // Same-family append stays on compact ByteBuf storage.
  let mut same_dst = DataChunk::from_row_iter(vec![SqlType::Hash16], vec![vec![h16_a.clone()]])?;
  let same_src = DataChunk::from_row_iter(
    vec![SqlType::Hash16],
    vec![vec![OwnedDatum::Null], vec![h16_b.clone()]],
  )?;
  same_dst.append(&same_src)?;
  assert!(same_dst.byte_buf(0).is_some());
  assert_eq!(
    same_dst.row_iter().collect::<Vec<_>>(),
    vec![
      vec![h16_a.clone()],
      vec![OwnedDatum::Null],
      vec![h16_b.clone()]
    ]
  );

  // Heterogeneous Bytea family append (dense) falls back to datum/push_datum.
  let mut hash_into_bytea =
    DataChunk::from_row_iter(vec![SqlType::Bytea], vec![vec![raw_short.clone()]])?;
  let hash16_src = DataChunk::from_row_iter(
    vec![SqlType::Hash16],
    vec![vec![h16_a.clone()], vec![OwnedDatum::Null]],
  )?;
  hash_into_bytea.append(&hash16_src)?;
  assert_eq!(
    hash_into_bytea.row_iter().collect::<Vec<_>>(),
    vec![
      vec![raw_short.clone()],
      vec![h16_a.clone()],
      vec![OwnedDatum::Null],
    ]
  );

  let mut hash32_into_hash16 =
    DataChunk::from_row_iter(vec![SqlType::Hash16], vec![vec![h16_a.clone()]])?;
  let hash32_src = DataChunk::from_row_iter(vec![SqlType::Hash32], vec![vec![h32_a.clone()]])?;
  hash32_into_hash16.append(&hash32_src)?;
  assert_eq!(
    hash32_into_hash16.row_iter().collect::<Vec<_>>(),
    vec![vec![h16_a.clone()], vec![h32_a.clone()]]
  );

  // Sparse selection exercises `gather_rows` across mismatched Bytea families.
  let mut sparse_bytea = DataChunk::from_row_iter(
    vec![SqlType::Bytea],
    vec![
      vec![raw_short.clone()],
      vec![OwnedDatum::Bytea(vec![0xff].into())],
    ],
  )?;
  sparse_bytea.select_mask(&[0b01])?;
  let mut sparse_dst = DataChunk::from_row_iter(vec![SqlType::Hash16], vec![vec![h16_b.clone()]])?;
  sparse_dst.append(&sparse_bytea)?;
  assert_eq!(
    sparse_dst.row_iter().collect::<Vec<_>>(),
    vec![vec![h16_b.clone()], vec![raw_short.clone()]]
  );

  // Outer join with heterogeneous build/output column types exercises `gather_opt_pairs`.
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let build = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Hash16],
      vec![vec![OwnedDatum::Int8(1), h16_a.clone()]],
    )));
    let probe = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Hash32],
      vec![
        vec![OwnedDatum::Int8(1), h32_a.clone()],
        vec![OwnedDatum::Int8(2), h32_a.clone()],
      ],
    )));
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Left,
      vec![SqlType::Int8, SqlType::Bytea, SqlType::Int8, SqlType::Bytea],
    )));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut out_rows = Vec::new();
    while let Some(chunk) = join.next_chunk(&mut ctx).await? {
      out_rows.extend(chunk.row_iter());
    }
    assert_eq!(
      out_rows,
      vec![
        vec![
          OwnedDatum::Int8(1),
          h32_a.clone(),
          OwnedDatum::Int8(1),
          h16_a.clone(),
        ],
        vec![
          OwnedDatum::Int8(2),
          h32_a.clone(),
          OwnedDatum::Null,
          OwnedDatum::Null,
        ],
      ]
    );
    Ok::<(), Error>(())
  }))?;
  Ok(())
}
