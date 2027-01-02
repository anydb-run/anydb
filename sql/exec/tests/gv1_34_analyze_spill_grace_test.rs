//! Regressions for GV1_34:
//! 1. Unbiased multi-page reservoir sampling in `AnalyzeExec` on monotonic and tail-skewed tables.
//! 2. Contiguous columnar batch spill encoding/decoding and corruption checks.
//! 3. Hash-indexed Grace fallback on oversized/skewed and multi-key NULL partitions.

use core::{mem::size_of, num::NonZeroU32};
use std::{
  env, error, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{
  ColId, DatabaseId, JsonbDoc, OrgId, OwnedDatum, RoleId, SchemaId, SqlInterval, TableId,
  TierPolicy, TimeoutBudget,
};
use anydb_catalog::{ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_exec::{
  AnalyzeExec, DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow, Error as ExecError, ExecContext,
  HashJoinExec, HioSpillDevice, JoinKind, PhysExec, Predicate, ScalarExpr, SpillManager,
  ValuesExec, decode_chunk, encode_chunk_range,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_plan::opt::AnalyzePlan;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnOwner, TableStore};
use hio::{MockRuntime, Runtime};
use jiff::Timestamp;
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

const TABLE_ID: i64 = 9090;

struct SpillDir(PathBuf);

impl SpillDir {
  fn new(tag: &str) -> TestResult<Self> {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|d| d.as_nanos())
      .unwrap_or_default();
    let path = env::temp_dir().join(format!("anydb-gv134-{tag}-{}-{nanos}", process::id()));
    fs::create_dir_all(&path)?;
    Ok(Self(path))
  }

  fn spill(&self, work_mem: usize) -> SpillManager<HioSpillDevice> {
    SpillManager::new(HioSpillDevice::new(&self.0), work_mem)
  }
}

impl Drop for SpillDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn analyze_table_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(9),
    name: "t_gv1_34".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: TABLE_ID,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "seq_val", SqlType::Int8),
      ColumnMeta::new(ColId::new(3), "skew_tag", SqlType::Int8),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn values_exec(schema: Vec<SqlType>, rows: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(schema, rows)))
}

async fn drain_exec(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut ExecContext<PgDialect, NoSysView, ScopedMemKvStore>,
) -> Result<Vec<DataRow>, ExecError> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

fn sort_rows(rows: &mut [DataRow]) {
  rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
}

fn row_logical_bytes(row: &DataRow) -> usize {
  let heap = row
    .iter()
    .map(|value| match value {
      OwnedDatum::Text(text) => text.len(),
      _ => 0,
    })
    .sum::<usize>();
  row
    .len()
    .saturating_mul(size_of::<OwnedDatum>())
    .saturating_add(24)
    .saturating_add(heap)
}

async fn drain_verified_batches(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut ExecContext<PgDialect, NoSysView, ScopedMemKvStore>,
  budget: usize,
) -> Result<(Vec<DataRow>, Vec<usize>), ExecError> {
  let mut out = Vec::new();
  let mut batch_row_cnt_li = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    let row_len = chunk.row_len();
    let mut batch_byte = 0usize;
    let mut max_row_byte = 0usize;
    for row_idx in 0..row_len {
      let row = chunk.row(row_idx).ok_or(ExecError::RowWidth)?;
      let row_byte = row_logical_bytes(&row);
      batch_byte = batch_byte.saturating_add(row_byte);
      max_row_byte = max_row_byte.max(row_byte);
      out.push(row);
    }
    assert!(
      batch_byte <= budget.saturating_add(max_row_byte),
      "batch bytes {batch_byte} exceed budget {budget} plus one row {max_row_byte}"
    );
    if max_row_byte > budget {
      assert_eq!(row_len, 1, "an overwide row must be delivered alone");
    }
    batch_row_cnt_li.push(row_len);
  }
  Ok((out, batch_row_cnt_li))
}

type RowOrderKey = (
  Option<i64>,
  Option<i64>,
  Option<i64>,
  usize,
  Option<i64>,
  Option<i64>,
  Option<i64>,
  usize,
);

fn row_order_key(row: &DataRow) -> RowOrderKey {
  let int_at = |idx: usize| match row.get(idx) {
    Some(OwnedDatum::Int8(value)) => Some(*value),
    _ => None,
  };
  let text_len_at = |idx: usize| match row.get(idx) {
    Some(OwnedDatum::Text(text)) => text.len(),
    _ => 0,
  };
  (
    int_at(0),
    int_at(1),
    int_at(2),
    text_len_at(3),
    int_at(4),
    int_at(5),
    int_at(6),
    text_len_at(7),
  )
}

#[test]
fn gv1_34_analyze_reservoir_covers_multi_page_monotonic_and_tail_skewed_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID)?;
    let store = TableStore::new(analyze_table_meta(), ColId::new(1))?;

    // Insert 5,200 rows (> 4,096 page limit) with monotonic `seq_val` and a heavy hitter
    // placed exclusively in the tail slice `4,500..=5,200`.
    let total_rows = 5_200_i64;
    for id in 1..=total_rows {
      let skew = if id >= 4_500 { 99_999 } else { id };
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Int8(id)),
          (ColId::new(3), OwnedDatum::Int8(skew)),
        ],
      )?;
    }

    let owner = SqlTxnOwner::new(txn);
    let sample_size = 250_u32;
    let plan = AnalyzePlan::column(
      TABLE_ID,
      vec![ColId::new(2), ColId::new(3)],
      NonZeroU32::new(sample_size).ok_or("sample size must be non-zero")?,
    );
    let mut exec = PhysExec::Analyze(Box::new(AnalyzeExec::new(store, owner.handle(), plan)));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let batch = exec.next_chunk(&mut ctx).await?;
    assert!(batch.is_none());

    let PhysExec::Analyze(analyze) = &exec else {
      return Err("unexpected operator".into());
    };
    let resp = analyze.last_resp().ok_or("missing analyze response")?;
    assert_eq!(resp.row_cnt, u64::try_from(total_rows)?);
    assert_eq!(resp.column_li[0].row_cnt, u64::from(sample_size));

    let seq_hist = resp.column_li[0]
      .histogram
      .as_ref()
      .ok_or("missing monotonic histogram")?;
    let lower = seq_hist.lower().ok_or("missing histogram lower bound")?;
    let upper = seq_hist
      .bucket_li()
      .last()
      .map(|(b, _)| *b)
      .ok_or("missing histogram upper bucket")?;
    assert!(
      lower < 1_000.0,
      "expected low-end sample coverage, got {lower}"
    );
    assert!(
      upper > 4_000.0,
      "prefix bias detected: upper bound {upper} failed to reach tail of 5200 rows"
    );

    let skew_hist = resp.column_li[1]
      .histogram
      .as_ref()
      .ok_or("missing skew histogram")?;
    let skew_upper = skew_hist
      .bucket_li()
      .last()
      .map(|(b, _)| *b)
      .ok_or("missing skew histogram upper bucket")?;
    assert!(
      skew_upper > 90_000.0,
      "tail heavy hitter was missed by reservoir sampler: upper={skew_upper}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv1_34_spill_codec_columnar_batch_round_trips_lanes_and_rejects_corruption() -> TestResult {
  let col_ty = [
    SqlType::Bool,
    SqlType::Int1,
    SqlType::Int2,
    SqlType::Int4,
    SqlType::Int8,
    SqlType::Uint4,
    SqlType::Uint8,
    SqlType::Float4,
    SqlType::Float8,
    SqlType::Date,
    SqlType::Time,
    SqlType::Timestamp,
    SqlType::Interval,
    SqlType::Uuid,
    SqlType::TimeTz,
    SqlType::Oid,
    SqlType::Text,
    SqlType::Bytea,
    SqlType::Jsonb,
  ];
  let ts = Timestamp::from_microsecond(1_700_000_000_123_456)?;
  let uid = Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);
  let doc = JsonbDoc::from_json_str("{\"lane\":\"columnar\"}")?;
  let row0 = vec![
    OwnedDatum::Bool(true),
    OwnedDatum::Int1(-7),
    OwnedDatum::Int2(-320),
    OwnedDatum::Int4(42),
    OwnedDatum::Int8(-9_000_000_000),
    OwnedDatum::Uint4(77),
    OwnedDatum::Uint8(12_345_678),
    OwnedDatum::Float4(1.25),
    OwnedDatum::Float8(-3.5),
    OwnedDatum::Date(19_800),
    OwnedDatum::Time(4_567_890),
    OwnedDatum::Timestamp(ts),
    OwnedDatum::Interval(SqlInterval {
      month: 2,
      day: 3,
      micro: 4_000,
    }),
    OwnedDatum::Uuid(uid),
    OwnedDatum::TimeTz(98_765, -18_000),
    OwnedDatum::Oid(512),
    OwnedDatum::Text("alpha".into()),
    OwnedDatum::Bytea(vec![1_u8, 2, 3].into()),
    OwnedDatum::Jsonb(doc),
  ];
  let row1 = vec![OwnedDatum::Null; col_ty.len()];
  let mut row2 = row0.clone();
  row2[0] = OwnedDatum::Bool(false);
  row2[16] = OwnedDatum::Text("gamma".into());

  let chunk = DataChunk::from_row_iter(col_ty.to_vec(), vec![row0, row1.clone(), row2.clone()])?;
  let full = encode_chunk_range(&col_ty, &chunk, 0, chunk.row_len())?;
  assert_eq!(full.get(8).copied(), Some(0xFE));
  let decoded = decode_chunk(&col_ty, &full, 3)?;
  assert_eq!(
    decoded.row_iter().collect::<Vec<_>>(),
    chunk.row_iter().collect::<Vec<_>>()
  );

  // Sub-range slicing must preserve relative byte offsets and validity bitmaps cleanly.
  let sub = encode_chunk_range(&col_ty, &chunk, 1, 3)?;
  let sub_decoded = decode_chunk(&col_ty, &sub, 2)?;
  assert_eq!(sub_decoded.row_iter().collect::<Vec<_>>(), vec![row1, row2]);

  // Corrupt schema tag and trailing byte must be rejected.
  let mut bad_tag = full.clone();
  bad_tag[9] = 0x7F;
  assert!(matches!(
    decode_chunk(&col_ty, &bad_tag, 3),
    Err(ExecError::CorruptSpill(_))
  ));
  let mut trailing = full.clone();
  trailing.push(0);
  assert!(matches!(
    decode_chunk(&col_ty, &trailing, 3),
    Err(ExecError::CorruptSpill("trailing bytes after the last row"))
  ));
  Ok(())
}

#[test]
fn gv1_34_grace_hash_join_oversized_and_multi_key_null_partition_match_in_memory() -> TestResult {
  let rt = Runtime::new()?;
  let dir = SpillDir::new("grace")?;
  rt.block_on(Box::pin(async {
    let schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let out_ty = vec![
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Int8,
    ];
    let mut build_rows = Vec::new();
    let mut probe_rows = Vec::new();

    // Skewed partition on identical `(7, 7)` key exceeding tight work_mem, plus mixed distinct
    // keys and multi-key NULL pairs that route into `GRACE_NULL_PART`.
    for i in 0..40_i64 {
      build_rows.push(vec![
        OwnedDatum::Int8(7),
        OwnedDatum::Int8(7),
        OwnedDatum::Int8(i),
      ]);
    }
    for i in 0..16_i64 {
      build_rows.push(vec![
        OwnedDatum::Int8(i),
        OwnedDatum::Int8(i * 2),
        OwnedDatum::Int8(100 + i),
      ]);
    }
    build_rows.push(vec![
      OwnedDatum::Int8(7),
      OwnedDatum::Null,
      OwnedDatum::Int8(1),
    ]);
    build_rows.push(vec![
      OwnedDatum::Null,
      OwnedDatum::Int8(7),
      OwnedDatum::Int8(2),
    ]);

    for j in 0..15_i64 {
      probe_rows.push(vec![
        OwnedDatum::Int8(7),
        OwnedDatum::Int8(7),
        OwnedDatum::Int8(j * 3),
      ]);
    }
    for j in 4..20_i64 {
      probe_rows.push(vec![
        OwnedDatum::Int8(j),
        OwnedDatum::Int8(j * 2),
        OwnedDatum::Int8(50 + j),
      ]);
    }
    probe_rows.push(vec![
      OwnedDatum::Int8(7),
      OwnedDatum::Null,
      OwnedDatum::Int8(9),
    ]);
    probe_rows.push(vec![
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Int8(8),
    ]);

    // Residual checks probe payload (col 2) > build payload (col 5).
    let residual = Predicate::Gt(ScalarExpr::Col(2), ScalarExpr::Col(5));
    let keys = vec![ScalarExpr::Col(0), ScalarExpr::Col(1)];

    for kind in [JoinKind::Inner, JoinKind::Full, JoinKind::Left] {
      let mut mem_exec = PhysExec::HashJoin(Box::new(
        HashJoinExec::new(
          values_exec(schema.clone(), build_rows.clone()),
          values_exec(schema.clone(), probe_rows.clone()),
          keys.clone(),
          keys.clone(),
          kind,
          out_ty.clone(),
        )
        .with_work_mem(usize::MAX)
        .with_residual(residual.clone()),
      ));
      let mut mem_ctx =
        ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
      let mut expected = drain_exec(&mut mem_exec, &mut mem_ctx).await?;
      sort_rows(&mut expected);

      let budget = 256;
      let mut grace_exec = PhysExec::HashJoin(Box::new(
        HashJoinExec::new(
          values_exec(schema.clone(), build_rows.clone()),
          values_exec(schema.clone(), probe_rows.clone()),
          keys.clone(),
          keys.clone(),
          kind,
          out_ty.clone(),
        )
        .with_work_mem(budget)
        .with_spill(dir.spill(budget))
        .with_probe_spill(dir.spill(budget))
        .with_residual(residual.clone()),
      ));
      let mut grace_ctx =
        ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
          .with_work_mem(budget)
          .with_spill_dir(dir.0.clone());
      let mut got = drain_exec(&mut grace_exec, &mut grace_ctx).await?;
      sort_rows(&mut got);

      assert_eq!(got, expected, "mismatch for grace join kind {kind:?}");
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[path = "gv1_34_analyze_spill_grace_test/part2.rs"]
mod part2;
