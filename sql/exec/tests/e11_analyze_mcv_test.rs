//! Multi-partition ANALYZE MCV merge regressions (E11).
//!
//! Verifies that partitions retain bounded candidate frequencies before
//! cross-partition merging so a globally dominant 9th key is never dropped
//! by premature local top-8 truncation.

use core::num::NonZeroU32;
use std::error::Error;

use anydb_base::{
  ColId, DatabaseId, JsonbDoc, OrgId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_exec::{
  AnalyzeExec, ExecContext, PhysExec, TABLE_STAT_COL, merge_analyze_responses, stats_key,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_plan::{
  StatsCatalog, StatsCatalogSpi,
  opt::AnalyzePlan,
  stats::{
    AnalyzeColumnResp, AnalyzeResp, NdvSketch, TableSample, decode_analyze_resp, frequency_key,
    try_encode_sample,
  },
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnOwner, TableStore};
use hio::MockRuntime;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const PARTITION_CNT: usize = 8;
const LOCAL_TOP_CNT: usize = 8;
const MCV_CNT: usize = 8;
const MCV_BYTE_LIMIT: usize = 32 * 1024;
const KEY_COUNT_BYTES: usize = 12;
const TABLE_ID: i64 = 4096;

fn table_meta(kind: SqlType) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t_e11".into(),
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
      ColumnMeta::new(ColId::new(2), "val", kind),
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

async fn analyze_partition(
  kind: SqlType,
  row_val_li: Vec<OwnedDatum>,
  sample_size: u32,
) -> Result<AnalyzeResp, Box<dyn Error>> {
  let cluster = MockKvCluster::new();
  let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  let store = TableStore::new(table_meta(kind), ColId::new(1))?;
  for (idx, val) in row_val_li.into_iter().enumerate() {
    let pk = i64::try_from(idx + 1)?;
    store.insert(
      &mut txn,
      &Handle::Int(pk),
      &[(ColId::new(1), OwnedDatum::Int8(pk)), (ColId::new(2), val)],
    )?;
  }
  let txn = SqlTxnOwner::new(txn);
  let plan = AnalyzePlan::column(
    TABLE_ID,
    vec![ColId::new(2)],
    NonZeroU32::new(sample_size).ok_or("sample_size must be non-zero")?,
  );
  let mut exec = PhysExec::Analyze(Box::new(AnalyzeExec::new(store, txn.handle(), plan)));
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
  let chunk = exec.next_chunk(&mut ctx).await?;
  assert!(chunk.is_none());
  let PhysExec::Analyze(analyze) = &exec else {
    return Err("unexpected operator".into());
  };
  analyze
    .last_resp()
    .cloned()
    .ok_or_else(|| "missing analyze response".into())
}

async fn analyze_persisted(
  kind: SqlType,
  row_val_li: Vec<OwnedDatum>,
  sample_size: u32,
) -> Result<(AnalyzeResp, Vec<u8>, Vec<u8>, i64), Box<dyn Error>> {
  let cluster = MockKvCluster::new();
  let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  let store = TableStore::new(table_meta(kind), ColId::new(1))?;
  for (idx, val) in row_val_li.into_iter().enumerate() {
    let pk = i64::try_from(idx + 1)?;
    store.insert(
      &mut txn,
      &Handle::Int(pk),
      &[(ColId::new(1), OwnedDatum::Int8(pk)), (ColId::new(2), val)],
    )?;
  }
  let txn = SqlTxnOwner::new(txn);
  let plan = AnalyzePlan::column(
    TABLE_ID,
    vec![ColId::new(2)],
    NonZeroU32::new(sample_size).ok_or("sample_size must be non-zero")?,
  );
  let mut exec = PhysExec::Analyze(Box::new(AnalyzeExec::new(store, txn.handle(), plan)));
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
  let chunk = exec.next_chunk(&mut ctx).await?;
  assert!(chunk.is_none());
  let PhysExec::Analyze(analyze) = &exec else {
    return Err("unexpected operator".into());
  };
  let resp = analyze
    .last_resp()
    .cloned()
    .ok_or("missing analyze response")?;
  let write_byte: i64 = analyze
    .meta_usage()
    .take()
    .iter()
    .map(|entry| entry.2.meta_byte_delta)
    .fold(0_i64, i64::saturating_add);
  let table_key = stats_key(OrgId::new(1), DatabaseId::new(2), TABLE_ID, TABLE_STAT_COL);
  let col_key = stats_key(OrgId::new(1), DatabaseId::new(2), TABLE_ID, 2);
  let mut txn = txn.lease()?;
  let table_raw = txn
    .get(&table_key)
    .await?
    .ok_or("missing table SYS_STATS row")?;
  let col_raw = txn
    .get(&col_key)
    .await?
    .ok_or("missing column SYS_STATS row")?;
  Ok((resp, table_raw, col_raw, write_byte))
}

fn mcv_bytes(col: &AnalyzeColumnResp) -> usize {
  col
    .mcv_li
    .iter()
    .map(|(key, _)| KEY_COUNT_BYTES.saturating_add(key.len()))
    .sum()
}

fn jsonb_datum(raw: &str) -> Result<OwnedDatum, Box<dyn Error>> {
  Ok(OwnedDatum::Jsonb(JsonbDoc::from_json_str(raw)?))
}

#[test]
fn eight_partitions_disjoint_top8_shared_9th_is_global_first_jsonb() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let shared_doc = jsonb_datum("{\"shared\":\"global_first\"}")?;
    let shared_key = frequency_key(shared_doc.as_datum(), SqlType::Jsonb)?.into_vec();
    let mut resp_li = Vec::with_capacity(PARTITION_CNT);
    for part in 0..PARTITION_CNT {
      let mut row_val_li = Vec::with_capacity(LOCAL_TOP_CNT * 10 + 9);
      for local in 0..LOCAL_TOP_CNT {
        let doc = jsonb_datum(&format!("{{\"part\":{part},\"local\":{local}}}"))?;
        for _ in 0..10 {
          row_val_li.push(doc.clone());
        }
      }
      for _ in 0..9 {
        row_val_li.push(shared_doc.clone());
      }
      let resp = analyze_partition(SqlType::Jsonb, row_val_li, 1000).await?;
      // Local partition must retain the 9th-ranked shared key until merge.
      assert!(
        resp.column_li[0]
          .mcv_li
          .iter()
          .any(|(key, cnt)| key == &shared_key && *cnt == 9),
        "partition {part} dropped 9th-ranked shared key before merge"
      );
      resp_li.push(resp);
    }

    let plan = AnalyzePlan::column(
      TABLE_ID,
      vec![ColId::new(2)],
      NonZeroU32::new(1000).ok_or("invalid sample size")?,
    );
    let merged = merge_analyze_responses(&plan, resp_li.clone())?;
    assert_eq!(merged.row_cnt, 8 * 89);
    let col = &merged.column_li[0];
    assert_eq!(col.mcv_li.len(), MCV_CNT);
    assert_eq!(col.mcv_li[0], (shared_key, 72));
    assert!(col.mcv_li[1..].iter().all(|(_, cnt)| *cnt == 10));
    assert!(
      col.mcv_li[1..].windows(2).all(|pair| pair[0].0 < pair[1].0),
      "tied local keys must be deterministically ordered by key"
    );

    resp_li.reverse();
    let merged_rev = merge_analyze_responses(&plan, resp_li)?;
    assert_eq!(merged_rev.column_li[0].mcv_li, col.mcv_li);

    let encoded = try_encode_sample(merged.table_id, merged.row_cnt, &merged.column_li)?;
    assert_eq!(decode_analyze_resp(&encoded)?, merged);
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn eight_partitions_disjoint_top8_shared_9th_is_global_first_int4_unique() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Use a shared value larger than every local value so naive local top-8
    // tie-breaking by ascending key would always drop it.
    let shared_val = 999_999_i32;
    let shared_datum = OwnedDatum::Int4(shared_val);
    let shared_key = frequency_key(shared_datum.as_datum(), SqlType::Int4)?.into_vec();
    let mut resp_li = Vec::with_capacity(PARTITION_CNT);
    for part in 0..PARTITION_CNT {
      let mut row_val_li = Vec::with_capacity(LOCAL_TOP_CNT + 1);
      for local in 0..LOCAL_TOP_CNT {
        let v = i32::try_from(part * 100 + local)?;
        row_val_li.push(OwnedDatum::Int4(v));
      }
      row_val_li.push(shared_datum.clone());
      let resp = analyze_partition(SqlType::Int4, row_val_li, 1000).await?;
      resp_li.push(resp);
    }

    let plan = AnalyzePlan::column(
      TABLE_ID,
      vec![ColId::new(2)],
      NonZeroU32::new(1000).ok_or("invalid sample size")?,
    );
    let merged = merge_analyze_responses(&plan, resp_li.clone())?;
    let col = &merged.column_li[0];
    assert_eq!(col.mcv_li.len(), MCV_CNT);
    assert_eq!(col.mcv_li[0], (shared_key, 8));
    assert!(col.mcv_li[1..].iter().all(|(_, cnt)| *cnt == 1));
    assert!(col.mcv_li[1..].windows(2).all(|pair| pair[0].0 < pair[1].0));

    resp_li.reverse();
    let merged_rev = merge_analyze_responses(&plan, resp_li)?;
    assert_eq!(merged_rev.column_li[0].mcv_li, col.mcv_li);

    let encoded = try_encode_sample(merged.table_id, merged.row_cnt, &merged.column_li)?;
    assert_eq!(decode_analyze_resp(&encoded)?, merged);
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn eight_partitions_disjoint_top8_shared_9th_is_global_first_text() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let shared_datum = OwnedDatum::Text("zzz_shared_global_first".into());
    let shared_key = frequency_key(shared_datum.as_datum(), SqlType::Text)?.into_vec();
    let mut resp_li = Vec::with_capacity(PARTITION_CNT);
    for part in 0..PARTITION_CNT {
      let mut row_val_li = Vec::with_capacity(LOCAL_TOP_CNT * 10 + 9);
      for local in 0..LOCAL_TOP_CNT {
        let val = OwnedDatum::Text(format!("p{part}_k{local}").into());
        for _ in 0..10 {
          row_val_li.push(val.clone());
        }
      }
      for _ in 0..9 {
        row_val_li.push(shared_datum.clone());
      }
      resp_li.push(analyze_partition(SqlType::Text, row_val_li, 1000).await?);
    }

    let plan = AnalyzePlan::column(
      TABLE_ID,
      vec![ColId::new(2)],
      NonZeroU32::new(1000).ok_or("invalid sample size")?,
    );
    let merged = merge_analyze_responses(&plan, resp_li)?;
    let col = &merged.column_li[0];
    assert_eq!(col.mcv_li.len(), MCV_CNT);
    assert_eq!(col.mcv_li[0], (shared_key, 72));
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn single_partition_merge_and_long_keys_enforce_bounds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut row_val_li = Vec::with_capacity(16);
    let pad = "a".repeat(3000);
    for idx in 0..16 {
      let doc = jsonb_datum(&format!("{{\"i\":{idx},\"p\":\"{pad}\"}}"))?;
      row_val_li.push(doc);
    }
    let resp = analyze_partition(SqlType::Jsonb, row_val_li, 1000).await?;
    // Long keys must keep at least MCV_CNT candidates while staying byte-bounded.
    assert!(resp.column_li[0].mcv_li.len() >= MCV_CNT);
    assert!(resp.column_li[0].mcv_li.len() < 16);

    let plan = AnalyzePlan::column(
      TABLE_ID,
      vec![ColId::new(2)],
      NonZeroU32::new(1000).ok_or("invalid sample size")?,
    );
    let merged = merge_analyze_responses(&plan, vec![resp])?;
    assert_eq!(merged.column_li[0].mcv_li.len(), MCV_CNT);
    let encoded = try_encode_sample(merged.table_id, merged.row_cnt, &merged.column_li)?;
    assert_eq!(decode_analyze_resp(&encoded)?, merged);
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn persisted_single_partition_stats_trim_candidates_to_mcv_cnt() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID)?;
    let store = TableStore::new(table_meta(SqlType::Jsonb), ColId::new(1))?;
    for idx in 0..20_i64 {
      let doc = jsonb_datum(&format!("{{\"v\":{idx}}}"))?;
      store.insert(
        &mut txn,
        &Handle::Int(idx + 1),
        &[
          (ColId::new(1), OwnedDatum::Int8(idx + 1)),
          (ColId::new(2), doc),
        ],
      )?;
    }
    let txn = SqlTxnOwner::new(txn);
    let plan = AnalyzePlan::column(
      TABLE_ID,
      vec![ColId::new(2)],
      NonZeroU32::new(1000).ok_or("invalid sample size")?,
    );
    let mut exec = PhysExec::Analyze(Box::new(AnalyzeExec::new(store, txn.handle(), plan)));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    assert!(exec.next_chunk(&mut ctx).await?.is_none());
    let PhysExec::Analyze(analyze) = &exec else {
      return Err("unexpected operator".into());
    };
    let in_mem = analyze.last_resp().ok_or("missing analyze response")?;
    assert_eq!(in_mem.column_li[0].mcv_li.len(), 20);

    let key = stats_key(OrgId::new(1), DatabaseId::new(2), TABLE_ID, 2);
    let raw = txn
      .lease()?
      .get(&key)
      .await?
      .ok_or("missing SYS_STATS row")?;
    let persisted = decode_analyze_resp(&raw)?;
    assert_eq!(persisted.column_li[0].mcv_li.len(), MCV_CNT);
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn high_cardinality_analyze_promotes_to_ultra_loglog_and_roundtrips() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let row_val_li = (0..2_000_i32).map(OwnedDatum::Int4).collect();
    let resp = analyze_partition(SqlType::Int4, row_val_li, 5_000).await?;
    let col = &resp.column_li[0];
    assert!(matches!(&col.sketch, Some(NdvSketch::Ultra(_))));
    assert!(
      col.ndv.abs_diff(2_000) <= 400,
      "expected NDV near 2000, got {}",
      col.ndv
    );
    assert!(col.histogram.is_some());

    let encoded = try_encode_sample(resp.table_id, resp.row_cnt, &resp.column_li)?;
    assert_eq!(decode_analyze_resp(&encoded)?, resp);
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn mcv_byte_budget_limits_wide_and_ordered_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let wide = "a".repeat(8 * 1024);
    for cnt in [8_usize, 9] {
      let row_val_li: Vec<_> = (0..cnt)
        .map(|idx| OwnedDatum::Text(format!("{idx:02}_{wide}").into()))
        .collect();
      let (resp, table_raw, col_raw, write_byte) =
        analyze_persisted(SqlType::Text, row_val_li, 1_000).await?;
      assert!(mcv_bytes(&resp.column_li[0]) <= MCV_BYTE_LIMIT);
      let table = decode_analyze_resp(&table_raw)?;
      let col = decode_analyze_resp(&col_raw)?;
      assert_eq!(table.row_cnt, cnt as u64);
      assert_eq!(col.column_li[0].row_cnt, cnt as u64);
      assert_eq!(col.column_li[0].null_cnt, 0);
      assert_eq!(col.column_li[0].ndv, cnt as u64);
      assert_eq!(table.column_li[0].mcv_li, col.column_li[0].mcv_li);
      assert!(mcv_bytes(&table.column_li[0]) <= MCV_BYTE_LIMIT);
      assert!(!col.column_li[0].mcv_li.is_empty());
      assert!(col.column_li[0].mcv_li.len() < cnt);

      let table_key = stats_key(OrgId::new(1), DatabaseId::new(2), TABLE_ID, TABLE_STAT_COL);
      let col_key = stats_key(OrgId::new(1), DatabaseId::new(2), TABLE_ID, 2);
      let expected =
        i64::try_from(table_key.len() + table_raw.len() + col_key.len() + col_raw.len())?;
      assert_eq!(write_byte, expected);

      let meta = table_meta(SqlType::Text);
      let mut catalog = StatsCatalog::new();
      catalog.insert_sample(
        TableId::new(4),
        Some(&meta),
        TableSample::decode(&table_raw)?,
      )?;
      let stat = catalog
        .col_stat(TableId::new(4), ColId::new(2))
        .ok_or("missing column stat")?;
      assert_eq!(stat.ndv, cnt as u64);
      assert!(stat.null_frac.abs() < 1e-9);
    }

    let hot = OwnedDatum::Text("hot".into());
    let hot_key = frequency_key(hot.as_datum(), SqlType::Text)?.into_vec();
    let mut row_val_li = vec![hot; 20];
    row_val_li.push(OwnedDatum::Text(
      format!("w{}", "a".repeat(40 * 1024)).into(),
    ));
    row_val_li.push(OwnedDatum::Null);
    let (resp, table_raw, col_raw, write_byte) =
      analyze_persisted(SqlType::Text, row_val_li, 1_000).await?;
    assert!(mcv_bytes(&resp.column_li[0]) <= MCV_BYTE_LIMIT);
    let table = decode_analyze_resp(&table_raw)?;
    let col = decode_analyze_resp(&col_raw)?;
    let column = &col.column_li[0];
    assert_eq!(column.row_cnt, 22);
    assert_eq!(column.null_cnt, 1);
    assert_eq!(column.ndv, 2);
    assert_eq!(column.mcv_li, vec![(hot_key.clone(), 20)]);
    assert!(mcv_bytes(column) <= MCV_BYTE_LIMIT);
    assert_eq!(table.column_li[0].mcv_li, column.mcv_li);

    let table_key = stats_key(OrgId::new(1), DatabaseId::new(2), TABLE_ID, TABLE_STAT_COL);
    let col_key = stats_key(OrgId::new(1), DatabaseId::new(2), TABLE_ID, 2);
    let expected =
      i64::try_from(table_key.len() + table_raw.len() + col_key.len() + col_raw.len())?;
    assert_eq!(write_byte, expected);

    let meta = table_meta(SqlType::Text);
    let mut catalog = StatsCatalog::new();
    catalog.insert_sample(
      TableId::new(4),
      Some(&meta),
      TableSample::decode(&table_raw)?,
    )?;
    let stat = catalog
      .col_stat(TableId::new(4), ColId::new(2))
      .ok_or("missing column stat")?;
    assert_eq!(stat.ndv, 2);
    assert!((stat.null_frac - 1.0 / 22.0).abs() < 1e-9);
    assert!((stat.selectivity_eq_bytes(&hot_key) - 20.0 / 22.0).abs() < 1e-9);

    let plan = AnalyzePlan::column(
      TABLE_ID,
      vec![ColId::new(2)],
      NonZeroU32::new(1_000).ok_or("invalid sample size")?,
    );
    let merged = merge_analyze_responses(&plan, vec![resp])?;
    assert_eq!(merged.column_li[0].mcv_li, column.mcv_li);
    assert!(mcv_bytes(&merged.column_li[0]) <= MCV_BYTE_LIMIT);
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}
