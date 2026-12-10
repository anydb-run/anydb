//! Native `REQ_TYPE_ANALYZE` responses target the table of the first task.

use std::{error, time::Instant};

use anydb_base::{KeyspaceId, TimeoutBudget, strinc};
use anydb_kv::{AnalyzeRun, CoprClient, CoprRow, CoprValue, KeyspaceCodec, KvError};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_kv_proto::tipb;
use anydb_tuple::{INDEX_PREFIX_SEP, RECORD_PREFIX_SEP, TABLE_PREFIX, encode_i64};
use hio::{MockRuntime, join};
use prost::Message as _;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Begin key of one table record prefix.
fn table_key(table_id: i64) -> Vec<u8> {
  let mut out = Vec::with_capacity(1 + 8 + 2);
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(table_id));
  out.extend_from_slice(&RECORD_PREFIX_SEP);
  out
}

/// Begin key of one table index prefix.
fn index_key(table_id: i64, index_id: i64) -> Vec<u8> {
  let mut out = Vec::with_capacity(1 + 8 + 2 + 8);
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(table_id));
  out.extend_from_slice(&INDEX_PREFIX_SEP);
  out.extend_from_slice(&encode_i64(index_id));
  out
}

/// One seeded coprocessor row.
fn row(handle: &str, col_li: Vec<CoprValue>) -> CoprRow {
  CoprRow::new(handle.as_bytes().to_vec(), col_li)
}

/// Column metadata of one analyzed column.
fn column_info(column_id: i64) -> tipb::ColumnInfo {
  tipb::ColumnInfo {
    column_id,
    tp: 0,
    collation: 0,
    column_len: 0,
    decimal: 0,
    flag: 0,
    elem_li: Vec::new(),
    default_val: Vec::new(),
    pk_handle: false,
    array: false,
  }
}

/// Column statistics request of one column.
fn column_req(column_id: i64) -> tipb::AnalyzeReq {
  tipb::AnalyzeReq {
    tp: tipb::AnalyzeType::TypeColumn as i32,
    start_ts_fallback: 1,
    flag: 0,
    time_zone_offset: 0,
    idx_req: None,
    col_req: Some(Box::new(tipb::AnalyzeColumnsReq {
      bucket_size: 256,
      sample_size: 100,
      sketch_size: 64,
      column_info_li: vec![column_info(column_id)],
      cmsketch_depth: Some(5),
      cmsketch_width: Some(2048),
      primary_column_id_li: Vec::new(),
      version: None,
      primary_prefix_column_id_li: Vec::new(),
      column_group_li: Vec::new(),
      sample_rate: None,
    })),
  }
}

/// Index statistics request over `col_cnt` index columns.
fn index_req(col_cnt: i32) -> tipb::AnalyzeReq {
  tipb::AnalyzeReq {
    tp: tipb::AnalyzeType::TypeIndex as i32,
    start_ts_fallback: 1,
    flag: 0,
    time_zone_offset: 0,
    idx_req: Some(Box::new(tipb::AnalyzeIndexReq {
      bucket_size: 256,
      num_column: col_cnt,
      cmsketch_depth: Some(5),
      cmsketch_width: Some(2048),
      sample_size: 100,
      sketch_size: 64,
      top_n_size: None,
      version: None,
    })),
    col_req: None,
  }
}

/// One `tipb.Datum` byte cell, matching the simulator's heavy-hitter encoding.
fn datum_cell(value: &str) -> Vec<u8> {
  let raw = value.as_bytes();
  let mut out = vec![(4 << 3) | 2];
  let mut len = raw.len() as u64;
  loop {
    let byte = (len & 0x7f) as u8;
    len >>= 7;
    if len == 0 {
      out.push(byte);
      break;
    }
    out.push(byte | 0x80);
  }
  out.extend_from_slice(raw);
  out
}

/// Heavy hitters of one sample collector.
fn top_n(collector: &tipb::SampleCollector) -> Vec<(Vec<u8>, u64)> {
  collector
    .cm_sketch
    .as_ref()
    .map(|sketch| {
      sketch
        .top_n_li
        .iter()
        .map(|item| (item.data.clone(), item.count))
        .collect()
    })
    .unwrap_or_default()
}

/// Dispatches one native analyze request over a logical prefix.
async fn raw_li(
  copr: &CoprClient<MockTiKvClient>,
  req: &tipb::AnalyzeReq,
  begin: &[u8],
) -> Result<Vec<Vec<u8>>, KvError> {
  let end = strinc(begin).ok_or(KvError::Coprocessor("analyze range has no successor"))?;
  let batch = copr
    .execute_analyze(AnalyzeRun {
      analyze_data: &req.encode_to_vec(),
      begin,
      end: &end,
      start_ts: 1,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
    })
    .await?;
  Ok(batch.raw_li)
}

/// Column statistics response of one request.
async fn column_resp(
  copr: &CoprClient<MockTiKvClient>,
  req: &tipb::AnalyzeReq,
  begin: &[u8],
) -> Result<tipb::AnalyzeColumnsResp, Box<dyn error::Error>> {
  let raw_li = raw_li(copr, req, begin).await?;
  let raw = raw_li.first().ok_or("analyze returned no response")?;
  Ok(tipb::AnalyzeColumnsResp::decode(raw.as_slice())?)
}

/// Index statistics response of one request.
async fn index_resp(
  copr: &CoprClient<MockTiKvClient>,
  req: &tipb::AnalyzeReq,
  begin: &[u8],
) -> Result<tipb::AnalyzeIndexResp, Box<dyn error::Error>> {
  let raw_li = raw_li(copr, req, begin).await?;
  let raw = raw_li.first().ok_or("analyze returned no response")?;
  Ok(tipb::AnalyzeIndexResp::decode(raw.as_slice())?)
}

#[test]
fn analyze_returns_each_table_own_column_stat() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    cluster.seed_table(
      1024,
      vec![
        row("r1", vec![CoprValue::Int(1), CoprValue::Text("a".into())]),
        row("r2", vec![CoprValue::Int(2), CoprValue::Text("a".into())]),
        row("r3", vec![CoprValue::Int(3), CoprValue::Null]),
      ],
    );
    cluster.seed_table(
      2048,
      vec![
        row("r4", vec![CoprValue::Int(4), CoprValue::Text("z".into())]),
        row("r5", vec![CoprValue::Int(5), CoprValue::Null]),
      ],
    );
    let copr = CoprClient::new(MockTiKvClient::new(cluster.clone(), codec));
    let req = column_req(2);
    let (first, second) = join(
      column_resp(&copr, &req, &table_key(1024)),
      column_resp(&copr, &req, &table_key(2048)),
    )
    .await;
    let first = first?;
    let second = second?;
    let missing = column_resp(&copr, &req, &table_key(4096)).await?;
    let first_collector = first
      .collector_li
      .first()
      .ok_or("missing first table collector")?;
    assert_eq!(first_collector.count, 3);
    assert_eq!(first_collector.null_count, 1);
    assert_eq!(top_n(first_collector), vec![(datum_cell("a"), 2)]);
    let second_collector = second
      .collector_li
      .first()
      .ok_or("missing second table collector")?;
    assert_eq!(second_collector.count, 2);
    assert_eq!(second_collector.null_count, 1);
    assert_eq!(top_n(second_collector), vec![(datum_cell("z"), 1)]);
    let missing_collector = missing
      .collector_li
      .first()
      .ok_or("missing tableless collector")?;
    assert_eq!(missing_collector.count, 0);
    assert_eq!(missing_collector.null_count, 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn analyze_index_counts_null_for_each_index_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    cluster.seed_table(
      512,
      vec![
        row("i1", vec![CoprValue::Text("a".into()), CoprValue::Int(1)]),
        row("i2", vec![CoprValue::Text("a".into()), CoprValue::Null]),
      ],
    );
    cluster.seed_table(
      768,
      vec![row(
        "j1",
        vec![CoprValue::Text("b".into()), CoprValue::Int(2)],
      )],
    );
    let copr = CoprClient::new(MockTiKvClient::new(cluster.clone(), codec));
    let single = index_resp(&copr, &index_req(1), &index_key(512, 1)).await?;
    let composite = index_resp(&copr, &index_req(2), &index_key(512, 1)).await?;
    let other = index_resp(&copr, &index_req(2), &index_key(768, 1)).await?;
    let single_collector = single
      .collector
      .as_deref()
      .ok_or("missing single collector")?;
    assert_eq!(single_collector.count, 2);
    assert_eq!(single_collector.null_count, 0);
    assert_eq!(top_n(single_collector), vec![(datum_cell("a"), 2)]);
    let composite_collector = composite
      .collector
      .as_deref()
      .ok_or("missing composite collector")?;
    assert_eq!(composite_collector.count, 2);
    assert_eq!(composite_collector.null_count, 1);
    let other_collector = other
      .collector
      .as_deref()
      .ok_or("missing second table collector")?;
    assert_eq!(other_collector.count, 1);
    assert_eq!(other_collector.null_count, 0);
    assert_eq!(top_n(other_collector), vec![(datum_cell("b\u{1f}2"), 1)]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn analyze_decodes_the_table_of_an_unregistered_keyspace() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.seed_table(
      1024,
      vec![row(
        "r1",
        vec![CoprValue::Int(1), CoprValue::Text("a".into())],
      )],
    );
    // The backend only needs the codec's prefix, not a keyspace entry.
    let codec = KeyspaceCodec::new(KeyspaceId::new(7)?, "anydb");
    let copr = CoprClient::new(MockTiKvClient::new(cluster, codec));
    let resp = column_resp(&copr, &column_req(2), &table_key(1024)).await?;
    let collector = resp.collector_li.first().ok_or("missing collector")?;
    assert_eq!(collector.count, 1);
    assert_eq!(top_n(collector), vec![(datum_cell("a"), 1)]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
