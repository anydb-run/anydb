//! Chunked coprocessor routing over more regions than the local cache holds.

#[path = "support/h2.rs"]
mod h2;

use std::{cell::RefCell, error, rc::Rc, thread::Builder as ThreadBuilder, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_kv::{
  CoprBatch, CoprClient, CoprOpt, CoprReq, CoprRow, CoprRun, CoprStream, CoprTask, CoprValue,
  DagPlan, ExecNode, KeyspaceCodec, KvClient, REQ_TYPE_DAG, ReadMode, TiKvTransport,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_kv_proto::{
  coprocessor, errorpb,
  metapb::{self, Peer, RegionEpoch},
  tipb,
};
use anydb_tuple::{KeyDatum, encode_memcmp, encode_value};
use h2::{H2Server, TransportCfg, open_channel, test_transport};
use hio::{IoError, MockRuntime};
use hio_trait::ErrorKind;
use hipstr::LocalHipStr;
use prost::Message;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Materializes one flat batch into owned rows for the assertions below.
fn batch_to_row_li(batch: &CoprBatch) -> Vec<CoprRow> {
  batch
    .row_li_iter()
    .map(|row| CoprRow {
      handle: row.handle.to_vec(),
      col_li: row.col_li.to_vec(),
    })
    .collect()
}

/// Shared cluster plus the bounded-cache client under test.
type BoundedClient = (MockCluster, MockTiKvClient);

const TABLE_ID: i64 = 1024;
const ROW_CNT: usize = 40;
const CACHE_CAPACITY: usize = 16;

fn handle_of(index: usize) -> Vec<u8> {
  format!("k{index:03}").into_bytes()
}

fn row_li() -> Vec<CoprRow> {
  (0..ROW_CNT)
    .map(|index| CoprRow::new(handle_of(index), vec![CoprValue::Int(index as i64)]))
    .collect()
}

/// Builds a client whose cache spans far fewer regions than the scan.
fn bounded_client(capacity: usize) -> Result<BoundedClient, Box<dyn error::Error>> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb")?;
  cluster.seed_table(TABLE_ID, row_li());
  for index in 1..ROW_CNT {
    let split = codec.pack_key(&handle_of(index));
    if cluster.split_region(&split).is_none() {
      return Err("split point missing from the region map".into());
    }
  }
  let client = MockTiKvClient::with_capacity(cluster.clone(), codec, capacity);
  Ok((cluster, client))
}

fn run<'a>(plan: &'a DagPlan, opt: CoprOpt) -> CoprRun<'a> {
  run_range(plan, opt, b"", b"")
}

fn run_range<'a>(plan: &'a DagPlan, opt: CoprOpt, begin: &'a [u8], end: &'a [u8]) -> CoprRun<'a> {
  CoprRun {
    plan,
    begin,
    end,
    start_ts: 1,
    opt,
    out_field_li: Vec::new(),
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
  }
}

fn scan_opt() -> CoprOpt {
  CoprOpt {
    paging_size: 0,
    ..CoprOpt::new()
  }
}

fn descending_plan() -> DagPlan {
  // One projected column keeps the synthetic page width equal to the schema.
  let column = tipb::ColumnInfo {
    column_id: 1,
    tp: 8,
    ..tipb::ColumnInfo::default()
  };
  let mut plan = DagPlan::index_scan(TABLE_ID, 7, vec![column], false, Vec::new());
  let ExecNode::IndexScan { desc, .. } = &mut plan.root else {
    return plan;
  };
  *desc = true;
  plan
}

fn assert_strictly_increasing(
  row_li: &[CoprRow],
  label: &str,
) -> Result<(), Box<dyn error::Error>> {
  if row_li.len() != ROW_CNT {
    return Err(format!("{label}: expected {ROW_CNT} rows, got {}", row_li.len()).into());
  }
  for pair in row_li.windows(2) {
    if pair[0].handle >= pair[1].handle {
      return Err(format!("{label}: rows are not strictly increasing").into());
    }
  }
  Ok(())
}

fn assert_strictly_decreasing(
  row_li: &[CoprRow],
  label: &str,
) -> Result<(), Box<dyn error::Error>> {
  if row_li.len() != ROW_CNT {
    return Err(format!("{label}: expected {ROW_CNT} rows, got {}", row_li.len()).into());
  }
  for pair in row_li.windows(2) {
    if pair[0].handle <= pair[1].handle {
      return Err(format!("{label}: rows are not strictly decreasing").into());
    }
  }
  Ok(())
}

#[test]
fn client_scan_crosses_more_than_the_cache() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, client) = bounded_client(CACHE_CAPACITY)?;
    let copr = CoprClient::new(client);
    let plan = DagPlan::table_scan(TABLE_ID, Vec::new());
    let batch = copr.execute(run(&plan, scan_opt())).await?;
    assert_strictly_increasing(&batch_to_row_li(&batch), "ascending client")?;
    // The cache holds 16 regions, so a 40-region scan must dispatch in chunks.
    if cluster.copr_call_li().len() < 3 {
      return Err("scan did not dispatch in bounded chunks".into());
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn client_descending_scan_keeps_strict_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, client) = bounded_client(CACHE_CAPACITY)?;
    let copr = CoprClient::new(client);
    let plan = descending_plan();
    let batch = copr.execute(run(&plan, scan_opt())).await?;
    // A descending client collects one region at a time from the highest key;
    // a stale sibling must never be replayed, so no row may repeat.
    let mut row_li = batch_to_row_li(&batch);
    assert_strictly_decreasing(&row_li, "descending client")?;
    row_li.sort_by(|left, right| left.handle.cmp(&right.handle));
    for pair in row_li.windows(2) {
      if pair[0].handle == pair[1].handle {
        return Err("descending client returned a duplicate row".into());
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

async fn drain_stream<B: KvClient + 'static>(
  stream: &mut CoprStream<B>,
) -> anydb_kv::KvResult<Vec<CoprRow>> {
  let mut row_li = Vec::new();
  while let Some(batch) = stream
    .next_page(TimeoutBudget::empty(), Instant::now())
    .await?
  {
    row_li.extend(batch_to_row_li(&batch));
  }
  Ok(row_li)
}

#[test]
fn stream_scan_crosses_more_than_the_cache() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, client) = bounded_client(CACHE_CAPACITY)?;
    let copr = CoprClient::new(client);
    let plan = DagPlan::table_scan(TABLE_ID, Vec::new());
    let mut stream = copr.open_stream(run(&plan, scan_opt()));
    let row_li = drain_stream(&mut stream).await?;
    assert_strictly_increasing(&row_li, "ascending stream")?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn stream_descending_scan_keeps_strict_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, client) = bounded_client(CACHE_CAPACITY)?;
    let copr = CoprClient::new(client);
    let plan = descending_plan();
    let mut stream = copr.open_stream(run(&plan, scan_opt()));
    let row_li = drain_stream(&mut stream).await?;
    assert_strictly_decreasing(&row_li, "descending stream")?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn descending_paging_on_one_region() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    cluster.seed_table(TABLE_ID, row_li());
    let copr = CoprClient::new(MockTiKvClient::new(cluster.clone(), codec));
    let plan = descending_plan();
    let opt = CoprOpt {
      paging_size: 5,
      ..CoprOpt::new()
    };
    let batch = copr.execute(run_range(&plan, opt, b"k000", b"z")).await?;
    assert_strictly_decreasing(&batch_to_row_li(&batch), "descending paged client")?;
    let mut stream = copr.open_stream(run_range(&plan, opt, b"k000", b"z"));
    let row_li = drain_stream(&mut stream).await?;
    assert_strictly_decreasing(&row_li, "descending paged stream")?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Encodes one physical region bound as a memcmp key for an error payload.
fn encoded_region(start: &[u8], end: &[u8], id: u64, store_id: u64) -> metapb::Region {
  let mut start_key = Vec::new();
  encode_memcmp(start, &mut start_key);
  let mut end_key = Vec::new();
  if !end.is_empty() {
    encode_memcmp(end, &mut end_key);
  }
  metapb::Region {
    id,
    start_key,
    end_key,
    region_epoch: Some(RegionEpoch {
      conf_ver: 1,
      version: 1,
    }),
    peer_li: vec![Peer {
      id: 1,
      store_id,
      role: 0,
      is_witness: false,
    }],
    encryption_meta: Vec::new(),
    is_in_flashback: false,
    flashback_start_ts: 0,
  }
}

/// Builds the `EpochNotMatch` reply that splits `[A, C)` at `B`.
fn epoch_split_response(codec: &KeyspaceCodec) -> coprocessor::Response {
  let a = codec.pack_key(b"k000");
  let b = codec.pack_key(b"k020");
  let c = codec.pack_key(b"k040");
  coprocessor::Response {
    region_error: Some(Box::new(errorpb::Error {
      epoch_not_match: Some(Box::new(errorpb::EpochNotMatch {
        current_region_li: vec![encoded_region(&a, &b, 1, 1), encoded_region(&b, &c, 2, 1)],
      })),
      ..errorpb::Error::default()
    })),
    ..coprocessor::Response::default()
  }
}

/// Builds the descending row page covered by `range`.
fn descending_page(
  codec: &KeyspaceCodec,
  range: &coprocessor::KeyRange,
) -> Result<coprocessor::Response, IoError> {
  let mut index_li: Vec<usize> = (0..ROW_CNT)
    .filter(|index| {
      let physical = codec.pack_key(&handle_of(*index));
      physical.as_slice() >= range.start.as_slice()
        && (range.end.is_empty() || physical.as_slice() < range.end.as_slice())
    })
    .collect();
  index_li.reverse();
  let mut row_data = Vec::new();
  let mut row_meta_li = Vec::with_capacity(index_li.len());
  for index in index_li {
    encode_value(&KeyDatum::Int(index as i64), &mut row_data)
      .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
    row_meta_li.push(tipb::RowMeta {
      handle: index as i64,
      length: 0,
    });
  }
  let data = tipb::SelectResponse {
    chunk_li: vec![tipb::Chunk {
      row_data,
      row_meta_li,
    }],
    ..tipb::SelectResponse::default()
  }
  .encode_to_vec();
  Ok(coprocessor::Response {
    data,
    ..coprocessor::Response::default()
  })
}

type RecordedRange = (Vec<u8>, Vec<u8>);
type DescSplitServer = (TiKvTransport, Rc<RefCell<Vec<RecordedRange>>>);
type StoreBusyServer = (TiKvTransport, Rc<RefCell<Vec<usize>>>);

fn spawn_desc_split_server(
  rt: &MockRuntime,
  codec: KeyspaceCodec,
) -> Result<DescSplitServer, Box<dyn error::Error>> {
  let (channel, server_io) = open_channel(rt)?;
  let recorded = Rc::new(RefCell::new(Vec::new()));
  let srv_recorded = Rc::clone(&recorded);
  let _srv = hio::try_spawn_local(async move {
    let mut srv = H2Server::new(server_io.clone(), server_io);
    if srv.handshake().await.is_err() {
      return;
    }
    let mut split_sent = false;
    loop {
      let Ok((stream_id, raw)) = srv.next_grpc_msg().await else {
        break;
      };
      let Ok(req) = coprocessor::Request::decode(raw.as_slice()) else {
        break;
      };
      let Some(range) = req.range_li.first().cloned() else {
        break;
      };
      srv_recorded
        .borrow_mut()
        .push((range.start.clone(), range.end.clone()));
      let resp = if split_sent {
        let Ok(resp) = descending_page(&codec, &range) else {
          break;
        };
        resp
      } else {
        split_sent = true;
        epoch_split_response(&codec)
      };
      if srv.send_head(stream_id, false).await.is_err()
        || srv.send_msg(stream_id, &resp).await.is_err()
        || srv.send_head(stream_id, true).await.is_err()
      {
        break;
      }
    }
  })
  .map_err(|_| "spawn desc split mock failed")?;
  let transport = test_transport(rt, channel, TransportCfg::new(7, 1));
  Ok((transport, recorded))
}

fn desc_split_body(use_stream: bool) -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let (transport, recorded) = spawn_desc_split_server(&rt, codec.clone())?;
    cluster.fill_cache(&mut transport.cache().borrow_mut());
    let copr = CoprClient::new(transport.client_for(codec.clone()));
    let plan = descending_plan();
    let opt = CoprOpt {
      paging_size: 0,
      ..CoprOpt::new()
    };
    let run = run_range(&plan, opt, b"k000", b"k040");
    let row_li = if use_stream {
      let mut stream = copr.open_stream(run);
      drain_stream(&mut stream).await?
    } else {
      batch_to_row_li(&copr.execute(run).await?)
    };
    assert_strictly_decreasing(
      &row_li,
      if use_stream {
        "split stream"
      } else {
        "split client"
      },
    )?;
    let recorded = recorded.borrow();
    let right = recorded.iter().position(|(start, end)| {
      start.as_slice() == codec.pack_key(b"k020").as_slice()
        && end.as_slice() == codec.pack_key(b"k040").as_slice()
    });
    let left = recorded.iter().position(|(start, end)| {
      start.as_slice() == codec.pack_key(b"k000").as_slice()
        && end.as_slice() == codec.pack_key(b"k020").as_slice()
    });
    if !matches!((right, left), (Some(right), Some(left)) if right < left) {
      return Err("the right split half was not executed before the left half".into());
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn large_stack(body: fn() -> TestResult) -> TestResult {
  ThreadBuilder::new()
    .stack_size(16 * 1024 * 1024)
    .spawn(move || body().map_err(|error| error.to_string()))
    .map_err(|error| error.to_string())?
    .join()
    .map_err(|_| String::from("test thread panicked"))?
    .map_err(|message| -> Box<dyn error::Error> { message.into() })
}

#[test]
fn client_descending_split_prefers_the_right_half() -> TestResult {
  large_stack(|| desc_split_body(false))
}

#[test]
fn stream_descending_split_prefers_the_right_half() -> TestResult {
  large_stack(|| desc_split_body(true))
}

fn spawn_store_busy_server(rt: &MockRuntime) -> Result<StoreBusyServer, Box<dyn error::Error>> {
  let (channel, server_io) = open_channel(rt)?;
  let task_cnt_li = Rc::new(RefCell::new(Vec::new()));
  let srv_task_cnt_li = Rc::clone(&task_cnt_li);
  let _srv = hio::try_spawn_local(async move {
    let mut srv = H2Server::new(server_io.clone(), server_io);
    if srv.handshake().await.is_err() {
      return;
    }
    let mut busy_sent = false;
    loop {
      let Ok((stream_id, raw)) = srv.next_grpc_msg().await else {
        break;
      };
      let Ok(req) = coprocessor::Request::decode(raw.as_slice()) else {
        break;
      };
      srv_task_cnt_li.borrow_mut().push(req.task_li.len());
      let resp = if busy_sent {
        coprocessor::Response {
          batch_response_li: req
            .task_li
            .iter()
            .map(|task| coprocessor::StoreBatchTaskResponse {
              task_id: task.task_id,
              ..coprocessor::StoreBatchTaskResponse::default()
            })
            .collect(),
          ..coprocessor::Response::default()
        }
      } else {
        busy_sent = true;
        coprocessor::Response {
          region_error: Some(Box::new(errorpb::Error {
            server_is_busy: Some(Box::new(errorpb::ServerIsBusy {
              reason: String::from("read pool busy"),
              ..errorpb::ServerIsBusy::default()
            })),
            ..errorpb::Error::default()
          })),
          ..coprocessor::Response::default()
        }
      };
      if srv.send_head(stream_id, false).await.is_err()
        || srv.send_msg(stream_id, &resp).await.is_err()
        || srv.send_head(stream_id, true).await.is_err()
      {
        break;
      }
    }
  })
  .map_err(|_| "spawn store busy mock failed")?;
  let transport = test_transport(rt, channel, TransportCfg::new(7, 1));
  Ok((transport, task_cnt_li))
}

fn store_busy_body() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let region = cluster
      .region_li()
      .first()
      .cloned()
      .ok_or("missing mock region")?;
    let (transport, task_cnt_li) = spawn_store_busy_server(&rt)?;
    cluster.fill_cache(&mut transport.cache().borrow_mut());
    let client = transport.client_for(codec.clone());
    let full = codec.pack_range(b"k000", b"k040");
    let mid = codec.pack_key(b"k020");
    let plan = DagPlan::table_scan(TABLE_ID, Vec::new());
    let req = CoprReq {
      dag_data: Rc::from(plan.to_dag_request().encode_to_vec()),
      out_field_li: Vec::new(),
      task_li: vec![
        CoprTask {
          region_id: region.id,
          store_id: region.store_id,
          range: coprocessor::KeyRange {
            start: full.start.clone(),
            end: mid.clone(),
          },
        },
        CoprTask {
          region_id: region.id,
          store_id: region.store_id,
          range: coprocessor::KeyRange {
            start: mid,
            end: full.end,
          },
        },
      ],
      desc: false,
      start_ts: 1,
      paging_size: 0,
      is_cache_enabled: false,
      cache_if_match_version: 0,
      req_type: REQ_TYPE_DAG,
      single_region: false,
      single_page: false,
      read_mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      not_fill_cache: false,
      request_source: LocalHipStr::from("external"),
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
    };
    client.coprocessor(req).await?;
    let task_cnt_li = task_cnt_li.borrow();
    assert_eq!(
      task_cnt_li.as_slice(),
      [1, 1],
      "an unconfirmed store-batch task was dropped on ServerIsBusy"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn store_batch_busy_replays_unconfirmed_task() -> TestResult {
  large_stack(store_busy_body)
}
