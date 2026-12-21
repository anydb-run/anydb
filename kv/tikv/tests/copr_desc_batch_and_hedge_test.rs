#![recursion_limit = "256"]

//! Regression tests for descending multi-region `StoreBatchTask` ordering,
//! split-retry descending preservation, multi-store fanout descending order,
//! and bounded `StaleRead` hedge / slow-replica fallback.

#[path = "copr_desc_batch_and_hedge_test/desc_order.rs"]
mod desc_order;
#[path = "copr_desc_batch_and_hedge_test/stale_hedge.rs"]
mod stale_hedge;

#[path = "../../../dev/kv_mock/tests/support/mock_pair.rs"]
mod mock;
pub mod support;

use std::{
  cell::{Cell, RefCell},
  error::Error,
  future::Future,
  net::Ipv4Addr,
  pin::Pin,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{KeyspaceId, SqlType, TimeoutBudget, TimeoutKind};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  BucketMeta, CoprBatch, CoprReq, CoprTask, CoprValue, DagPlan, GetReq, KeyspaceCodec, KvClient,
  KvError, REQ_TYPE_DAG, ReadMode, RegionMeta, RetryCfg, TiKvTransport, field_type,
};
use anydb_kv_proto::{
  coprocessor, errorpb,
  kvrpcpb::{GetResponse, HealthFeedback},
  metapb::{Peer, Region, RegionEpoch, Store},
  pdpb,
  tikvpb::{
    BatchCommandsRequest, BatchCommandsResponse, BatchReq, BatchResp, batch_req, batch_resp,
  },
  tipb,
};
use anydb_tuple::{KeyDatum, encode_memcmp, encode_value};
use hio::{
  IoError, MockRuntime, Runtime,
  buf::{AsyncReadRent, AsyncWriteRent},
  sync::mpsc,
  tcp::listen,
  time::sleep,
  try_spawn_local,
};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use mock::mock_pair;
use prost::Message;
use support::{
  FLAG_ACK, FLAG_END_HEADERS, FLAG_END_STREAM, FRAME_DATA, FRAME_HEADERS, FRAME_PING, H2Server,
  MAX_DATA, batch_copr_response, decode_batch_copr, encode_hpack_literal, grpc_payload, h2_frame,
  handshake_with_settings, read_frame, send_unary, shared_test_transport, write_raw,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type SentRangeLi = Rc<RefCell<Vec<Vec<(Vec<u8>, Vec<u8>)>>>>;
type StoreRoundLi = Rc<RefCell<Vec<Vec<u64>>>>;
type BoxedReplyFut = Pin<Box<dyn Future<Output = Vec<u8>>>>;
type UnaryHandler = Rc<dyn Fn(u32, Vec<u8>) -> BoxedReplyFut>;
type BatchHandler = Rc<dyn Fn(u32, u64, BatchReq) -> BoxedReplyFut>;
type CallLogLi = Rc<RefCell<Vec<(u64, bool)>>>;

const FRAME_WINDOW_UPDATE: u8 = 0x8;

fn stmt_budget(now: Instant, dur: Duration) -> TimeoutBudget {
  TimeoutBudget::new(Some(now + dur), None, None)
}

fn fast_retry_cfg() -> RetryCfg {
  RetryCfg {
    base_delay: Duration::from_millis(1),
    max_delay: Duration::from_millis(5),
    max_attempt: 4,
    jitter_pct: 0,
  }
}

fn peer(id: u64, store_id: u64) -> Peer {
  Peer {
    id,
    store_id,
    role: 0,
    is_witness: false,
  }
}

fn memcmp_key(raw: &[u8]) -> Vec<u8> {
  let mut out = Vec::new();
  encode_memcmp(raw, &mut out);
  out
}

fn pb_region(id: u64, start: &[u8], end: &[u8], store_id: u64, version: u64) -> Region {
  Region {
    id,
    start_key: memcmp_key(start),
    end_key: memcmp_key(end),
    region_epoch: Some(RegionEpoch {
      conf_ver: 1,
      version,
    }),
    peer_li: vec![peer(id * 10 + store_id, store_id)],
    ..Region::default()
  }
}

fn encode_int_rows(val_li: &[i64]) -> Vec<u8> {
  let mut row_data = Vec::new();
  let mut row_meta_li = Vec::with_capacity(val_li.len());
  for &val in val_li {
    encode_value(&KeyDatum::Int(val), &mut row_data).expect("encode int");
    row_meta_li.push(tipb::RowMeta {
      handle: val,
      length: 0,
    });
  }
  tipb::SelectResponse {
    chunk_li: vec![tipb::Chunk {
      row_data,
      row_meta_li,
    }],
    ..tipb::SelectResponse::default()
  }
  .encode_to_vec()
}

fn epoch_not_match(region_li: Vec<Region>) -> errorpb::Error {
  errorpb::Error {
    epoch_not_match: Some(Box::new(errorpb::EpochNotMatch {
      current_region_li: region_li,
    })),
    ..errorpb::Error::default()
  }
}

fn data_not_ready_err(region_id: u64) -> errorpb::Error {
  errorpb::Error {
    data_is_not_ready: Some(Box::new(errorpb::DataIsNotReady {
      region_id,
      peer_id: 0,
      safe_ts: 1,
    })),
    ..errorpb::Error::default()
  }
}

fn make_desc_copr_req(task_li: Vec<CoprTask>) -> CoprReq {
  let plan = DagPlan::table_scan(1024, Vec::new()).with_desc();
  CoprReq {
    dag_data: Rc::from(plan.to_dag_request().encode_to_vec()),
    out_field_li: vec![field_type(SqlType::Int8)],
    task_li,
    desc: true,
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
  }
}

fn seed_three_regions(transport: &TiKvTransport, codec: &KeyspaceCodec) -> Vec<CoprTask> {
  let bound_li = [
    (1_u64, codec.prefix().to_vec(), codec.pack_key(b"g")),
    (2_u64, codec.pack_key(b"g"), codec.pack_key(b"m")),
    (3_u64, codec.pack_key(b"m"), codec.end_key().to_vec()),
  ];
  let mut task_li = Vec::with_capacity(bound_li.len());
  let mut cache = transport.cache().borrow_mut();
  for (id, start, end) in bound_li {
    let p = peer(id, 1);
    cache.insert(RegionMeta {
      id,
      start_key: start.clone(),
      end_key: end.clone(),
      epoch: RegionEpoch {
        conf_ver: 1,
        version: 1,
      },
      leader: Some(p),
      peer_li: vec![p],
      term: 1,
      store_id: 1,
      bucket: None,
      context_cache: Default::default(),
    });
    task_li.push(CoprTask {
      region_id: id,
      store_id: 1,
      range: coprocessor::KeyRange { start, end },
    });
  }
  task_li
}

fn extract_i64_li(batch: &CoprBatch) -> Vec<i64> {
  batch
    .row_li_iter()
    .filter_map(|row| row.col_li.first().and_then(CoprValue::as_i64))
    .collect()
}

fn handle_pd_store(raw: &[u8]) -> Option<pdpb::GetStoreResponse> {
  let store_req = pdpb::GetStoreRequest::decode(raw).ok()?;
  Some(pdpb::GetStoreResponse {
    header: Some(pdpb::ResponseHeader {
      cluster_id: 7,
      error: None,
    }),
    store: Some(Store {
      id: store_req.store_id,
      address: String::from("test://bootstrap"),
      ..Store::default()
    }),
  })
}

fn unary_frame_bytes<M: Message>(stream_id: u32, msg: &M) -> Vec<u8> {
  let mut head = vec![0x88];
  encode_hpack_literal(&mut head, b"content-type", b"application/grpc");
  let mut trailer = Vec::new();
  encode_hpack_literal(&mut trailer, b"grpc-status", b"0");
  let payload = grpc_payload(msg);
  let mut out = h2_frame(FRAME_HEADERS, FLAG_END_HEADERS, stream_id, &head);
  for chunk in payload.chunks(MAX_DATA) {
    out.extend_from_slice(&h2_frame(FRAME_DATA, 0, stream_id, chunk));
  }
  out.extend_from_slice(&h2_frame(
    FRAME_HEADERS,
    FLAG_END_HEADERS | FLAG_END_STREAM,
    stream_id,
    &trailer,
  ));
  out
}

fn stream_data_frame_bytes<M: Message>(stream_id: u32, msg: &M) -> Vec<u8> {
  let payload = grpc_payload(msg);
  let mut out = Vec::new();
  for chunk in payload.chunks(MAX_DATA) {
    out.extend_from_slice(&h2_frame(FRAME_DATA, 0, stream_id, chunk));
  }
  out
}

fn copr_batch_frame(stream_id: u32, req_id: u64, resp: coprocessor::Response) -> Vec<u8> {
  stream_data_frame_bytes(stream_id, &batch_copr_response(req_id, resp))
}

async fn run_h2_mock_loop<Rx: AsyncReadRent, Tx: AsyncWriteRent + 'static>(
  mut rx: Rx,
  mut tx: Tx,
  on_unary: UnaryHandler,
  on_batch: BatchHandler,
) {
  if handshake_with_settings(&mut rx, &mut tx, &[])
    .await
    .is_err()
  {
    return;
  }
  let (out_tx, mut out_rx) = mpsc::channel::<Vec<u8>>(4096);
  let _writer = try_spawn_local(async move {
    while let Some(raw) = out_rx.recv().await {
      if write_raw(&mut tx, &raw).await.is_err() {
        break;
      }
    }
    Ok::<(), IoError>(())
  });

  let mut data_map: HashMap<u32, Vec<u8>> = HashMap::new();
  let mut end_stream_map: HashMap<u32, bool> = HashMap::new();
  let mut opened_stream_set: HashSet<u32> = HashSet::new();

  loop {
    let Ok((kind, flag, id, payload)) = read_frame(&mut rx).await else {
      break;
    };
    match kind {
      FRAME_HEADERS if id != 0 => {
        if flag & FLAG_END_STREAM != 0 {
          end_stream_map.insert(id, true);
        } else {
          end_stream_map.entry(id).or_insert(false);
        }
      }
      FRAME_DATA if id != 0 => {
        if !payload.is_empty() {
          let win = u32::try_from(payload.len())
            .unwrap_or(u32::MAX)
            .to_be_bytes();
          let mut wu = h2_frame(FRAME_WINDOW_UPDATE, 0, 0, &win);
          wu.extend_from_slice(&h2_frame(FRAME_WINDOW_UPDATE, 0, id, &win));
          let _ = out_tx.send(wu).await;
        }
        let is_unary = flag & FLAG_END_STREAM != 0;
        if is_unary {
          end_stream_map.insert(id, true);
        }
        let buf = data_map.entry(id).or_default();
        buf.extend_from_slice(&payload);
        while buf.len() >= 5 {
          let msg_len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
          if buf.len() < 5 + msg_len {
            break;
          }
          let msg_raw = buf[5..5 + msg_len].to_vec();
          buf.drain(..5 + msg_len);
          if let Some(store_resp) = handle_pd_store(&msg_raw) {
            let _ = out_tx.send(unary_frame_bytes(id, &store_resp)).await;
            continue;
          }
          if *end_stream_map.get(&id).unwrap_or(&false) {
            let on_unary = Rc::clone(&on_unary);
            let out_tx = out_tx.clone();
            let _ = try_spawn_local(async move {
              let frame = on_unary(id, msg_raw).await;
              let _ = out_tx.send(frame).await;
            });
            continue;
          }
          if opened_stream_set.insert(id) {
            let mut head = vec![0x88];
            encode_hpack_literal(&mut head, b"content-type", b"application/grpc");
            let _ = out_tx
              .send(h2_frame(FRAME_HEADERS, FLAG_END_HEADERS, id, &head))
              .await;
          }
          let Ok(batch_req) = BatchCommandsRequest::decode(msg_raw.as_slice()) else {
            continue;
          };
          for (req, req_id) in batch_req
            .request_li
            .into_iter()
            .zip(batch_req.request_id_li)
          {
            let on_batch = Rc::clone(&on_batch);
            let out_tx = out_tx.clone();
            let _ = try_spawn_local(async move {
              let frame = on_batch(id, req_id, req).await;
              let _ = out_tx.send(frame).await;
            });
          }
        }
      }
      FRAME_PING if flag & FLAG_ACK == 0 => {
        let _ = out_tx
          .send(h2_frame(FRAME_PING, FLAG_ACK, 0, &payload))
          .await;
      }
      _ => {}
    }
  }
}

/// Concurrent H2 mock server over `MockIo` supporting both unary RPCs and
/// multiplexed `BatchCommands` streams without blocking on slow handlers.
fn spawn_concurrent_mock_transport(
  rt: &MockRuntime,
  on_unary: UnaryHandler,
  on_batch: BatchHandler,
) -> TestResult<TiKvTransport> {
  let (client_io, server_io) = mock_pair(rt)?;
  let channel = GrpcChannel::from_split("mock", client_io.clone(), client_io, H2Cfg::default())?;
  try_spawn_local(async move {
    run_h2_mock_loop(server_io.clone(), server_io, on_unary, on_batch).await;
  })
  .map_err(|_| "spawn concurrent mock transport failed")?;
  Ok(shared_test_transport(channel, 7))
}

/// Concurrent H2 mock server over loopback TCP on `Runtime` for real-clock
/// latency / hedge-window assertions.
async fn spawn_concurrent_tcp_transport(
  on_unary: UnaryHandler,
  on_batch: BatchHandler,
) -> TestResult<TiKvTransport> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
  let addr = listener.local_addr()?;
  try_spawn_local(async move {
    while let Ok((stream, _)) = listener.accept().await {
      let _ = stream.set_nodelay(true);
      let (rx, tx) = stream.into_split();
      let on_unary = Rc::clone(&on_unary);
      let on_batch = Rc::clone(&on_batch);
      let _ = try_spawn_local(async move {
        run_h2_mock_loop(rx, tx, on_unary, on_batch).await;
      });
    }
  })
  .map_err(|_| "spawn concurrent tcp transport failed")?;
  let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default()).await?;
  Ok(shared_test_transport(channel, 7))
}

fn spawn_desc_single_store_split_server(
  rt: &MockRuntime,
  codec: KeyspaceCodec,
  split_head: bool,
  with_bucket: bool,
) -> TestResult<(TiKvTransport, SentRangeLi)> {
  let sent_range_li: SentRangeLi = Rc::new(RefCell::new(Vec::new()));
  let srv_range_li = Rc::clone(&sent_range_li);
  let round = Rc::new(Cell::new(0_usize));
  let on_batch: BatchHandler = Rc::new(move |stream_id, req_id, item| {
    let srv_range_li = Rc::clone(&srv_range_li);
    let round = Rc::clone(&round);
    let codec = codec.clone();
    Box::pin(async move {
      let Some(batch_req::Cmd::Coprocessor(req)) = item.cmd else {
        return Vec::new();
      };
      let next_round = round.get().saturating_add(1);
      round.set(next_round);
      let mut round_range_li = Vec::with_capacity(1 + req.task_li.len());
      round_range_li.push((req.range_li[0].start.clone(), req.range_li[0].end.clone()));
      for task in &req.task_li {
        round_range_li.push((task.range_li[0].start.clone(), task.range_li[0].end.clone()));
      }
      srv_range_li.borrow_mut().push(round_range_li);

      let resp = if next_round == 1 && !split_head {
        // Descending order on round 1:
        //   main [m, end) -> [6, 5]
        //   task_li[0] [g, m) -> splits into r20 [g, j) and r21 [j, m)
        //   task_li[1] [prefix, g) -> [2, 1] (replied before task_li[0]!)
        let mut r20 = pb_region(20, &codec.pack_key(b"g"), &codec.pack_key(b"j"), 1, 2);
        let mut r21 = pb_region(21, &codec.pack_key(b"j"), &codec.pack_key(b"m"), 1, 2);
        if with_bucket {
          // Only bucket boundaries are set via cache after round 1 or via BucketVersionNotMatch,
          // so return split regions first and let test seed/update buckets if requested.
          r20.region_epoch = Some(RegionEpoch {
            conf_ver: 1,
            version: 2,
          });
          r21.region_epoch = Some(RegionEpoch {
            conf_ver: 1,
            version: 2,
          });
        }
        coprocessor::Response {
          data: encode_int_rows(&[6, 5]),
          batch_response_li: vec![
            coprocessor::StoreBatchTaskResponse {
              task_id: req.task_li[1].task_id,
              data: encode_int_rows(&[2, 1]),
              ..coprocessor::StoreBatchTaskResponse::default()
            },
            coprocessor::StoreBatchTaskResponse {
              task_id: req.task_li[0].task_id,
              region_error: Some(Box::new(epoch_not_match(vec![r20, r21]))),
              ..coprocessor::StoreBatchTaskResponse::default()
            },
          ],
          ..coprocessor::Response::default()
        }
      } else if next_round == 1 && split_head {
        // Main head [m, end) splits into r30 [m, p) and r31 [p, end), while
        // task_li[0] [g, m) -> [4, 3] and task_li[1] [prefix, g) -> [2, 1] succeed.
        let r30 = pb_region(30, &codec.pack_key(b"m"), &codec.pack_key(b"p"), 1, 2);
        let r31 = pb_region(31, &codec.pack_key(b"p"), codec.end_key(), 1, 2);
        coprocessor::Response {
          region_error: Some(Box::new(epoch_not_match(vec![r30, r31]))),
          batch_response_li: vec![
            coprocessor::StoreBatchTaskResponse {
              task_id: req.task_li[1].task_id,
              data: encode_int_rows(&[2, 1]),
              ..coprocessor::StoreBatchTaskResponse::default()
            },
            coprocessor::StoreBatchTaskResponse {
              task_id: req.task_li[0].task_id,
              data: encode_int_rows(&[4, 3]),
              ..coprocessor::StoreBatchTaskResponse::default()
            },
          ],
          ..coprocessor::Response::default()
        }
      } else if !split_head {
        // Round 2: descending split pieces of [g, m): [j, m) -> [4], [g, j) -> [3].
        coprocessor::Response {
          data: encode_int_rows(&[4]),
          batch_response_li: vec![coprocessor::StoreBatchTaskResponse {
            task_id: req.task_li[0].task_id,
            data: encode_int_rows(&[3]),
            ..coprocessor::StoreBatchTaskResponse::default()
          }],
          ..coprocessor::Response::default()
        }
      } else {
        // Round 2: descending split pieces of [m, end): [p, end) -> [6], [m, p) -> [5].
        coprocessor::Response {
          data: encode_int_rows(&[6]),
          batch_response_li: vec![coprocessor::StoreBatchTaskResponse {
            task_id: req.task_li[0].task_id,
            data: encode_int_rows(&[5]),
            ..coprocessor::StoreBatchTaskResponse::default()
          }],
          ..coprocessor::Response::default()
        }
      };
      copr_batch_frame(stream_id, req_id, resp)
    })
  });
  let on_unary: UnaryHandler = Rc::new(|_, _| Box::pin(async { Vec::new() }));
  let transport = spawn_concurrent_mock_transport(rt, on_unary, on_batch)?;
  Ok((transport, sent_range_li))
}
