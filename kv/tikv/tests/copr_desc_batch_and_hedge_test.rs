//! Regression tests for descending multi-region `StoreBatchTask` ordering,
//! split-retry descending preservation, multi-store fanout descending order,
//! and bounded `StaleRead` hedge / slow-replica fallback.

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
  MAX_DATA, encode_hpack_literal, grpc_payload, h2_frame, handshake_with_settings, read_frame,
  send_unary, shared_test_transport, write_raw,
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
  let on_unary: UnaryHandler = Rc::new(move |stream_id, raw| {
    let srv_range_li = Rc::clone(&srv_range_li);
    let round = Rc::clone(&round);
    let codec = codec.clone();
    Box::pin(async move {
      let Ok(req) = coprocessor::Request::decode(raw.as_slice()) else {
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
      unary_frame_bytes(stream_id, &resp)
    })
  });
  let on_batch: BatchHandler = Rc::new(|_, _, _| Box::pin(async { Vec::new() }));
  let transport = spawn_concurrent_mock_transport(rt, on_unary, on_batch)?;
  Ok((transport, sent_range_li))
}

#[test]
fn desc_single_store_coalesces_and_split_retry_preserves_descending_order() -> TestResult {
  for split_head in [false, true] {
    let rt = MockRuntime::new()?;
    rt.block_on(async {
      let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
      let (transport, sent_range_li) =
        spawn_desc_single_store_split_server(&rt, codec.clone(), split_head, false)?;
      let task_li = seed_three_regions(&transport, &codec);
      let client = transport
        .client_for(codec.clone())
        .with_retry_cfg(fast_retry_cfg());
      // Scramble input task order to verify descending ordering before store batching.
      let req = make_desc_copr_req(vec![
        task_li[0].clone(),
        task_li[2].clone(),
        task_li[1].clone(),
      ]);
      let batch = client.coprocessor(req).await?;
      assert_eq!(extract_i64_li(&batch), vec![6, 5, 4, 3, 2, 1]);

      let recorded = sent_range_li.borrow();
      assert_eq!(recorded.len(), 2, "must complete in two batched Store RPCs");
      assert_eq!(
        recorded[0],
        vec![
          (codec.pack_key(b"m"), codec.end_key().to_vec()),
          (codec.pack_key(b"g"), codec.pack_key(b"m")),
          (codec.prefix().to_vec(), codec.pack_key(b"g")),
        ],
        "round 1 batch must be ordered in strict descending range order"
      );
      if split_head {
        assert_eq!(
          recorded[1],
          vec![
            (codec.pack_key(b"p"), codec.end_key().to_vec()),
            (codec.pack_key(b"m"), codec.pack_key(b"p")),
          ],
          "round 2 must retry split head pieces in descending order"
        );
      } else {
        assert_eq!(
          recorded[1],
          vec![
            (codec.pack_key(b"j"), codec.pack_key(b"m")),
            (codec.pack_key(b"g"), codec.pack_key(b"j")),
          ],
          "round 2 must retry split middle pieces in descending order"
        );
      }
      Ok::<_, Box<dyn Error>>(())
    })?;
  }
  Ok(())
}

#[test]
fn desc_store_batch_with_buckets_orders_sub_ranges_descending() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
    let sent_range_li: SentRangeLi = Rc::new(RefCell::new(Vec::new()));
    let srv_range_li = Rc::clone(&sent_range_li);
    let on_unary: UnaryHandler = Rc::new(move |stream_id, raw| {
      let srv_range_li = Rc::clone(&srv_range_li);
      Box::pin(async move {
        let Ok(req) = coprocessor::Request::decode(raw.as_slice()) else {
          return Vec::new();
        };
        let mut range_li = vec![(req.range_li[0].start.clone(), req.range_li[0].end.clone())];
        for task in &req.task_li {
          range_li.push((task.range_li[0].start.clone(), task.range_li[0].end.clone()));
        }
        srv_range_li.borrow_mut().push(range_li);

        let resp = coprocessor::Response {
          data: encode_int_rows(&[6]),
          batch_response_li: vec![
            coprocessor::StoreBatchTaskResponse {
              task_id: req.task_li[0].task_id,
              data: encode_int_rows(&[5]),
              ..coprocessor::StoreBatchTaskResponse::default()
            },
            coprocessor::StoreBatchTaskResponse {
              task_id: req.task_li[1].task_id,
              data: encode_int_rows(&[4]),
              ..coprocessor::StoreBatchTaskResponse::default()
            },
            coprocessor::StoreBatchTaskResponse {
              task_id: req.task_li[2].task_id,
              data: encode_int_rows(&[3, 2, 1]),
              ..coprocessor::StoreBatchTaskResponse::default()
            },
          ],
          ..coprocessor::Response::default()
        };
        unary_frame_bytes(stream_id, &resp)
      })
    });
    let on_batch: BatchHandler = Rc::new(|_, _, _| Box::pin(async { Vec::new() }));
    let transport = spawn_concurrent_mock_transport(&rt, on_unary, on_batch)?;

    // Seed two regions on Store 1, with Region 2 holding 3 bucket sub-ranges:
    // [g, i), [i, k), [k, m).
    let r1_start = codec.prefix().to_vec();
    let r1_end = codec.pack_key(b"g");
    let r2_start = codec.pack_key(b"g");
    let r2_end = codec.pack_key(b"m");
    let b_i = codec.pack_key(b"i");
    let b_k = codec.pack_key(b"k");
    {
      let mut cache = transport.cache().borrow_mut();
      let p1 = peer(1, 1);
      cache.insert(RegionMeta {
        id: 1,
        start_key: r1_start.clone(),
        end_key: r1_end.clone(),
        epoch: RegionEpoch {
          conf_ver: 1,
          version: 1,
        },
        leader: Some(p1),
        peer_li: vec![p1],
        term: 1,
        store_id: 1,
        bucket: None,
      });
      let p2 = peer(2, 1);
      cache.insert(RegionMeta {
        id: 2,
        start_key: r2_start.clone(),
        end_key: r2_end.clone(),
        epoch: RegionEpoch {
          conf_ver: 1,
          version: 1,
        },
        leader: Some(p2),
        peer_li: vec![p2],
        term: 1,
        store_id: 1,
        bucket: Some(BucketMeta {
          version: 1,
          key_li: vec![r2_start.clone(), b_i.clone(), b_k.clone(), r2_end.clone()],
        }),
      });
    }
    let task_li = vec![
      CoprTask {
        region_id: 1,
        store_id: 1,
        range: coprocessor::KeyRange {
          start: r1_start.clone(),
          end: r1_end.clone(),
        },
      },
      CoprTask {
        region_id: 2,
        store_id: 1,
        range: coprocessor::KeyRange {
          start: r2_start.clone(),
          end: r2_end.clone(),
        },
      },
    ];
    let client = transport.client_for(codec);
    let batch = client.coprocessor(make_desc_copr_req(task_li)).await?;
    assert_eq!(extract_i64_li(&batch), vec![6, 5, 4, 3, 2, 1]);
    let recorded = sent_range_li.borrow();
    assert_eq!(recorded.len(), 1, "must coalesce into one StoreBatch RPC");
    assert_eq!(
      recorded[0],
      vec![
        (b_k.clone(), r2_end),
        (b_i.clone(), b_k),
        (r2_start, b_i),
        (r1_start, r1_end),
      ],
      "bucket sub-ranges must be dispatched in strict descending order"
    );
    Ok::<_, Box<dyn Error>>(())
  })?;
  Ok(())
}

#[test]
fn desc_multi_store_split_fanout_preserves_descending_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
    let store_round_li: StoreRoundLi = Rc::new(RefCell::new(Vec::new()));
    let srv_round_li = Rc::clone(&store_round_li);
    let round1_done = Rc::new(Cell::new(false));
    let codec_srv = codec.clone();

    let (client_io, server_io) = mock_pair(&rt)?;
    let channel = GrpcChannel::from_split("mock", client_io.clone(), client_io, H2Cfg::default())?;
    let _srv = try_spawn_local(async move {
      let mut srv = H2Server::new(server_io.clone(), server_io);
      if srv.handshake().await.is_err() {
        return;
      }
      let mut round2_pending: Vec<(u32, u64)> = Vec::new();
      loop {
        let Ok((stream_id, raw)) = srv.next_grpc_msg().await else {
          break;
        };
        if let Some(store_resp) = handle_pd_store(&raw) {
          if send_unary(&mut srv, stream_id, &store_resp).await.is_err() {
            break;
          }
          continue;
        }
        let Ok(req) = coprocessor::Request::decode(raw.as_slice()) else {
          break;
        };
        let store_id = req
          .context
          .as_ref()
          .and_then(|ctx| ctx.peer)
          .map_or(0, |p| p.store_id);
        if !round1_done.get() {
          round1_done.set(true);
          srv_round_li.borrow_mut().push(vec![store_id]);
          // Descending round 1 on Store 1:
          //   Head [m, end) splits into r30 [m, p) on Store 2 and r31 [p, end) on Store 3.
          //   Task 1 [g, m) moves to Store 4.
          //   Task 2 [prefix, g) succeeds on Store 1 ([2, 1]).
          let r30 = pb_region(
            30,
            &codec_srv.pack_key(b"m"),
            &codec_srv.pack_key(b"p"),
            2,
            2,
          );
          let r31 = pb_region(31, &codec_srv.pack_key(b"p"), codec_srv.end_key(), 3, 2);
          let r20 = pb_region(
            20,
            &codec_srv.pack_key(b"g"),
            &codec_srv.pack_key(b"m"),
            4,
            2,
          );
          let resp = coprocessor::Response {
            region_error: Some(Box::new(epoch_not_match(vec![r30, r31]))),
            batch_response_li: vec![
              coprocessor::StoreBatchTaskResponse {
                task_id: req.task_li[1].task_id,
                data: encode_int_rows(&[2, 1]),
                ..coprocessor::StoreBatchTaskResponse::default()
              },
              coprocessor::StoreBatchTaskResponse {
                task_id: req.task_li[0].task_id,
                region_error: Some(Box::new(epoch_not_match(vec![r20]))),
                ..coprocessor::StoreBatchTaskResponse::default()
              },
            ],
            ..coprocessor::Response::default()
          };
          if send_unary(&mut srv, stream_id, &resp).await.is_err() {
            break;
          }
          continue;
        }

        round2_pending.push((stream_id, store_id));
        if round2_pending.len() == 3 {
          // Reply in ascending store_id order (Store 2 -> Store 3 -> Store 4) so
          // `JoinGuard::join_next()` receives out-of-order completions.
          round2_pending.sort_by_key(|item| item.1);
          let store_li: Vec<u64> = round2_pending.iter().map(|item| item.1).collect();
          srv_round_li.borrow_mut().push(store_li);
          for (sid, store) in round2_pending.drain(..) {
            let data = match store {
              3 => encode_int_rows(&[6]),
              2 => encode_int_rows(&[5]),
              4 => encode_int_rows(&[4, 3]),
              _ => encode_int_rows(&[]),
            };
            let resp = coprocessor::Response {
              data,
              ..coprocessor::Response::default()
            };
            if send_unary(&mut srv, sid, &resp).await.is_err() {
              return;
            }
          }
        }
      }
    })
    .map_err(|_| "spawn desc multi-store split server failed")?;
    let transport = shared_test_transport(channel, 7);
    let task_li = seed_three_regions(&transport, &codec);
    let client = transport.client_for(codec).with_retry_cfg(fast_retry_cfg());
    let batch = client.coprocessor(make_desc_copr_req(task_li)).await?;
    assert_eq!(extract_i64_li(&batch), vec![6, 5, 4, 3, 2, 1]);

    let round_li = store_round_li.borrow();
    assert_eq!(round_li.len(), 2);
    assert_eq!(round_li[0], vec![1]);
    assert_eq!(round_li[1], vec![2, 3, 4]);
    Ok::<_, Box<dyn Error>>(())
  })?;
  Ok(())
}

fn seed_three_peer_region(
  transport: &TiKvTransport,
  codec: &KeyspaceCodec,
  leader_store: u64,
  follower_a: u64,
  follower_b: u64,
) -> RegionMeta {
  let p_leader = peer(101, leader_store);
  let p_a = peer(102, follower_a);
  let p_b = peer(103, follower_b);
  let meta = RegionMeta {
    id: 1,
    start_key: codec.prefix().to_vec(),
    end_key: codec.end_key().to_vec(),
    epoch: RegionEpoch {
      conf_ver: 1,
      version: 1,
    },
    leader: Some(p_leader),
    peer_li: vec![p_leader, p_a, p_b],
    term: 1,
    store_id: leader_store,
    bucket: None,
  };
  transport.cache().borrow_mut().insert(meta.clone());
  meta
}

#[test]
fn stale_read_hedges_slow_replica_and_keeps_fast_path_unamplified() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
    let call_log_li: CallLogLi = Rc::new(RefCell::new(Vec::new()));
    let srv_log = Rc::clone(&call_log_li);
    let slow_store = Rc::new(Cell::new(2_u64));
    let slow_all = Rc::new(Cell::new(false));
    let srv_slow = Rc::clone(&slow_store);
    let srv_slow_all = Rc::clone(&slow_all);

    let on_unary: UnaryHandler = Rc::new(move |stream_id, raw| {
      let srv_log = Rc::clone(&srv_log);
      let srv_slow = Rc::clone(&srv_slow);
      let srv_slow_all = Rc::clone(&srv_slow_all);
      Box::pin(async move {
        let Ok(req) = coprocessor::Request::decode(raw.as_slice()) else {
          return Vec::new();
        };
        let ctx = req.context.as_ref();
        let store_id = ctx.and_then(|c| c.peer).map_or(0, |p| p.store_id);
        let stale_flag = ctx.is_some_and(|c| c.stale_read);
        srv_log.borrow_mut().push((store_id, stale_flag));
        if srv_slow_all.get() || store_id == srv_slow.get() {
          sleep(Duration::from_millis(80)).await;
        }
        let resp = coprocessor::Response {
          data: encode_int_rows(&[42]),
          ..coprocessor::Response::default()
        };
        unary_frame_bytes(stream_id, &resp)
      })
    });
    let batch_log = Rc::clone(&call_log_li);
    let batch_slow = Rc::clone(&slow_store);
    let on_batch: BatchHandler = Rc::new(move |stream_id, req_id, req| {
      let batch_log = Rc::clone(&batch_log);
      let batch_slow = Rc::clone(&batch_slow);
      Box::pin(async move {
        let Some(batch_req::Cmd::Get(get_req)) = req.cmd else {
          return Vec::new();
        };
        let ctx = get_req.context.as_ref();
        let store_id = ctx.and_then(|c| c.peer).map_or(0, |p| p.store_id);
        let stale_flag = ctx.is_some_and(|c| c.stale_read);
        batch_log.borrow_mut().push((store_id, stale_flag));
        if store_id == batch_slow.get() {
          sleep(Duration::from_millis(80)).await;
        }
        let resp = BatchResp {
          cmd: Some(batch_resp::Cmd::Get(GetResponse {
            value: b"stale-val".to_vec(),
            ..GetResponse::default()
          })),
        };
        let batch_resp = BatchCommandsResponse {
          response_li: vec![resp],
          request_id_li: vec![req_id],
          ..BatchCommandsResponse::default()
        };
        stream_data_frame_bytes(stream_id, &batch_resp)
      })
    });

    let transport = spawn_concurrent_tcp_transport(on_unary, on_batch).await?;
    let meta = seed_three_peer_region(&transport, &codec, 1, 2, 3);
    let client = transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg());

    // 1. Slow follower on Store 2 triggers backup hedge on Store 3 for `get` (StaleRead).
    let start = Instant::now();
    let val_li = client
      .get(GetReq {
        key_li: vec![b"k1".to_vec()],
        ts: 100,
        mode: ReadMode::StaleRead,
        budget: stmt_budget(start, Duration::from_secs(2)),
        now: start,
        request_source: None,
      })
      .await?;
    let elapsed = start.elapsed();
    assert_eq!(val_li, vec![Some(b"stale-val".to_vec())]);
    assert!(
      elapsed < Duration::from_millis(60),
      "hedged get should finish well before 80ms slow store, took {elapsed:?}"
    );
    {
      let log = call_log_li.borrow();
      assert_eq!(log.len(), 2, "must send primary + 1 hedged backup");
      assert_ne!(log[0].0, log[1].0, "backup must target a different store");
      assert!(
        log.iter().all(|item| item.1),
        "stale_read flag must stay true"
      );
    }

    // 2. Slow follower triggers backup hedge for `coprocessor` (StaleRead, busy_threshold_ms=5).
    call_log_li.borrow_mut().clear();
    let plan = DagPlan::table_scan(1024, Vec::new());
    let mut copr_req = CoprReq {
      dag_data: Rc::from(plan.to_dag_request().encode_to_vec()),
      out_field_li: vec![field_type(SqlType::Int8)],
      task_li: vec![CoprTask {
        region_id: meta.id,
        store_id: meta.store_id,
        range: coprocessor::KeyRange {
          start: codec.prefix().to_vec(),
          end: codec.end_key().to_vec(),
        },
      }],
      desc: false,
      start_ts: 100,
      paging_size: 0,
      is_cache_enabled: false,
      cache_if_match_version: 0,
      req_type: REQ_TYPE_DAG,
      single_region: true,
      single_page: false,
      read_mode: ReadMode::StaleRead,
      busy_threshold_ms: 5,
      not_fill_cache: false,
      request_source: LocalHipStr::from("external"),
      budget: stmt_budget(Instant::now(), Duration::from_secs(2)),
      now: Instant::now(),
    };
    let start_copr = Instant::now();
    // Next round-robin cursor hits Store 3 first, so mark Store 3 slow to trigger hedge to Store 2.
    slow_store.set(3);
    let copr_batch = client.coprocessor(copr_req.clone()).await?;
    assert_eq!(extract_i64_li(&copr_batch), vec![42]);
    assert!(start_copr.elapsed() < Duration::from_millis(60));
    {
      let log = call_log_li.borrow();
      assert_eq!(
        log.len(),
        2,
        "slow primary copr must launch 1 hedged backup"
      );
      assert_ne!(log[0].0, log[1].0);
      assert!(
        log.iter().all(|item| item.1),
        "coprocessor hedge must preserve stale_read=true"
      );
    }

    // 3. Fast path: when no store stalls, hedge must NOT fire (1 RPC only).
    call_log_li.borrow_mut().clear();
    slow_store.set(999);
    copr_req.busy_threshold_ms = 20;
    copr_req.budget = stmt_budget(Instant::now(), Duration::from_secs(2));
    let fast_batch = client.coprocessor(copr_req.clone()).await?;
    assert_eq!(extract_i64_li(&fast_batch), vec![42]);
    assert_eq!(
      call_log_li.borrow().len(),
      1,
      "fast primary must not launch a backup hedge RPC"
    );

    // 4. Tight budget guard: remaining budget <= hedge_delay must not launch a hedge.
    call_log_li.borrow_mut().clear();
    slow_all.set(true);
    copr_req.busy_threshold_ms = 50;
    let tight_now = Instant::now();
    copr_req.now = tight_now;
    copr_req.budget = stmt_budget(tight_now, Duration::from_millis(15));
    let err = client
      .coprocessor(copr_req)
      .await
      .expect_err("tight budget should time out on slow store without hedging");
    assert_eq!(err.timeout_kind(), Some(TimeoutKind::Statement));
    assert_eq!(
      call_log_li.borrow().len(),
      1,
      "tight budget <= hedge_delay must not amplify RPCs"
    );
    Ok::<_, Box<dyn Error>>(())
  })?;
  Ok(())
}

#[test]
fn stale_read_falls_back_on_data_not_ready_and_avoids_slow_health_score() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
    let unready_store = Rc::new(Cell::new(2_u64));
    let unready_all = Rc::new(Cell::new(false));
    let emit_slow_feedback = Rc::new(Cell::new(false));
    let seen_store_li: Rc<RefCell<Vec<u64>>> = Rc::new(RefCell::new(Vec::new()));

    let srv_unready = Rc::clone(&unready_store);
    let srv_all = Rc::clone(&unready_all);
    let srv_seen = Rc::clone(&seen_store_li);
    let on_unary: UnaryHandler = Rc::new(move |stream_id, raw| {
      let srv_unready = Rc::clone(&srv_unready);
      let srv_all = Rc::clone(&srv_all);
      let srv_seen = Rc::clone(&srv_seen);
      Box::pin(async move {
        let Ok(req) = coprocessor::Request::decode(raw.as_slice()) else {
          return Vec::new();
        };
        let store_id = req
          .context
          .as_ref()
          .and_then(|c| c.peer)
          .map_or(0, |p| p.store_id);
        srv_seen.borrow_mut().push(store_id);
        let resp = if srv_all.get() || store_id == srv_unready.get() {
          coprocessor::Response {
            region_error: Some(Box::new(data_not_ready_err(1))),
            ..coprocessor::Response::default()
          }
        } else {
          coprocessor::Response {
            data: encode_int_rows(&[7]),
            ..coprocessor::Response::default()
          }
        };
        unary_frame_bytes(stream_id, &resp)
      })
    });

    let batch_seen = Rc::clone(&seen_store_li);
    let batch_feedback = Rc::clone(&emit_slow_feedback);
    let on_batch: BatchHandler = Rc::new(move |stream_id, req_id, req| {
      let batch_seen = Rc::clone(&batch_seen);
      let batch_feedback = Rc::clone(&batch_feedback);
      Box::pin(async move {
        let Some(batch_req::Cmd::Get(get_req)) = req.cmd else {
          return Vec::new();
        };
        let store_id = get_req
          .context
          .as_ref()
          .and_then(|c| c.peer)
          .map_or(0, |p| p.store_id);
        batch_seen.borrow_mut().push(store_id);
        let feedback = if batch_feedback.get() && store_id == 2 {
          Some(HealthFeedback {
            store_id: 2,
            feedback_seq_no: 1,
            slow_score: 20,
          })
        } else {
          None
        };
        let resp = BatchResp {
          cmd: Some(batch_resp::Cmd::Get(GetResponse {
            value: b"ok".to_vec(),
            ..GetResponse::default()
          })),
        };
        let batch_resp = BatchCommandsResponse {
          response_li: vec![resp],
          request_id_li: vec![req_id],
          health_feedback: feedback,
          ..BatchCommandsResponse::default()
        };
        stream_data_frame_bytes(stream_id, &batch_resp)
      })
    });

    let transport = spawn_concurrent_mock_transport(&rt, on_unary, on_batch)?;
    let meta = seed_three_peer_region(&transport, &codec, 1, 2, 3);
    let client = transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg());

    // 1. Coprocessor `StaleRead`: primary Store 2 returns DataNotReady -> backup Store 3 succeeds.
    let plan = DagPlan::table_scan(1024, Vec::new());
    let copr_req = CoprReq {
      dag_data: Rc::from(plan.to_dag_request().encode_to_vec()),
      out_field_li: vec![field_type(SqlType::Int8)],
      task_li: vec![CoprTask {
        region_id: meta.id,
        store_id: meta.store_id,
        range: coprocessor::KeyRange {
          start: codec.prefix().to_vec(),
          end: codec.end_key().to_vec(),
        },
      }],
      desc: false,
      start_ts: 100,
      paging_size: 0,
      is_cache_enabled: false,
      cache_if_match_version: 0,
      req_type: REQ_TYPE_DAG,
      single_region: true,
      single_page: false,
      read_mode: ReadMode::StaleRead,
      busy_threshold_ms: 5,
      not_fill_cache: false,
      request_source: LocalHipStr::from("external"),
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
    };
    let batch = client.coprocessor(copr_req.clone()).await?;
    assert_eq!(extract_i64_li(&batch), vec![7]);
    assert!(seen_store_li.borrow().contains(&3));

    // 2. When ALL replicas report DataNotReady, StaleRead surfaces DataNotReady.
    unready_all.set(true);
    let err = client
      .coprocessor(copr_req.clone())
      .await
      .expect_err("all unready replicas must surface DataNotReady");
    assert!(matches!(err, KvError::DataNotReady));
    unready_all.set(false);

    // 3. HealthFeedback marking Store 2 slow makes subsequent StaleRead calls avoid Store 2.
    emit_slow_feedback.set(true);
    for _ in 0..4 {
      let _ = client
        .get(GetReq {
          key_li: vec![b"k".to_vec()],
          ts: 100,
          mode: ReadMode::StaleRead,
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
          request_source: None,
        })
        .await?;
      if transport.health_score(2).is_some_and(|score| score > 1) {
        break;
      }
    }
    assert!(
      transport.health_score(2).is_some_and(|score| score > 1),
      "Store 2 slow_score should be recorded in transport"
    );
    seen_store_li.borrow_mut().clear();
    for _ in 0..3 {
      let _ = client.coprocessor(copr_req.clone()).await?;
    }
    assert!(
      seen_store_li.borrow().iter().all(|&id| id != 2),
      "StaleRead must avoid Store 2 once its health_score > 1: {:?}",
      seen_store_li.borrow()
    );
    Ok::<_, Box<dyn Error>>(())
  })?;
  Ok(())
}

#[test]
fn desc_store_batch_stale_read_hedges_slow_replica_and_switches_unready() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
    let slow_store = Rc::new(Cell::new(2_u64));
    let unready_store = Rc::new(Cell::new(0_u64));
    let call_store_li: CallLogLi = Rc::new(RefCell::new(Vec::new()));

    let srv_slow = Rc::clone(&slow_store);
    let srv_unready = Rc::clone(&unready_store);
    let srv_calls = Rc::clone(&call_store_li);
    let on_unary: UnaryHandler = Rc::new(move |stream_id, raw| {
      let srv_slow = Rc::clone(&srv_slow);
      let srv_unready = Rc::clone(&srv_unready);
      let srv_calls = Rc::clone(&srv_calls);
      Box::pin(async move {
        let Ok(req) = coprocessor::Request::decode(raw.as_slice()) else {
          return Vec::new();
        };
        let ctx = req.context.as_ref();
        let store_id = ctx.and_then(|c| c.peer).map_or(0, |p| p.store_id);
        let stale = ctx.is_some_and(|c| c.stale_read);
        srv_calls.borrow_mut().push((store_id, stale));
        if store_id == srv_slow.get() {
          sleep(Duration::from_millis(80)).await;
        }
        let resp = if store_id == srv_unready.get() {
          coprocessor::Response {
            region_error: Some(Box::new(data_not_ready_err(1))),
            ..coprocessor::Response::default()
          }
        } else {
          coprocessor::Response {
            data: encode_int_rows(&[6, 5]),
            batch_response_li: req
              .task_li
              .iter()
              .map(|task| coprocessor::StoreBatchTaskResponse {
                task_id: task.task_id,
                data: encode_int_rows(&[2, 1]),
                ..coprocessor::StoreBatchTaskResponse::default()
              })
              .collect(),
            ..coprocessor::Response::default()
          }
        };
        unary_frame_bytes(stream_id, &resp)
      })
    });
    let on_batch: BatchHandler = Rc::new(|_, _, _| Box::pin(async { Vec::new() }));
    let transport = spawn_concurrent_tcp_transport(on_unary, on_batch).await?;

    // Seed two regions both replicated across Stores {1 (leader), 2 (follower), 3 (follower)}.
    let bound_li = [
      (1_u64, codec.prefix().to_vec(), codec.pack_key(b"g")),
      (2_u64, codec.pack_key(b"g"), codec.end_key().to_vec()),
    ];
    let mut task_li = Vec::new();
    {
      let mut cache = transport.cache().borrow_mut();
      for (id, start, end) in bound_li {
        let p1 = peer(id * 10 + 1, 1);
        let p2 = peer(id * 10 + 2, 2);
        let p3 = peer(id * 10 + 3, 3);
        cache.insert(RegionMeta {
          id,
          start_key: start.clone(),
          end_key: end.clone(),
          epoch: RegionEpoch {
            conf_ver: 1,
            version: 1,
          },
          leader: Some(p1),
          peer_li: vec![p1, p2, p3],
          term: 1,
          store_id: 1,
          bucket: None,
        });
        task_li.push(CoprTask {
          region_id: id,
          store_id: 1,
          range: coprocessor::KeyRange { start, end },
        });
      }
    }
    let client = transport.client_for(codec).with_retry_cfg(fast_retry_cfg());
    let mut req = make_desc_copr_req(task_li);
    req.read_mode = ReadMode::StaleRead;
    req.busy_threshold_ms = 5;
    req.budget = stmt_budget(Instant::now(), Duration::from_secs(2));

    // 1. Store 2 stalls -> StoreBatch hedges to Store 3 and finishes fast in descending order.
    let start = Instant::now();
    let batch = client.coprocessor(req.clone()).await?;
    assert_eq!(extract_i64_li(&batch), vec![6, 5, 2, 1]);
    assert!(start.elapsed() < Duration::from_millis(60));
    assert!(call_store_li.borrow().iter().all(|item| item.1));

    // 2. Store 2 reports DataNotReady -> StoreBatch switches to Store 3/1 and succeeds.
    call_store_li.borrow_mut().clear();
    slow_store.set(999);
    unready_store.set(2);
    let batch = client.coprocessor(req).await?;
    assert_eq!(extract_i64_li(&batch), vec![6, 5, 2, 1]);
    assert!(call_store_li.borrow().iter().all(|item| item.1));
    Ok::<_, Box<dyn Error>>(())
  })?;
  Ok(())
}
