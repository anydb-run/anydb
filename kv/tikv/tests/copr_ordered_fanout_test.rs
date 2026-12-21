//! Concurrent multi-region coprocessor fetch with per-region ordered delivery
//! for both ascending and descending scans.

#[path = "../../../dev/kv_mock/tests/support/mock_pair.rs"]
mod mock;
pub mod support;

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
  time::Instant,
};

use anydb_base::{KeyspaceId, SqlType, TimeoutBudget};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CoprCacheCfg, CoprReq, CoprTask, CoprValue, DagPlan, KeyspaceCodec, KvClient, REQ_TYPE_DAG,
  ReadMode, RegionMeta, TiKvTransport, field_type,
};
use anydb_kv_proto::{
  coprocessor,
  kvrpcpb::{ExecDetailsV2, ScanDetailV2, TimeDetailV2},
  metapb::{Peer, RegionEpoch, Store},
  pdpb, tipb,
};
use anydb_tuple::{KeyDatum, encode_value};
use hio::{
  MockRuntime,
  buf::{AsyncReadRent, AsyncWriteRent},
};
use hipstr::LocalHipStr;
use mock::mock_pair;
use prost::Message;
use support::{
  H2Server, batch_copr_response, decode_batch_copr, send_unary, shared_test_transport,
};

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;
type OrderedServer = (TiKvTransport, Rc<RefCell<Vec<usize>>>);
type BoundedServer = (TiKvTransport, Rc<Cell<usize>>);

fn select_response_for(
  range: &coprocessor::KeyRange,
  codec: &KeyspaceCodec,
  desc: bool,
) -> Vec<u8> {
  let mut row_li: Vec<i64> = if range.start < codec.pack_key(b"g") {
    vec![1, 2]
  } else if range.start < codec.pack_key(b"m") {
    vec![3, 4]
  } else {
    vec![5, 6]
  };
  if desc {
    row_li.reverse();
  }
  let mut row_data = Vec::new();
  let mut row_meta_li = Vec::with_capacity(row_li.len());
  for val in row_li {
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

/// Spawns an HTTP/2 mock server that buffers all 3 concurrent region requests
/// before replying in out-of-order sequence. If the client fetched regions
/// sequentially, waiting for all 3 would deadlock.
fn spawn_concurrent_ordered_server(
  rt: &MockRuntime,
  codec: KeyspaceCodec,
) -> TestResult<OrderedServer> {
  let (client_io, server_io) = mock_pair(rt)?;
  let channel = GrpcChannel::from_split("mock", client_io.clone(), client_io, H2Cfg::default())?;
  let batch_size_li = Rc::new(RefCell::new(Vec::new()));
  let srv_batch_size_li = Rc::clone(&batch_size_li);
  let _srv = hio::try_spawn_local(async move {
    let mut srv = H2Server::new(server_io.clone(), server_io);
    if srv.handshake().await.is_err() {
      return;
    }
    let mut pending: Vec<(u32, u64, coprocessor::Request)> = Vec::new();
    loop {
      let Ok((stream_id, raw)) = srv.next_grpc_msg().await else {
        break;
      };
      if let Some(req_li) = decode_batch_copr(raw.as_slice()) {
        for (req_id, req) in req_li {
          pending.push((stream_id, req_id, req));
        }
        if pending.len() == 3 {
          srv_batch_size_li.borrow_mut().push(pending.len());
          // Reply in reverse arrival order (or middle, last, first) to test ordered slot merge.
          let order = [2_usize, 0, 1];
          for idx in order {
            let (sid, req_id, req) = &pending[idx];
            let desc = tipb::DagRequest::decode(req.data.as_slice())
              .ok()
              .and_then(|dag| dag.executor_li.first().cloned())
              .and_then(|exec| exec.tbl_scan)
              .is_some_and(|scan| scan.desc);
            let data = select_response_for(&req.range_li[0], &codec, desc);
            let resp = coprocessor::Response {
              data,
              ..coprocessor::Response::default()
            };
            if srv
              .send_batch_msg(*sid, &batch_copr_response(*req_id, resp))
              .await
              .is_err()
            {
              return;
            }
          }
          pending.clear();
        }
        continue;
      }
      if let Ok(store_req) = pdpb::GetStoreRequest::decode(raw.as_slice()) {
        let store_resp = pdpb::GetStoreResponse {
          header: Some(pdpb::ResponseHeader {
            cluster_id: 7,
            error: None,
          }),
          store: Some(Store {
            id: store_req.store_id,
            address: String::from("test://bootstrap"),
            ..Store::default()
          }),
        };
        if send_unary(&mut srv, stream_id, &store_resp).await.is_err() {
          break;
        }
      }
    }
  })
  .map_err(|_| "spawn concurrent copr server failed")?;
  Ok((shared_test_transport(channel, 7), batch_size_li))
}

fn multi_region_ordered_body() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
    let (transport, batch_size_li) = spawn_concurrent_ordered_server(&rt, codec.clone())?;
    let bound_li = [
      (1_u64, codec.prefix().to_vec(), codec.pack_key(b"g")),
      (2_u64, codec.pack_key(b"g"), codec.pack_key(b"m")),
      (3_u64, codec.pack_key(b"m"), codec.end_key().to_vec()),
    ];
    let mut task_li = Vec::new();
    for (id, start, end) in bound_li {
      let peer = Peer {
        id,
        store_id: id,
        role: 0,
        is_witness: false,
      };
      transport.cache().borrow_mut().insert(RegionMeta {
        id,
        start_key: start.clone(),
        end_key: end.clone(),
        epoch: RegionEpoch {
          conf_ver: 1,
          version: 1,
        },
        leader: Some(peer),
        peer_li: vec![peer],
        term: 1,
        store_id: id,
        bucket: None,
        context_cache: Default::default(),
      });
      task_li.push(CoprTask {
        region_id: id,
        store_id: id,
        range: coprocessor::KeyRange { start, end },
      });
    }
    let client = transport.client_for(codec);

    // 1. Ascending scan across 3 stores (scrambled task input order as well).
    let asc_plan = DagPlan::table_scan(1024, Vec::new());
    let asc_task_li = vec![task_li[2].clone(), task_li[0].clone(), task_li[1].clone()];
    let out_field_li = vec![field_type(SqlType::Int8)];
    let asc_batch = client
      .coprocessor(CoprReq {
        dag_data: Rc::from(asc_plan.to_dag_request().encode_to_vec()),
        out_field_li: out_field_li.clone(),
        task_li: asc_task_li,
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
      })
      .await?;
    let asc_val_li: Vec<i64> = asc_batch
      .row_li_iter()
      .filter_map(|row| row.col_li.first().and_then(CoprValue::as_i64))
      .collect();
    assert_eq!(asc_val_li, vec![1, 2, 3, 4, 5, 6]);

    // 2. Descending scan across 3 stores: fetched concurrently, merged in strict descending order.
    let desc_plan = DagPlan::table_scan(1024, Vec::new()).with_desc();
    let desc_batch = client
      .coprocessor(CoprReq {
        dag_data: Rc::from(desc_plan.to_dag_request().encode_to_vec()),
        out_field_li,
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
      })
      .await?;
    let desc_val_li: Vec<i64> = desc_batch
      .row_li_iter()
      .filter_map(|row| row.col_li.first().and_then(CoprValue::as_i64))
      .collect();
    assert_eq!(desc_val_li, vec![6, 5, 4, 3, 2, 1]);
    assert_eq!(batch_size_li.borrow().as_slice(), &[3, 3]);
    Ok::<_, Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn multi_region_asc_and_desc_fetch_concurrently_and_deliver_ordered() -> TestResult {
  multi_region_ordered_body()
}

/// Replies to one buffered coprocessor request with a cacheable single-row payload.
async fn reply_cached_region<R, W>(
  srv: &mut H2Server<R, W>,
  sid: u32,
  req_id: u64,
  req: coprocessor::Request,
  srv_active: &Cell<usize>,
) -> bool
where
  R: AsyncReadRent,
  W: AsyncWriteRent,
{
  let region_id = req.context.as_ref().map_or(0, |ctx| ctx.region_id);
  let mut row_data = Vec::new();
  let val = i64::try_from(region_id).unwrap_or(0);
  if encode_value(&KeyDatum::Int(val), &mut row_data).is_err() {
    return false;
  }
  let data = tipb::SelectResponse {
    chunk_li: vec![tipb::Chunk {
      row_data,
      row_meta_li: vec![tipb::RowMeta {
        handle: val,
        length: 0,
      }],
    }],
    ..tipb::SelectResponse::default()
  }
  .encode_to_vec();
  let resp = coprocessor::Response {
    data,
    can_be_cached: true,
    cache_last_version: 5,
    exec_detail_v2: Some(Box::new(ExecDetailsV2 {
      scan_detail_v2: Some(ScanDetailV2 {
        processed_version: 1,
        ..ScanDetailV2::default()
      }),
      write_detail: None,
      time_detail_v2: Some(TimeDetailV2 {
        process_wall_time_ns: 6_000_000,
        ..TimeDetailV2::default()
      }),
    })),
    ..coprocessor::Response::default()
  };
  srv_active.set(srv_active.get().saturating_sub(1));
  srv
    .send_batch_msg(sid, &batch_copr_response(req_id, resp))
    .await
    .is_ok()
}

/// Spawns a single-store HTTP/2 mock server recording peak concurrent RPCs.
fn spawn_bounded_cache_server(
  rt: &MockRuntime,
  total_region: usize,
  max_inflight: usize,
) -> TestResult<BoundedServer> {
  let (client_io, server_io) = mock_pair(rt)?;
  let channel = GrpcChannel::from_split("mock", client_io.clone(), client_io, H2Cfg::default())?;
  let active = Rc::new(Cell::new(0_usize));
  let peak = Rc::new(Cell::new(0_usize));
  let srv_active = Rc::clone(&active);
  let srv_peak = Rc::clone(&peak);
  let _srv = hio::try_spawn_local(async move {
    let mut srv = H2Server::new(server_io.clone(), server_io);
    if srv.handshake().await.is_err() {
      return;
    }
    let mut pending: Vec<(u32, u64, coprocessor::Request)> = Vec::new();
    let mut seen_cnt = 0_usize;
    loop {
      let Ok((stream_id, raw)) = srv.next_grpc_msg().await else {
        break;
      };
      if let Some(req_li) = decode_batch_copr(raw.as_slice()) {
        for (req_id, req) in req_li {
          seen_cnt = seen_cnt.saturating_add(1);
          let now_active = srv_active.get().saturating_add(1);
          srv_active.set(now_active);
          srv_peak.set(srv_peak.get().max(now_active));
          pending.push((stream_id, req_id, req));
          // Hold up to `max_inflight` requests so any excess spawned tasks are observable.
          if pending.len() >= max_inflight || seen_cnt >= total_region {
            let flush_cnt = if seen_cnt >= total_region {
              pending.len()
            } else {
              1
            };
            for _ in 0..flush_cnt {
              let (sid, req_id, held) = pending.remove(0);
              if !reply_cached_region(&mut srv, sid, req_id, held, &srv_active).await {
                return;
              }
            }
          }
        }
        continue;
      }
      if let Ok(store_req) = pdpb::GetStoreRequest::decode(raw.as_slice()) {
        let store_resp = pdpb::GetStoreResponse {
          header: Some(pdpb::ResponseHeader {
            cluster_id: 7,
            error: None,
          }),
          store: Some(Store {
            id: store_req.store_id,
            address: String::from("test://bootstrap"),
            ..Store::default()
          }),
        };
        if send_unary(&mut srv, stream_id, &store_resp).await.is_err() {
          break;
        }
      }
    }
  })
  .map_err(|_| "spawn bounded cache server failed")?;
  Ok((shared_test_transport(channel, 7), peak))
}

#[test]
fn copr_cache_fallback_bounds_concurrent_region_tasks() -> TestResult {
  const REGION_CNT: usize = 20;
  const MAX_INFLIGHT: usize = 3;
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(4)?, "anydb_pg");
    let (transport, peak) = spawn_bounded_cache_server(&rt, REGION_CNT, MAX_INFLIGHT)?;
    let mut task_li = Vec::with_capacity(REGION_CNT);
    for idx in 0..REGION_CNT {
      let id = (idx + 1) as u64;
      let start = if idx == 0 {
        codec.prefix().to_vec()
      } else {
        codec.pack_key(&[idx as u8])
      };
      let end = if idx + 1 == REGION_CNT {
        codec.end_key().to_vec()
      } else {
        codec.pack_key(&[(idx + 1) as u8])
      };
      let peer = Peer {
        id,
        store_id: 1,
        role: 0,
        is_witness: false,
      };
      transport.cache().borrow_mut().insert(RegionMeta {
        id,
        start_key: start.clone(),
        end_key: end.clone(),
        epoch: RegionEpoch {
          conf_ver: 1,
          version: 1,
        },
        leader: Some(peer),
        peer_li: vec![peer],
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
    let client = transport
      .client_for(codec)
      .with_copr_cache_cfg(CoprCacheCfg::DEFAULT)
      .with_write_fanout(MAX_INFLIGHT, 4 * 1024 * 1024);
    let plan = DagPlan::table_scan(1024, Vec::new());
    let batch = client
      .coprocessor(CoprReq {
        dag_data: Rc::from(plan.to_dag_request().encode_to_vec()),
        out_field_li: vec![field_type(SqlType::Int8)],
        task_li,
        desc: false,
        start_ts: 1,
        paging_size: 0,
        is_cache_enabled: true,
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
      })
      .await?;
    let val_li: Vec<i64> = batch
      .row_li_iter()
      .filter_map(|row| row.col_li.first().and_then(CoprValue::as_i64))
      .collect();
    let expected: Vec<i64> = (1..=(REGION_CNT as i64)).collect();
    assert_eq!(val_li, expected, "ordered merge must preserve region order");
    assert!(
      peak.get() <= MAX_INFLIGHT,
      "peak concurrent region RPCs {} exceeded fanout cap {MAX_INFLIGHT}",
      peak.get()
    );
    Ok::<_, Box<dyn error::Error>>(())
  })?;
  Ok(())
}
