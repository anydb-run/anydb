//! Regression tests for store batch response task-id validation.
//!
//! A batch task id is an index into the dispatched entry list, never a region
//! id. Unknown task ids must fail as a protocol error without consulting or
//! evicting the region routing cache.

#[path = "../../../dev/kv_mock/tests/support/mock_pair.rs"]
mod mock;
pub mod support;

use std::{
  error::Error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{KeyspaceId, SqlType, TimeoutBudget};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CoprReq, CoprTask, CoprValue, DagPlan, KeyspaceCodec, KvClient, KvError, REQ_TYPE_DAG, ReadMode,
  RegionMeta, RetryCfg, TiKvTransport, field_type,
};
use anydb_kv_proto::{
  coprocessor,
  errorpb::{Error as RegionError, RegionNotFound},
  metapb::{Peer, RegionEpoch, Store},
  pdpb, tipb,
};
use anydb_tuple::{KeyDatum, encode_value};
use hio::MockRuntime;
use hipstr::LocalHipStr;
use mock::mock_pair;
use prost::Message;
use support::{H2Server, send_unary, shared_test_transport};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn fast_retry_cfg() -> RetryCfg {
  RetryCfg {
    base_delay: Duration::from_millis(1),
    max_delay: Duration::from_millis(5),
    max_attempt: 1,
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

fn region_not_found(region_id: u64) -> Option<Box<RegionError>> {
  Some(Box::new(RegionError {
    region_not_found: Some(Box::new(RegionNotFound { region_id })),
    ..RegionError::default()
  }))
}

fn make_copr_req(task_li: Vec<CoprTask>) -> CoprReq {
  let plan = DagPlan::table_scan(1024, Vec::new());
  CoprReq {
    dag_data: Rc::from(plan.to_dag_request().encode_to_vec()),
    out_field_li: vec![field_type(SqlType::Int8)],
    task_li,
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
  }
}

fn seed_two_regions(transport: &TiKvTransport, codec: &KeyspaceCodec) -> Vec<CoprTask> {
  let bound_li = [
    (1_u64, codec.prefix().to_vec(), codec.pack_key(b"g")),
    (2_u64, codec.pack_key(b"g"), codec.end_key().to_vec()),
  ];
  let mut task_li = Vec::with_capacity(bound_li.len());
  let mut cache = transport.cache().borrow_mut();
  for (id, start, end) in bound_li {
    let p = peer(id * 10 + 1, 1);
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

fn extract_i64_li(batch: &anydb_kv::CoprBatch) -> Vec<i64> {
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

/// Responds with a valid main task result plus a configured batch task result.
fn spawn_task_id_server(rt: &MockRuntime, unknown_task_id: bool) -> TestResult<TiKvTransport> {
  let (client_io, server_io) = mock_pair(rt)?;
  let channel = GrpcChannel::from_split("mock", client_io.clone(), client_io, H2Cfg::default())?;
  let _srv = hio::try_spawn_local(async move {
    let mut srv = H2Server::new(server_io.clone(), server_io);
    if srv.handshake().await.is_err() {
      return;
    }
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
      let task_resp = if unknown_task_id {
        coprocessor::StoreBatchTaskResponse {
          task_id: 2,
          region_error: region_not_found(2),
          ..coprocessor::StoreBatchTaskResponse::default()
        }
      } else {
        coprocessor::StoreBatchTaskResponse {
          task_id: req.task_li[0].task_id,
          data: encode_int_rows(&[2]),
          ..coprocessor::StoreBatchTaskResponse::default()
        }
      };
      let resp = coprocessor::Response {
        data: encode_int_rows(&[1]),
        batch_response_li: vec![task_resp],
        ..coprocessor::Response::default()
      };
      if send_unary(&mut srv, stream_id, &resp).await.is_err() {
        break;
      }
    }
  })
  .map_err(|_| "spawn batch task-id server failed")?;
  Ok(shared_test_transport(channel, 7))
}

#[test]
fn unknown_batch_task_id_fails_without_touching_route_cache() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
    let transport = spawn_task_id_server(&rt, true)?;
    let task_li = seed_two_regions(&transport, &codec);
    let region2_before = transport
      .cache()
      .borrow()
      .by_id(2)
      .expect("seeded region 2");
    let client = transport.client_for(codec).with_retry_cfg(fast_retry_cfg());

    let err = client
      .coprocessor(make_copr_req(task_li))
      .await
      .expect_err("unknown batch task id must fail");
    assert!(
      matches!(err, KvError::RegionError("region batch miss")),
      "unexpected error: {err:?}"
    );

    let cache = transport.cache().borrow();
    let region2_after = cache.by_id(2).expect("region 2 route must remain cached");
    assert!(Rc::ptr_eq(&region2_before, &region2_after));
    assert_eq!(region2_after.id, 2);
    assert_eq!(region2_after.store_id, 1);
    assert_eq!(region2_after.leader.map(|p| p.id), Some(21));
    Ok::<_, Box<dyn Error>>(())
  })?;
  Ok(())
}

#[test]
fn valid_batch_task_id_maps_to_its_entry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
    let transport = spawn_task_id_server(&rt, false)?;
    let task_li = seed_two_regions(&transport, &codec);
    let client = transport.client_for(codec).with_retry_cfg(fast_retry_cfg());

    let batch = client.coprocessor(make_copr_req(task_li)).await?;
    assert_eq!(extract_i64_li(&batch), vec![1, 2]);
    assert!(transport.cache().borrow().by_id(2).is_some());
    Ok::<_, Box<dyn Error>>(())
  })?;
  Ok(())
}
