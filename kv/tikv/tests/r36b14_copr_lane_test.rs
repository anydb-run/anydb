//! r36b14: workload-based coprocessor routing between mux and unary streams.

#[path = "../../../dev/kv_mock/tests/support/mock_pair.rs"]
mod mock;
pub mod support;

use std::{cell::RefCell, error, rc::Rc, time::Instant};

use anydb_base::{KeyspaceId, SqlType, TimeoutBudget};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CoprReq, CoprTask, DagPlan, KeyspaceCodec, KvClient, REQ_TYPE_ANALYZE, REQ_TYPE_DAG, ReadMode,
  RegionMeta, TiKvTransport, field_type,
};
use anydb_kv_proto::{
  coprocessor,
  metapb::{Peer, RegionEpoch, Store},
  pdpb,
};
use hio::MockRuntime;
use hipstr::LocalHipStr;
use mock::mock_pair;
use prost::Message;
use support::{
  H2Server, batch_copr_response, decode_batch_copr, send_unary, shared_test_transport,
};

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;
type Observed = Rc<RefCell<Vec<(bool, i64, u64, bool, usize, usize)>>>;

fn spawn_route_server(rt: &MockRuntime) -> TestResult<(TiKvTransport, Observed)> {
  let (client_io, server_io) = mock_pair(rt)?;
  let channel = GrpcChannel::from_split("mock", client_io.clone(), client_io, H2Cfg::default())?;
  let observed = Rc::new(RefCell::new(Vec::new()));
  let srv_observed = Rc::clone(&observed);
  let _srv = hio::try_spawn_local(async move {
    let mut srv = H2Server::new(server_io.clone(), server_io);
    if srv.handshake().await.is_err() {
      return;
    }
    loop {
      let Ok((stream_id, raw)) = srv.next_grpc_msg().await else {
        break;
      };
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
        continue;
      }
      let is_unary = srv.unary_stream_li.contains(&stream_id);
      let requests = if is_unary {
        let Ok(req) = coprocessor::Request::decode(raw.as_slice()) else {
          break;
        };
        vec![(0_u64, req)]
      } else {
        let Some(req_li) = decode_batch_copr(raw.as_slice()) else {
          break;
        };
        req_li
      };
      for (req_id, req) in requests {
        let not_fill = req.context.as_ref().is_some_and(|ctx| ctx.not_fill_cache);
        srv_observed.borrow_mut().push((
          is_unary,
          req.tp,
          req.paging_size,
          not_fill,
          req.range_li.len(),
          req.task_li.len(),
        ));
        let mut resp = coprocessor::Response::default();
        if !req.task_li.is_empty() {
          resp.batch_response_li = req
            .task_li
            .iter()
            .map(|task| coprocessor::StoreBatchTaskResponse {
              task_id: task.task_id,
              ..coprocessor::StoreBatchTaskResponse::default()
            })
            .collect();
        }
        if is_unary {
          if send_unary(&mut srv, stream_id, &resp).await.is_err() {
            return;
          }
        } else if srv
          .send_batch_msg(stream_id, &batch_copr_response(req_id, resp))
          .await
          .is_err()
        {
          return;
        }
      }
    }
  })
  .map_err(|_| "spawn route server failed")?;
  Ok((shared_test_transport(channel, 7), observed))
}

fn copr_req(
  task_li: Vec<CoprTask>,
  single_region: bool,
  req_type: i64,
  paging_size: u64,
  not_fill_cache: bool,
) -> CoprReq {
  let plan = DagPlan::table_scan(1024, Vec::new());
  CoprReq {
    dag_data: Rc::from(plan.to_dag_request().encode_to_vec()),
    out_field_li: vec![field_type(SqlType::Int8)],
    task_li,
    desc: false,
    start_ts: 1,
    paging_size,
    is_cache_enabled: false,
    cache_if_match_version: 0,
    req_type,
    single_region,
    single_page: false,
    read_mode: ReadMode::Leader,
    busy_threshold_ms: 0,
    not_fill_cache,
    request_source: LocalHipStr::from("external"),
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
  }
}

fn seed_regions(transport: &TiKvTransport, codec: &KeyspaceCodec) -> Vec<CoprTask> {
  let bound_li = [
    (1_u64, codec.prefix().to_vec(), codec.pack_key(b"m")),
    (2_u64, codec.pack_key(b"m"), codec.end_key().to_vec()),
  ];
  let mut task_li = Vec::with_capacity(bound_li.len());
  let mut cache = transport.cache().borrow_mut();
  for (id, start, end) in bound_li {
    let peer = Peer {
      id,
      store_id: 1,
      role: 0,
      is_witness: false,
    };
    cache.insert(RegionMeta {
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
  task_li
}

#[test]
fn copr_routes_olap_workloads_to_unary_and_oltp_to_mux() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
    let (transport, observed) = spawn_route_server(&rt)?;
    let task_li = seed_regions(&transport, &codec);
    let client = transport.client_for(codec);
    let single = task_li[0].clone();

    client
      .coprocessor(copr_req(vec![single.clone()], true, REQ_TYPE_DAG, 0, false))
      .await?;
    client
      .coprocessor(copr_req(vec![single.clone()], true, REQ_TYPE_ANALYZE, 0, false))
      .await?;
    client
      .coprocessor(copr_req(vec![single.clone()], true, REQ_TYPE_DAG, 64, false))
      .await?;
    client
      .coprocessor(copr_req(vec![single.clone()], true, REQ_TYPE_DAG, 0, true))
      .await?;
    client
      .coprocessor(copr_req(task_li, false, REQ_TYPE_DAG, 0, false))
      .await?;

    let got = observed.borrow().clone();
    assert_eq!(got.len(), 5, "expected five coprocessor requests");
    assert!(
      !got[0].0 && got[0].1 == REQ_TYPE_DAG && got[0].2 == 0 && !got[0].3,
      "small single-region OLTP must stay on BatchCommands: {:?}",
      got[0]
    );
    assert!(got[1].0, "ANALYZE must use unary: {:?}", got[1]);
    assert!(got[2].0, "paged scan must use unary: {:?}", got[2]);
    assert!(got[3].0, "not_fill_cache must use unary: {:?}", got[3]);
    assert!(
      got[4].0 && got[4].5 == 1,
      "multi-task StoreBatch must use unary: {:?}",
      got[4]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
