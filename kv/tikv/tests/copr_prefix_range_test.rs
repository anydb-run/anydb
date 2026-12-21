//! Regression tests verifying TiKV coprocessor prefix-range splitting.
//!
//! TiKV's `RangesScanner` treats `[start, end)` where `end == prefix_next(start)`
//! (`strinc(start)`) as a single-key `PointRange(start)` lookup, skipping every
//! longer key sharing the prefix. Splitting at `start || 0x00` preserves exact
//! coverage without triggering `is_point`.

#[path = "../../../dev/kv_mock/tests/support/mock_pair.rs"]
mod mock;
pub mod support;

use std::{cell::RefCell, error, rc::Rc, time::Instant};

use anydb_base::{KeyspaceId, TimeoutBudget};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CoprReq, CoprTask, DagPlan, KeyspaceCodec, KvClient, REQ_TYPE_DAG, ReadMode, RegionMeta,
  TiKvTransport,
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
type RecordedReq = (Vec<coprocessor::KeyRange>, Vec<Vec<coprocessor::KeyRange>>);
type CaptureServer = (TiKvTransport, Rc<RefCell<Vec<RecordedReq>>>);

fn spawn_capture_server(rt: &MockRuntime) -> TestResult<CaptureServer> {
  let (client_io, server_io) = mock_pair(rt)?;
  let channel = GrpcChannel::from_split("mock", client_io.clone(), client_io, H2Cfg::default())?;
  let recorded = Rc::new(RefCell::new(Vec::new()));
  let srv_recorded = Rc::clone(&recorded);
  let _srv = hio::try_spawn_local(async move {
    let mut srv = H2Server::new(server_io.clone(), server_io);
    if srv.handshake().await.is_err() {
      return;
    }
    // The transport resolves its store through PD before the first
    // coprocessor request, and both share this mock channel.
    let Ok((store_stream_id, store_raw)) = srv.next_grpc_msg().await else {
      return;
    };
    let Ok(store_req) = pdpb::GetStoreRequest::decode(store_raw.as_slice()) else {
      return;
    };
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
    if send_unary(&mut srv, store_stream_id, &store_resp)
      .await
      .is_err()
    {
      return;
    }
    loop {
      let Ok((stream_id, raw)) = srv.next_grpc_msg().await else {
        break;
      };
      let is_unary = srv.unary_stream_li.contains(&stream_id);
      let mut copr_li = Vec::new();
      if is_unary {
        let Ok(req) = coprocessor::Request::decode(raw.as_slice()) else {
          break;
        };
        copr_li.push((0, req));
      } else {
        let Some(batch_li) = decode_batch_copr(raw.as_slice()) else {
          break;
        };
        copr_li.extend(batch_li);
      }
      for (req_id, req) in copr_li {
        let batch_range_li = req
          .task_li
          .iter()
          .map(|task| task.range_li.clone())
          .collect();
        srv_recorded
          .borrow_mut()
          .push((req.range_li.clone(), batch_range_li));
        let resp = coprocessor::Response {
          batch_response_li: req
            .task_li
            .iter()
            .map(|task| coprocessor::StoreBatchTaskResponse {
              task_id: task.task_id,
              ..coprocessor::StoreBatchTaskResponse::default()
            })
            .collect(),
          ..coprocessor::Response::default()
        };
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
  .map_err(|_| "spawn mock copr server failed")?;
  Ok((shared_test_transport(channel, 7), recorded))
}

fn copr_req(task_li: Vec<CoprTask>, single_region: bool) -> CoprReq {
  let plan = DagPlan::table_scan(1024, Vec::new());
  CoprReq {
    dag_data: Rc::from(plan.to_dag_request().encode_to_vec()),
    out_field_li: Vec::new(),
    task_li,
    desc: false,
    start_ts: 1,
    paging_size: 0,
    is_cache_enabled: false,
    cache_if_match_version: 0,
    req_type: REQ_TYPE_DAG,
    single_region,
    single_page: false,
    read_mode: ReadMode::Leader,
    busy_threshold_ms: 0,
    not_fill_cache: false,
    request_source: LocalHipStr::from("external"),
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
  }
}

fn expected_split(start: Vec<u8>, end: Vec<u8>) -> Vec<coprocessor::KeyRange> {
  let mut mid = start.clone();
  mid.push(0x00);
  vec![
    coprocessor::KeyRange {
      start,
      end: mid.clone(),
    },
    coprocessor::KeyRange { start: mid, end },
  ]
}

fn prefix_range_split_body() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
    let (transport, recorded) = spawn_capture_server(&rt)?;
    let peer = Peer {
      id: 1,
      store_id: 1,
      role: 0,
      is_witness: false,
    };
    let region = RegionMeta {
      id: 10,
      start_key: codec.prefix().to_vec(),
      end_key: codec.end_key().to_vec(),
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
    };
    transport.cache().borrow_mut().insert(region);
    let client = transport.client_for(codec.clone());

    // 1. Full table prefix `[t<tid>_r, t<tid>_s)` must split at `start || 0x00`.
    let table_start = codec.pack_key(b"t\x80\x00\x00\x00\x00\x00\x04\x00_r");
    let table_end = codec.pack_key(b"t\x80\x00\x00\x00\x00\x00\x04\x00_s");
    // 2. Mode A scope prefix `[..._r\x04<u64>, ..._r\x04<u64+1>)` must split.
    let scope_start =
      codec.pack_key(b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x04\x00\x00\x00\x00\x00\x00\x00\x05");
    let scope_end =
      codec.pack_key(b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x04\x00\x00\x00\x00\x00\x00\x00\x06");
    // 3. Trailing 0xFF prefix `[..., 0x01, 0xFF]` .. `[..., 0x02]` must split.
    let ff_start = codec.pack_key(b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x01\xff");
    let ff_end = codec.pack_key(b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x02");
    // 4. General non-prefix range `[a, z)` must remain a single range.
    let normal_start = codec.pack_key(b"a");
    let normal_end = codec.pack_key(b"z");
    // 5. Exact point range `[k, k || 0x00)` must remain a single range.
    let point_start = codec.pack_key(b"k");
    let mut point_end = point_start.clone();
    point_end.push(0x00);

    let cases = [
      (
        table_start.clone(),
        table_end.clone(),
        expected_split(table_start.clone(), table_end.clone()),
      ),
      (
        scope_start.clone(),
        scope_end.clone(),
        expected_split(scope_start.clone(), scope_end.clone()),
      ),
      (
        ff_start.clone(),
        ff_end.clone(),
        expected_split(ff_start, ff_end),
      ),
      (
        normal_start.clone(),
        normal_end.clone(),
        vec![coprocessor::KeyRange {
          start: normal_start,
          end: normal_end,
        }],
      ),
      (
        point_start.clone(),
        point_end.clone(),
        vec![coprocessor::KeyRange {
          start: point_start,
          end: point_end,
        }],
      ),
    ];

    for (start, end, want) in cases {
      let task = CoprTask {
        region_id: 10,
        store_id: 1,
        range: coprocessor::KeyRange { start, end },
      };
      client.coprocessor(copr_req(vec![task], true)).await?;
      let guard = recorded.borrow();
      let (wire_range_li, batch_li) = guard.last().ok_or("missing recorded single request")?;
      assert!(batch_li.is_empty());
      assert_eq!(wire_range_li, &want);
    }

    // StoreBatchTask path: both head task and task_li entries must split prefixes.
    let task0 = CoprTask {
      region_id: 10,
      store_id: 1,
      range: coprocessor::KeyRange {
        start: table_start.clone(),
        end: table_end.clone(),
      },
    };
    let task1 = CoprTask {
      region_id: 10,
      store_id: 1,
      range: coprocessor::KeyRange {
        start: scope_start.clone(),
        end: scope_end.clone(),
      },
    };
    client
      .coprocessor(copr_req(vec![task0, task1], false))
      .await?;
    let guard = recorded.borrow();
    let (head_li, batch_li) = guard.last().ok_or("missing recorded store batch request")?;
    assert_eq!(head_li, &expected_split(table_start, table_end));
    assert_eq!(batch_li.len(), 1);
    assert_eq!(batch_li[0], expected_split(scope_start, scope_end));

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn coprocessor_splits_prefix_ranges_against_tikv_point_detection() -> TestResult {
  prefix_range_split_body()
}
