//! Regression tests for `run_store_batch` ordered slot recovery across
//! split retries, multi-store fanouts, and error/cancellation paths.

#[path = "../../../dev/kv_mock/tests/support/mock_pair.rs"]
mod mock;
pub mod support;

use std::{
  cell::RefCell,
  cmp::Reverse,
  error::Error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{FlowError, KeyspaceId, SqlType, TimeoutBudget};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CoprReq, CoprTask, CoprValue, DagPlan, KeyspaceCodec, KvClient, KvError, REQ_TYPE_DAG, ReadMode,
  RegionMeta, RetryCfg, TiKvTransport, field_type,
};
use anydb_kv_proto::{
  coprocessor, errorpb,
  metapb::{Peer, Region, RegionEpoch, Store},
  pdpb, tipb,
};
use anydb_tuple::{KeyDatum, encode_memcmp, encode_value};
use hio::{MockRuntime, sync::AbortSource};
use hipstr::LocalHipStr;
use mock::mock_pair;
use prost::Message;
use support::{
  H2Server, batch_copr_response, decode_batch_copr, send_unary, shared_test_transport,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type SentStarts = Rc<RefCell<Vec<Vec<Vec<u8>>>>>;
type StoreRounds = Rc<RefCell<Vec<Vec<u64>>>>;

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

fn server_busy_err() -> errorpb::Error {
  errorpb::Error {
    server_is_busy: Some(Box::new(errorpb::ServerIsBusy {
      reason: String::from("busy"),
      backoff_ms: 1,
      estimated_wait_ms: 1,
      applied_index: 1,
    })),
    ..errorpb::Error::default()
  }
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

fn decode_copr_msg(is_unary: bool, raw: &[u8]) -> Option<Vec<(u64, coprocessor::Request)>> {
  if is_unary {
    coprocessor::Request::decode(raw)
      .ok()
      .map(|req| vec![(0, req)])
  } else {
    decode_batch_copr(raw)
  }
}

fn spawn_single_store_split_server(
  rt: &MockRuntime,
  codec: KeyspaceCodec,
  split_head: bool,
) -> TestResult<(TiKvTransport, SentStarts)> {
  let (client_io, server_io) = mock_pair(rt)?;
  let channel = GrpcChannel::from_split("mock", client_io.clone(), client_io, H2Cfg::default())?;
  let sent_starts = Rc::new(RefCell::new(Vec::new()));
  let srv_starts = Rc::clone(&sent_starts);
  let _srv = hio::try_spawn_local(async move {
    let mut srv = H2Server::new(server_io.clone(), server_io);
    if srv.handshake().await.is_err() {
      return;
    }
    let mut round = 0_usize;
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
      let is_unary = srv.unary_stream_li.contains(&stream_id);
      let Some(copr_li) = decode_copr_msg(is_unary, raw.as_slice()) else {
        break;
      };
      for (req_id, req) in copr_li {
        round += 1;
        let mut round_starts = Vec::with_capacity(1 + req.task_li.len());
        round_starts.push(req.range_li[0].start.clone());
        for task in &req.task_li {
          round_starts.push(task.range_li[0].start.clone());
        }
        srv_starts.borrow_mut().push(round_starts);

        let resp = if round == 1 && !split_head {
          // Task 0 [prefix, g) succeeds; task 2 [m, end) succeeds AND is returned
          // before task 1 [g, m) which splits on store 1.
          let r20 = pb_region(20, &codec.pack_key(b"g"), &codec.pack_key(b"j"), 1, 2);
          let r21 = pb_region(21, &codec.pack_key(b"j"), &codec.pack_key(b"m"), 1, 2);
          coprocessor::Response {
            data: encode_int_rows(&[1, 2]),
            batch_response_li: vec![
              coprocessor::StoreBatchTaskResponse {
                task_id: req.task_li[1].task_id,
                data: encode_int_rows(&[5, 6]),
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
        } else if round == 1 && split_head {
          // Main task 0 [prefix, g) splits on store 1 while tasks 1 and 2 succeed.
          let r10 = pb_region(10, codec.prefix(), &codec.pack_key(b"d"), 1, 2);
          let r11 = pb_region(11, &codec.pack_key(b"d"), &codec.pack_key(b"g"), 1, 2);
          coprocessor::Response {
            region_error: Some(Box::new(epoch_not_match(vec![r10, r11]))),
            batch_response_li: vec![
              coprocessor::StoreBatchTaskResponse {
                task_id: req.task_li[1].task_id,
                data: encode_int_rows(&[5, 6]),
                ..coprocessor::StoreBatchTaskResponse::default()
              },
              coprocessor::StoreBatchTaskResponse {
                task_id: req.task_li[0].task_id,
                data: encode_int_rows(&[3, 4]),
                ..coprocessor::StoreBatchTaskResponse::default()
              },
            ],
            ..coprocessor::Response::default()
          }
        } else if !split_head {
          coprocessor::Response {
            data: encode_int_rows(&[3]),
            batch_response_li: vec![coprocessor::StoreBatchTaskResponse {
              task_id: req.task_li[0].task_id,
              data: encode_int_rows(&[4]),
              ..coprocessor::StoreBatchTaskResponse::default()
            }],
            ..coprocessor::Response::default()
          }
        } else {
          coprocessor::Response {
            data: encode_int_rows(&[1]),
            batch_response_li: vec![coprocessor::StoreBatchTaskResponse {
              task_id: req.task_li[0].task_id,
              data: encode_int_rows(&[2]),
              ..coprocessor::StoreBatchTaskResponse::default()
            }],
            ..coprocessor::Response::default()
          }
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
  .map_err(|_| "spawn single-store split server failed")?;
  Ok((shared_test_transport(channel, 7), sent_starts))
}

#[test]
fn single_store_split_retry_preserves_ascending_order() -> TestResult {
  for split_head in [false, true] {
    let rt = MockRuntime::new()?;
    rt.block_on(async {
      let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
      let (transport, sent_starts) =
        spawn_single_store_split_server(&rt, codec.clone(), split_head)?;
      let task_li = seed_three_regions(&transport, &codec);
      let client = transport
        .client_for(codec.clone())
        .with_retry_cfg(fast_retry_cfg());
      // Scramble input order to also verify ascending sort before batching.
      let req = make_copr_req(vec![
        task_li[2].clone(),
        task_li[0].clone(),
        task_li[1].clone(),
      ]);
      let batch = client.coprocessor(req).await?;
      assert_eq!(extract_i64_li(&batch), vec![1, 2, 3, 4, 5, 6]);

      let recorded = sent_starts.borrow();
      assert_eq!(recorded.len(), 2, "must complete in exactly two rounds");
      assert_eq!(recorded[0].len(), 3);
      assert_eq!(
        recorded[1].len(),
        2,
        "round 2 must only retry the 2 split pieces"
      );
      if split_head {
        assert_eq!(
          recorded[1],
          vec![codec.prefix().to_vec(), codec.pack_key(b"d")]
        );
      } else {
        assert_eq!(
          recorded[1],
          vec![codec.pack_key(b"g"), codec.pack_key(b"j")]
        );
      }
      Ok::<_, Box<dyn Error>>(())
    })?;
  }
  Ok(())
}

fn spawn_multi_store_split_server(
  rt: &MockRuntime,
  codec: KeyspaceCodec,
) -> TestResult<(TiKvTransport, StoreRounds)> {
  let (client_io, server_io) = mock_pair(rt)?;
  let channel = GrpcChannel::from_split("mock", client_io.clone(), client_io, H2Cfg::default())?;
  let store_rounds = Rc::new(RefCell::new(Vec::new()));
  let srv_rounds = Rc::clone(&store_rounds);
  let _srv = hio::try_spawn_local(async move {
    let mut srv = H2Server::new(server_io.clone(), server_io);
    if srv.handshake().await.is_err() {
      return;
    }
    let mut round1_done = false;
    type PendingReq = (u32, u64, bool, u64, coprocessor::Request);
    let mut round2_pending: Vec<PendingReq> = Vec::new();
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
      let is_unary = srv.unary_stream_li.contains(&stream_id);
      let Some(copr_li) = decode_copr_msg(is_unary, raw.as_slice()) else {
        break;
      };
      for (req_id, req) in copr_li {
        let store_id = req
          .context
          .as_ref()
          .and_then(|ctx| ctx.peer)
          .map_or(0, |p| p.store_id);
        if !round1_done {
          round1_done = true;
          srv_rounds.borrow_mut().push(vec![store_id]);
          // Task 0 splits across Store 2 and Store 3; task 1 moves to Store 4; task 2 succeeds on Store 1.
          let r10 = pb_region(10, codec.prefix(), &codec.pack_key(b"d"), 2, 2);
          let r11 = pb_region(11, &codec.pack_key(b"d"), &codec.pack_key(b"g"), 3, 2);
          let r20 = pb_region(20, &codec.pack_key(b"g"), &codec.pack_key(b"m"), 4, 2);
          let resp = coprocessor::Response {
            region_error: Some(Box::new(epoch_not_match(vec![r10, r11]))),
            batch_response_li: vec![
              coprocessor::StoreBatchTaskResponse {
                task_id: req.task_li[0].task_id,
                region_error: Some(Box::new(epoch_not_match(vec![r20]))),
                ..coprocessor::StoreBatchTaskResponse::default()
              },
              coprocessor::StoreBatchTaskResponse {
                task_id: req.task_li[1].task_id,
                data: encode_int_rows(&[5, 6]),
                ..coprocessor::StoreBatchTaskResponse::default()
              },
            ],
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
          continue;
        }

        round2_pending.push((stream_id, req_id, is_unary, store_id, req));
        if round2_pending.len() == 3 {
          // Reply in descending store_id order (Store 4 -> Store 3 -> Store 2) so
          // `JoinGuard::join_next()` receives out-of-order multi-store completions.
          round2_pending.sort_by_key(|left| Reverse(left.3));
          let stores: Vec<u64> = round2_pending.iter().map(|item| item.3).collect();
          srv_rounds.borrow_mut().push(stores);
          for (sid, req_id, unary, store, _req) in round2_pending.drain(..) {
            let data = match store {
              2 => encode_int_rows(&[1]),
              3 => encode_int_rows(&[2]),
              4 => encode_int_rows(&[3, 4]),
              _ => encode_int_rows(&[]),
            };
            let resp = coprocessor::Response {
              data,
              ..coprocessor::Response::default()
            };
            if unary {
              if send_unary(&mut srv, sid, &resp).await.is_err() {
                return;
              }
            } else if srv
              .send_batch_msg(sid, &batch_copr_response(req_id, resp))
              .await
              .is_err()
            {
              return;
            }
          }
        }
      }
    }
  })
  .map_err(|_| "spawn multi-store split server failed")?;
  Ok((shared_test_transport(channel, 7), store_rounds))
}

#[test]
fn multi_store_split_fanout_preserves_ascending_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
    let (transport, store_rounds) = spawn_multi_store_split_server(&rt, codec.clone())?;
    let task_li = seed_three_regions(&transport, &codec);
    let client = transport.client_for(codec).with_retry_cfg(fast_retry_cfg());
    let batch = client.coprocessor(make_copr_req(task_li)).await?;
    assert_eq!(extract_i64_li(&batch), vec![1, 2, 3, 4, 5, 6]);

    let rounds = store_rounds.borrow();
    assert_eq!(rounds.len(), 2);
    assert_eq!(rounds[0], vec![1]);
    assert_eq!(rounds[1], vec![4, 3, 2]);
    Ok::<_, Box<dyn Error>>(())
  })?;
  Ok(())
}

fn spawn_abort_or_fatal_server(
  rt: &MockRuntime,
  abort_src: Option<AbortSource>,
) -> TestResult<TiKvTransport> {
  let (client_io, server_io) = mock_pair(rt)?;
  let channel = GrpcChannel::from_split("mock", client_io.clone(), client_io, H2Cfg::default())?;
  let _srv = hio::try_spawn_local(async move {
    let mut srv = H2Server::new(server_io.clone(), server_io);
    if srv.handshake().await.is_err() {
      return;
    }
    let mut round = 0_usize;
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
      let is_unary = srv.unary_stream_li.contains(&stream_id);
      let Some(copr_li) = decode_copr_msg(is_unary, raw.as_slice()) else {
        break;
      };
      for (req_id, req) in copr_li {
        round += 1;
        let resp = if round == 1 {
          // Region 1 fails transiently; regions 2 and 3 succeed on round 1.
          if let Some(abort) = abort_src.as_ref() {
            abort.abort();
          }
          coprocessor::Response {
            region_error: Some(Box::new(server_busy_err())),
            batch_response_li: req
              .task_li
              .iter()
              .map(|task| coprocessor::StoreBatchTaskResponse {
                task_id: task.task_id,
                data: encode_int_rows(&[9]),
                ..coprocessor::StoreBatchTaskResponse::default()
              })
              .collect(),
            ..coprocessor::Response::default()
          }
        } else {
          // Round 2 fails fatally on the retried region.
          coprocessor::Response {
            other_error: String::from("fatal coprocessor error"),
            ..coprocessor::Response::default()
          }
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
  .map_err(|_| "spawn error-path server failed")?;
  Ok(shared_test_transport(channel, 7))
}

#[test]
fn store_batch_cancel_and_fatal_error_propagate_cleanly() -> TestResult {
  // 1. Cooperative cancellation mid-retry after partial round-1 success.
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
    let abort_src = AbortSource::new();
    let abort_token = abort_src.token();
    let transport = spawn_abort_or_fatal_server(&rt, Some(abort_src))?;
    let task_li = seed_three_regions(&transport, &codec);
    let client = transport
      .client_for(codec)
      .with_retry_cfg(fast_retry_cfg())
      .with_abort(Some(abort_token));
    let err = client
      .coprocessor(make_copr_req(task_li))
      .await
      .expect_err("aborted store batch must return cancellation error");
    assert!(matches!(err, KvError::Flow(FlowError::Canceled)));
    Ok::<_, Box<dyn Error>>(())
  })?;

  // 2. Fatal error on retry round after partial round-1 success.
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
    let transport = spawn_abort_or_fatal_server(&rt, None)?;
    let task_li = seed_three_regions(&transport, &codec);
    let client = transport.client_for(codec).with_retry_cfg(fast_retry_cfg());
    let err = client
      .coprocessor(make_copr_req(task_li))
      .await
      .expect_err("fatal round-2 error must propagate");
    assert!(matches!(err, KvError::Coprocessor(_)));
    Ok::<_, Box<dyn Error>>(())
  })?;
  Ok(())
}
