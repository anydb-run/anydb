//! Region retry, transaction-status verification and read-mode behavior.

#[path = "support/h2.rs"]
mod h2;

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  thread::Builder as ThreadBuilder,
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_kv::{
  CoprReq, CoprTask, DagPlan, ExecNode, KvClient, KvError, REQ_TYPE_DAG, ReadMode, RegionMeta,
  ScanReq, TiKvClient,
  rpc::{CheckTxnStatusReq, KvTxnRpc},
};
use anydb_kv_mock::{MockCluster, MockRegion, MockTiKvClient};
use anydb_kv_proto::{
  coprocessor, errorpb, kvrpcpb,
  metapb::{self, Peer, RegionEpoch},
  tikvpb::{
    BatchCommandsRequest, BatchCommandsResponse, BatchResp, batch_req::Cmd as BatchCmd, batch_resp,
  },
};
use anydb_tuple::encode_memcmp;
use h2::{H2Server, TransportCfg, open_channel, test_transport};
use hio::{Either, IoError, MockRuntime, sync::oneshot, time::timeout_at};
use hio_trait::ErrorKind;
use hipstr::LocalHipStr;
use prost::Message;

type TestResult = Result<(), KvError>;

fn check_txn_status_req(primary: Vec<u8>, lock_ts: u64) -> CheckTxnStatusReq {
  CheckTxnStatusReq {
    primary,
    lock_ts,
    caller_start_ts: lock_ts + 1,
    current_ts: lock_ts + 1,
    rollback_if_not_exist: false,
    resolving_pessimistic_lock: false,
    verify_is_primary: true,
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
  }
}

#[test]
fn transaction_status_reports_a_committed_transaction() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let key = codec.pack_key(b"undetermined");
    let start_ts = cluster.tso_one();
    let commit_ts = start_ts + 5;
    cluster.commit_write(
      vec![(key.clone(), Some(b"value".to_vec()))],
      start_ts,
      commit_ts,
      0,
    );
    let status = client
      .check_txn_status(check_txn_status_req(key, start_ts))
      .await?;
    assert_eq!(status.commit_ts, commit_ts);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn transaction_status_reports_an_unknown_transaction() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let lock_ts = cluster.tso_one();
    let status = client
      .check_txn_status(check_txn_status_req(codec.pack_key(b"missing"), lock_ts))
      .await?;
    assert_eq!(
      status.commit_ts, 0,
      "an unknown transaction was reported committed"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn stale_read_falls_back_to_the_leader() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let start_ts = cluster.tso_one();
    let commit_ts = cluster.tso_one();
    cluster.commit_write(
      vec![(codec.pack_key(b"fallback"), Some(b"value".to_vec()))],
      start_ts,
      commit_ts,
      0,
    );
    cluster.set_stale_not_ready(true);
    let pair_li = client
      .scan(ScanReq {
        begin: b"a".to_vec(),
        end: b"z".to_vec(),
        limit: 8,
        ts: commit_ts,
        mode: ReadMode::Follower,
        busy_threshold_ms: 0,
        not_fill_cache: false,
        request_source: LocalHipStr::from("external"),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    assert_eq!(pair_li, vec![(b"fallback".to_vec(), b"value".to_vec())]);
    assert_eq!(cluster.stale_fallback_cnt(), 1);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn follower_read_skips_witness_and_leader_peer() {
  let leader = Peer {
    id: 1,
    store_id: 101,
    role: 0,
    is_witness: false,
  };
  let follower = Peer {
    id: 2,
    store_id: 102,
    role: 0,
    is_witness: false,
  };
  let witness = Peer {
    id: 3,
    store_id: 103,
    role: 0,
    is_witness: true,
  };
  let meta = RegionMeta {
    id: 10,
    start_key: Vec::new(),
    end_key: Vec::new(),
    epoch: RegionEpoch {
      conf_ver: 1,
      version: 1,
    },
    leader: Some(leader),
    peer_li: vec![leader, witness, follower],
    term: 7,
    store_id: leader.store_id,
    bucket: None,
  };
  assert_eq!(meta.select_peer(ReadMode::Leader, 0), Some(&leader));
  assert_eq!(meta.select_peer(ReadMode::Follower, 0), Some(&follower));
  assert_eq!(meta.select_peer(ReadMode::StaleRead, 1), Some(&follower));
  assert_eq!(meta.select_peer(ReadMode::RcCheckTs, 0), Some(&leader));
}

#[test]
fn key_error_maps_retryable_and_abort_flag() {
  let retryable = kvrpcpb::KeyError {
    retryable: String::from("retry"),
    ..kvrpcpb::KeyError::default()
  };
  assert!(matches!(
    TiKvClient::key_error(retryable),
    KvError::Conflict
  ));
  let abort = kvrpcpb::KeyError {
    abort: String::from("abort"),
    ..kvrpcpb::KeyError::default()
  };
  assert!(matches!(
    TiKvClient::key_error(abort),
    KvError::RegionError(_)
  ));
}

fn encoded_region(region: &MockRegion, store_id: u64) -> metapb::Region {
  let mut start_key = Vec::new();
  encode_memcmp(&region.start_key, &mut start_key);
  let mut end_key = Vec::new();
  if !region.end_key.is_empty() {
    encode_memcmp(&region.end_key, &mut end_key);
  }
  metapb::Region {
    id: region.id,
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

#[test]
fn scan_retry_resumes_after_a_region_error() -> TestResult {
  // The retry stack plus the in-memory HTTP/2 server overflow the default test
  // thread stack in debug builds, so run the body on an explicitly sized one.
  let result = ThreadBuilder::new()
    .stack_size(16 * 1024 * 1024)
    .spawn(|| scan_retry_body().map_err(|error| error.to_string()))
    .map_err(|_| KvError::RegionError("scan retry thread spawn failed"))?
    .join()
    .map_err(|_| KvError::RegionError("scan retry thread panicked"))?;
  result.map_err(|_| KvError::RegionError("scan retry body failed"))?;
  Ok(())
}

fn scan_retry_body() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let region_li = cluster.region_li();
    let region = region_li
      .first()
      .ok_or(KvError::RegionError("missing mock region"))?
      .clone();
    let encoded = encoded_region(&region, region.store_id);
    let lock_info = kvrpcpb::LockInfo {
      primary_lock: codec.pack_key(b"b"),
      lock_version: 10,
      key: codec.pack_key(b"b"),
      lock_ttl: 3_000,
      txn_size: 1,
      lock_type: kvrpcpb::Op::Put as i32,
      lock_for_update_ts: 0,
      use_async_commit: false,
      min_commit_ts: 0,
      secondary_li: Vec::new(),
      duration_to_last_update_ms: 0,
      shared_lock_li: Vec::new(),
      is_txn_file: false,
    };

    let (channel, server_io) = open_channel(&rt)?;
    let scan_cnt = Rc::new(Cell::new(0_u32));
    let srv_scan_cnt = Rc::clone(&scan_cnt);
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let srv = hio::try_spawn_local(async move {
      let mut srv = H2Server::new(server_io.clone(), server_io);
      srv.handshake().await?;
      let mut stream_head_sent = false;
      loop {
        let next = srv.next_grpc_msg();
        match hio::select(
          &mut stop_rx,
          timeout_at(Instant::now() + Duration::from_secs(2), next),
        )
        .await
        {
          Either::Left(_) => break,
          Either::Right(Ok(Ok((stream_id, raw)))) => {
            if !stream_head_sent {
              srv.send_head(stream_id, false).await?;
              stream_head_sent = true;
            }
            let batch_req = BatchCommandsRequest::decode(raw.as_slice())
              .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
            let mut resp_li = Vec::with_capacity(batch_req.request_li.len());
            for req in batch_req.request_li {
              let resp = match req.cmd {
                Some(BatchCmd::Scan(scan_req)) => {
                  let index = srv_scan_cnt.get();
                  srv_scan_cnt.set(index.saturating_add(1));
                  match index {
                    0 => batch_resp::Cmd::Scan(kvrpcpb::ScanResponse {
                      pair_li: vec![
                        kvrpcpb::KvPair {
                          error: None,
                          key: scan_req.start_key.clone(),
                          value: b"v0".to_vec(),
                        },
                        kvrpcpb::KvPair {
                          error: Some(Box::new(kvrpcpb::KeyError {
                            locked: Some(Box::new(lock_info.clone())),
                            ..kvrpcpb::KeyError::default()
                          })),
                          key: lock_info.key.clone(),
                          value: Vec::new(),
                        },
                      ],
                      ..kvrpcpb::ScanResponse::default()
                    }),
                    1 => batch_resp::Cmd::Scan(kvrpcpb::ScanResponse {
                      region_error: Some(Box::new(errorpb::Error {
                        epoch_not_match: Some(Box::new(errorpb::EpochNotMatch {
                          current_region_li: vec![encoded.clone()],
                        })),
                        ..errorpb::Error::default()
                      })),
                      ..kvrpcpb::ScanResponse::default()
                    }),
                    _ => batch_resp::Cmd::Scan(kvrpcpb::ScanResponse {
                      pair_li: vec![kvrpcpb::KvPair {
                        error: None,
                        key: scan_req.start_key.clone(),
                        value: b"v2".to_vec(),
                      }],
                      ..kvrpcpb::ScanResponse::default()
                    }),
                  }
                }
                Some(BatchCmd::CheckTxnStatus(_)) => {
                  batch_resp::Cmd::CheckTxnStatus(kvrpcpb::CheckTxnStatusResponse {
                    action: kvrpcpb::Action::TtlExpireRollback as i32,
                    ..kvrpcpb::CheckTxnStatusResponse::default()
                  })
                }
                Some(BatchCmd::ResolveLock(_)) => {
                  batch_resp::Cmd::ResolveLock(kvrpcpb::ResolveLockResponse::default())
                }
                _ => return Err(IoError::new(ErrorKind::InvalidData)),
              };
              resp_li.push(BatchResp { cmd: Some(resp) });
            }
            let batch_resp = BatchCommandsResponse {
              response_li: resp_li,
              request_id_li: batch_req.request_id_li,
              transport_layer_load: 1,
              health_feedback: None,
            };
            srv.send_msg(stream_id, &batch_resp).await?;
          }
          Either::Right(_) => break,
        }
      }
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("spawn tikv mock failed"))?;

    let transport = test_transport(
      &rt,
      channel,
      TransportCfg::new(cluster.cluster_id(), region.store_id),
    );
    cluster.fill_cache(&mut transport.cache().borrow_mut());
    let client = transport.client_for(codec);
    let pair_li = client
      .scan(ScanReq {
        begin: b"a".to_vec(),
        end: b"z".to_vec(),
        limit: 4,
        ts: cluster.tso_one(),
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: false,
        request_source: LocalHipStr::from("external"),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    let _ = stop_tx.send(());
    let _ = srv.await;
    assert_eq!(pair_li.len(), 2, "scan dropped a retried page: {pair_li:?}");
    assert_eq!(pair_li[0].0, b"a");
    assert_ne!(
      pair_li[1].0, b"a",
      "the retried scan re-read the region head"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn descending_index_scan_pages_toward_the_lower_bound() -> TestResult {
  let result = ThreadBuilder::new()
    .stack_size(16 * 1024 * 1024)
    .spawn(|| desc_paging_body().map_err(|error| error.to_string()))
    .map_err(|_| KvError::RegionError("desc paging thread spawn failed"))?
    .join()
    .map_err(|_| KvError::RegionError("desc paging thread panicked"))?;
  result.map_err(|_| KvError::RegionError("desc paging body failed"))?;
  Ok(())
}

fn desc_paging_body() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let region = cluster
      .region_li()
      .first()
      .cloned()
      .ok_or(KvError::RegionError("missing mock region"))?;
    let (channel, server_io) = open_channel(&rt)?;
    let recorded = Rc::new(RefCell::new(Vec::<(Vec<u8>, Vec<u8>)>::new()));
    let srv_recorded = Rc::clone(&recorded);
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let srv = hio::try_spawn_local(async move {
      let mut srv = H2Server::new(server_io.clone(), server_io);
      srv.handshake().await?;
      loop {
        let next = srv.next_grpc_msg();
        match hio::select(
          &mut stop_rx,
          timeout_at(Instant::now() + Duration::from_secs(2), next),
        )
        .await
        {
          Either::Left(_) => break,
          Either::Right(Ok(Ok((stream_id, raw)))) => {
            let req = coprocessor::Request::decode(raw.as_slice())
              .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
            let range = req
              .range_li
              .first()
              .cloned()
              .ok_or_else(|| IoError::new(ErrorKind::InvalidData))?;
            let first = srv_recorded.borrow().is_empty();
            srv_recorded
              .borrow_mut()
              .push((range.start.clone(), range.end.clone()));
            // The first page covers the upper half; the second covers down to
            // the lower bound and stops the loop.
            let resp = if first {
              let mut mid = range.start.clone();
              mid.push(0);
              coprocessor::Response {
                range: Some(coprocessor::KeyRange {
                  start: mid,
                  end: range.end,
                }),
                ..coprocessor::Response::default()
              }
            } else {
              coprocessor::Response {
                range: Some(range),
                ..coprocessor::Response::default()
              }
            };
            srv.send_head(stream_id, false).await?;
            srv.send_msg(stream_id, &resp).await?;
            srv.send_head(stream_id, true).await?;
          }
          Either::Right(_) => break,
        }
      }
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("spawn tikv mock failed"))?;

    let transport = test_transport(
      &rt,
      channel,
      TransportCfg::new(cluster.cluster_id(), region.store_id),
    );
    cluster.fill_cache(&mut transport.cache().borrow_mut());
    let client = transport.client_for(codec.clone());
    let task_range = codec.pack_range(b"a", b"z");
    let mut plan = DagPlan::index_scan(1024, 7, Vec::new(), false, Vec::new());
    match &mut plan.root {
      ExecNode::IndexScan { desc, .. } => *desc = true,
      _other => return Err(KvError::Coprocessor("not an index scan")),
    }
    let req = CoprReq {
      dag_data: Rc::from(plan.to_dag_request().encode_to_vec()),
      out_field_li: Vec::new(),
      task_li: vec![CoprTask {
        region_id: region.id,
        store_id: region.store_id,
        range: coprocessor::KeyRange {
          start: task_range.start.clone(),
          end: task_range.end.clone(),
        },
      }],
      desc: true,
      start_ts: 1,
      paging_size: 2,
      is_cache_enabled: false,
      cache_if_match_version: 0,
      req_type: REQ_TYPE_DAG,
      single_region: true,
      single_page: false,
      read_mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      not_fill_cache: false,
      request_source: LocalHipStr::from("external"),
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
    };
    let _batch = client.coprocessor(req).await?;
    let _ = stop_tx.send(());
    let _ = srv.await;
    let recorded = recorded.borrow();
    assert_eq!(recorded.len(), 2, "descending paging did not continue");
    assert_eq!(recorded[0].0, task_range.start);
    assert_eq!(recorded[1].0, task_range.start);
    assert!(
      recorded[1].1 > recorded[0].0,
      "the second page did not shrink the upper bound"
    );
    assert!(
      recorded[1].1 < recorded[0].1,
      "the upper bound did not advance from resp.range.start"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
