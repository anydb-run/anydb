//! Unit tests verifying TiKV `resource_group` pass-through across requests and retries.

#[path = "support/batch_h2.rs"]
pub mod batch_h2;
#[path = "support/destroy_h2.rs"]
pub mod destroy_h2;
pub mod support;

use std::{
  cell::RefCell,
  error::Error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{KeyspaceId, TimeoutBudget};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  ContextCfg, CoprReq, CoprTask, DEFAULT_RESOURCE_GROUP, DagPlan, DestroyReq, GetReq,
  KeyspaceCodec, KvClient, MutationEntry, REQ_TYPE_DAG, ReadMode, RetryCfg, ScanLockReq, ScanReq,
  TiKvTransport,
  rpc::{KvTxnRpc, PrewriteReq},
  unsafe_destroy_range,
};
use anydb_kv_proto::{
  coprocessor,
  errorpb::{self, EpochNotMatch, NotLeader},
  kvrpcpb::{
    Context, GetResponse, HealthFeedback, PrewriteResponse, ScanLockResponse, ScanResponse,
  },
  metapb::{Peer, Region, RegionEpoch, Store, StoreState},
  pdpb::{GetStoreRequest, GetStoreResponse, ResponseHeader},
  tikvpb::{BatchCommandsRequest, BatchCommandsResponse, BatchResp, batch_req, batch_resp},
  tipb,
};
use anydb_tuple::encode_i64;
use batch_h2::{spawn_batch_pd, spawn_batch_store};
use destroy_h2::{StoreReply, make_store, spawn_mock_pd, spawn_mock_store};
use hio::{Either, IoError, MockRuntime, Runtime, chan::oneshot, select, try_spawn_local};
use hio_trait::ErrorKind;
use hipstr::LocalHipStr;
use prost::Message;
use support::{H2Server, bootstrap_channel, seed_region_cache, send_unary, shared_test_transport};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type GroupLog = Rc<RefCell<Vec<(&'static str, String)>>>;

#[path = "../../../dev/kv_mock/tests/support/mock_pair.rs"]
mod mock;
use mock::mock_pair;

fn test_codec() -> KeyspaceCodec {
  KeyspaceCodec::new(KeyspaceId::new(11).expect("valid keyspace"), "ks_rg")
}

#[test]
fn layered_resource_groups_map_workload_sources() -> TestResult {
  KeyspaceCodec::register_layered_resource_groups([
    "grp_high",
    "grp_std",
    "grp_olap",
    "grp_throttled",
    "grp_meta",
    "grp_bg",
  ]);
  let codec = test_codec();
  let group_of = |base: &str, source: &str| {
    codec
      .build_context(ContextCfg {
        resource_group: base,
        request_source: source,
        ..ContextCfg::default()
      })
      .map(|ctx| {
        ctx
          .resource_control_context
          .map(|control| control.resource_group_name)
          .unwrap_or_default()
      })
  };
  assert_eq!(group_of("grp_std", "external_oltp_high")?, "grp_high");
  assert_eq!(group_of("grp_std", "external_oltp_std")?, "grp_std");
  assert_eq!(group_of("grp_std", "external_olap_batch")?, "grp_olap");
  assert_eq!(group_of("grp_std", "external_throttled")?, "grp_throttled");
  assert_eq!(group_of("grp_std", "internal_ddl")?, "grp_bg");
  assert_eq!(group_of("grp_std", "internal_catalog")?, "grp_meta");
  assert_eq!(group_of("grp_meta", "internal_usage")?, "grp_meta");
  assert_eq!(group_of("grp_std", "custom_label")?, "grp_std");
  assert_eq!(
    group_of(DEFAULT_RESOURCE_GROUP, "external")?,
    DEFAULT_RESOURCE_GROUP
  );
  KeyspaceCodec::clear_layered_resource_groups();
  Ok(())
}

fn table_key(table_id: i64, suffix: &[u8]) -> Vec<u8> {
  let mut out = vec![b't'];
  out.extend_from_slice(&encode_i64(table_id));
  out.extend_from_slice(suffix);
  out
}

#[test]
fn context_cfg_normalizes_empty_resource_group_to_default() -> TestResult {
  let codec = test_codec();
  let def = codec.build_context(ContextCfg::default())?;
  assert_eq!(
    def
      .resource_control_context
      .as_ref()
      .map(|ctx| ctx.resource_group_name.as_str()),
    Some(DEFAULT_RESOURCE_GROUP)
  );
  let blank = codec.build_context(ContextCfg {
    resource_group: "   ",
    ..ContextCfg::default()
  })?;
  assert_eq!(
    blank
      .resource_control_context
      .as_ref()
      .map(|ctx| ctx.resource_group_name.as_str()),
    Some(DEFAULT_RESOURCE_GROUP)
  );
  let custom = codec.build_context(ContextCfg {
    resource_group: " anydb_external ",
    ..ContextCfg::default()
  })?;
  assert_eq!(
    custom
      .resource_control_context
      .as_ref()
      .map(|ctx| ctx.resource_group_name.as_str()),
    Some("anydb_external")
  );
  Ok(())
}

#[test]
fn kv_batch_requests_and_retries_carry_configured_resource_group() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec();
    let seen_group_li: GroupLog = Rc::new(RefCell::new(Vec::new()));
    let srv_group_li = Rc::clone(&seen_group_li);
    let first_get = Rc::new(RefCell::new(true));
    let retry_epoch = RegionEpoch {
      conf_ver: 1,
      version: 2,
    };
    let region_pb = Region {
      id: 1,
      start_key: Vec::new(),
      end_key: Vec::new(),
      region_epoch: Some(retry_epoch),
      peer_li: vec![Peer {
        id: 1,
        store_id: 1,
        role: 0,
        is_witness: false,
      }],
      ..Default::default()
    };

    let store = spawn_batch_store(Rc::new(move |_, req| {
      let srv_group_li = Rc::clone(&srv_group_li);
      let first_get = Rc::clone(&first_get);
      let region_pb = region_pb.clone();
      Box::pin(async move {
        let group_of = |ctx: Option<&Context>| {
          ctx
            .and_then(|c| c.resource_control_context.as_ref())
            .map(|r| r.resource_group_name.clone())
            .unwrap_or_default()
        };
        let cmd = match req.cmd {
          Some(batch_req::Cmd::Get(call)) => {
            srv_group_li
              .borrow_mut()
              .push(("get", group_of(call.context.as_ref())));
            let mut is_first = first_get.borrow_mut();
            if *is_first {
              *is_first = false;
              batch_resp::Cmd::Get(GetResponse {
                region_error: Some(Box::new(errorpb::Error {
                  epoch_not_match: Some(Box::new(EpochNotMatch {
                    current_region_li: vec![region_pb],
                  })),
                  ..Default::default()
                })),
                ..Default::default()
              })
            } else {
              batch_resp::Cmd::Get(GetResponse {
                value: b"ok".to_vec(),
                ..Default::default()
              })
            }
          }
          Some(batch_req::Cmd::BatchGet(call)) => {
            srv_group_li
              .borrow_mut()
              .push(("batch_get", group_of(call.context.as_ref())));
            batch_resp::Cmd::BatchGet(Default::default())
          }
          Some(batch_req::Cmd::Scan(call)) => {
            srv_group_li
              .borrow_mut()
              .push(("scan", group_of(call.context.as_ref())));
            batch_resp::Cmd::Scan(ScanResponse::default())
          }
          Some(batch_req::Cmd::ScanLock(call)) => {
            srv_group_li
              .borrow_mut()
              .push(("scan_lock", group_of(call.context.as_ref())));
            batch_resp::Cmd::ScanLock(ScanLockResponse::default())
          }
          Some(batch_req::Cmd::Prewrite(call)) => {
            srv_group_li
              .borrow_mut()
              .push(("prewrite", group_of(call.context.as_ref())));
            batch_resp::Cmd::Prewrite(PrewriteResponse::default())
          }
          _ => batch_resp::Cmd::Empty(Default::default()),
        };
        BatchResp { cmd: Some(cmd) }
      })
    }))?;

    let pd = spawn_batch_pd(store.addr.clone(), Rc::new(RefCell::new(Vec::new()))).await?;
    let (boot_ch, boot_stop, boot_task) = bootstrap_channel().await?;
    let transport = TiKvTransport::from_pd(Rc::clone(&pd.pd), Rc::new(boot_ch), None);
    seed_region_cache(
      &mut transport.cache().borrow_mut(),
      &codec,
      &[b"a".to_vec()],
      1,
    );
    let client = transport
      .client_for(codec.clone())
      .with_retry_cfg(RetryCfg {
        max_attempt: 3,
        ..RetryCfg::default()
      })
      .with_resource_group("anydb_external");
    assert_eq!(client.resource_group(), "anydb_external");
    assert_eq!(
      client.clone().with_resource_group(" ").resource_group(),
      DEFAULT_RESOURCE_GROUP
    );

    let val = client
      .get(GetReq {
        key_li: vec![b"a".to_vec()],
        ts: 10,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    assert_eq!(val, vec![Some(b"ok".to_vec())]);

    let _ = client
      .get(GetReq {
        key_li: vec![b"a".to_vec(), b"b".to_vec()],
        ts: 10,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;

    let _ = client
      .scan(ScanReq {
        begin: b"a".to_vec(),
        end: b"z".to_vec(),
        limit: 10,
        ts: 10,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: false,
        request_source: LocalHipStr::from("external"),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;

    let _ = client
      .scan_lock(ScanLockReq {
        start: b"a".to_vec(),
        end: b"z".to_vec(),
        max_version: 10,
        limit: 10,
        max_byte: 0,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;

    let _ = KvTxnRpc::prewrite(
      &client,
      PrewriteReq {
        mutation_li: Rc::new(vec![MutationEntry::put(b"a", b"v")]),
        primary: b"a".to_vec(),
        secondary_li: Vec::new(),
        start_ts: 10,
        lock_ttl: 3000,
        txn_size: 1,
        min_commit_ts: 0,
        try_one_pc: true,
        use_async_commit: false,
        max_commit_ts: 0,
        for_update_ts: 0,
        txn_source: 0,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      },
    )
    .await?;

    let recorded = seen_group_li.borrow().clone();
    assert_eq!(
      recorded.as_slice(),
      &[
        ("get", String::from("anydb_external")),
        ("get", String::from("anydb_external")),
        ("batch_get", String::from("anydb_external")),
        ("scan", String::from("anydb_external")),
        ("scan_lock", String::from("anydb_external")),
        ("prewrite", String::from("anydb_external")),
      ]
    );
    let _ = boot_stop.send(());
    let _ = boot_task.await;
    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn coprocessor_and_retry_carry_configured_resource_group() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = test_codec();
    let (client_io, server_io) = mock_pair(&rt)?;
    let channel = GrpcChannel::from_split("mock", client_io.clone(), client_io, H2Cfg::default())?;
    let seen_group_li: Rc<RefCell<Vec<String>>> = Rc::new(RefCell::new(Vec::new()));
    let srv_group_li = Rc::clone(&seen_group_li);
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let srv = try_spawn_local(async move {
      let mut srv = H2Server::new(server_io.clone(), server_io);
      srv.handshake().await?;
      let (store_id_stream, store_raw) = srv.next_grpc_msg().await?;
      let store_req = GetStoreRequest::decode(store_raw.as_slice())
        .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      let store_resp = GetStoreResponse {
        header: Some(ResponseHeader {
          cluster_id: 9,
          error: None,
        }),
        store: Some(Store {
          id: store_req.store_id,
          address: String::from("test://bootstrap"),
          state: StoreState::Up as i32,
          ..Default::default()
        }),
      };
      send_unary(&mut srv, store_id_stream, &store_resp).await?;

      let mut attempt = 0_u32;
      let mut head_sent = false;
      let mut stop_rx = stop_rx;
      loop {
        let next = match select(srv.next_grpc_msg(), &mut stop_rx).await {
          Either::Left(Ok(pair)) => pair,
          Either::Left(Err(_)) | Either::Right(_) => break,
        };
        let (stream_id, raw) = next;
        let batch = BatchCommandsRequest::decode(raw.as_slice())
          .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
        if !head_sent {
          srv.send_head(stream_id, false).await?;
          head_sent = true;
        }
        let mut resp_li = Vec::with_capacity(batch.request_li.len());
        for req in batch.request_li {
          let Some(batch_req::Cmd::Coprocessor(copr_req)) = req.cmd else {
            return Err(IoError::new(ErrorKind::InvalidData));
          };
          let group = copr_req
            .context
            .as_ref()
            .and_then(|c| c.resource_control_context.as_ref())
            .map(|r| r.resource_group_name.clone())
            .unwrap_or_default();
          srv_group_li.borrow_mut().push(group);
          let resp = if !copr_req.task_li.is_empty() {
            let data = tipb::SelectResponse::default().encode_to_vec();
            coprocessor::Response {
              data: data.clone(),
              batch_response_li: copr_req
                .task_li
                .iter()
                .map(|task| coprocessor::StoreBatchTaskResponse {
                  task_id: task.task_id,
                  data: data.clone(),
                  ..coprocessor::StoreBatchTaskResponse::default()
                })
                .collect(),
              ..coprocessor::Response::default()
            }
          } else if attempt == 0 {
            attempt += 1;
            coprocessor::Response {
              region_error: Some(Box::new(errorpb::Error {
                not_leader: Some(Box::new(NotLeader {
                  region_id: 1,
                  leader: Some(Peer {
                    id: 1,
                    store_id: 1,
                    ..Default::default()
                  }),
                })),
                ..Default::default()
              })),
              ..Default::default()
            }
          } else {
            coprocessor::Response::default()
          };
          resp_li.push(BatchResp {
            cmd: Some(batch_resp::Cmd::Coprocessor(resp)),
          });
        }
        srv
          .send_msg(
            stream_id,
            &BatchCommandsResponse {
              response_li: resp_li,
              request_id_li: batch.request_id_li,
              transport_layer_load: 7,
              health_feedback: Some(HealthFeedback {
                store_id: 1,
                feedback_seq_no: u64::from(attempt),
                slow_score: 100,
              }),
            },
          )
          .await?;
      }
      Ok::<(), IoError>(())
    })?;

    let transport = shared_test_transport(channel, 9);
    seed_region_cache(
      &mut transport.cache().borrow_mut(),
      &codec,
      &[b"a".to_vec()],
      1,
    );
    let client = transport
      .client_for(codec.clone())
      .with_resource_group("anydb_internal");
    let window_before = client.window(1).limit();
    let plan = DagPlan::table_scan(1024, Vec::new());
    let req = CoprReq {
      dag_data: Rc::from(plan.to_dag_request().encode_to_vec()),
      out_field_li: Vec::new(),
      task_li: vec![CoprTask {
        region_id: 1,
        store_id: 1,
        range: coprocessor::KeyRange {
          start: codec.pack_key(b"a"),
          end: codec.pack_key(b"z"),
        },
      }],
      desc: false,
      start_ts: 10,
      paging_size: 0,
      is_cache_enabled: false,
      cache_if_match_version: 0,
      req_type: REQ_TYPE_DAG,
      single_region: true,
      single_page: false,
      read_mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      not_fill_cache: false,
      request_source: LocalHipStr::from("internal_usage"),
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
    };
    client.coprocessor(req).await?;
    let range = coprocessor::KeyRange {
      start: codec.pack_key(b"a"),
      end: codec.pack_key(b"z"),
    };
    let store_req = CoprReq {
      dag_data: Rc::from(plan.to_dag_request().encode_to_vec()),
      out_field_li: Vec::new(),
      task_li: vec![
        CoprTask {
          region_id: 1,
          store_id: 1,
          range: range.clone(),
        },
        CoprTask {
          region_id: 2,
          store_id: 1,
          range,
        },
      ],
      desc: false,
      start_ts: 10,
      paging_size: 0,
      is_cache_enabled: false,
      cache_if_match_version: 0,
      req_type: REQ_TYPE_DAG,
      single_region: false,
      single_page: false,
      read_mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      not_fill_cache: false,
      request_source: LocalHipStr::from("internal_usage"),
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
    };
    client.coprocessor(store_req).await?;
    assert!(client.window(1).limit() < window_before);
    let _ = stop_tx.send(());
    let _ = srv.await;
    assert_eq!(
      seen_group_li.borrow().as_slice(),
      &[
        String::from("anydb_internal"),
        String::from("anydb_internal"),
        String::from("anydb_internal")
      ]
    );
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn destroy_range_carries_client_and_per_request_resource_group() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec();
    let store = spawn_mock_store(StoreReply::Ok, Duration::ZERO, None, None)?;
    let pd = spawn_mock_pd(vec![make_store(
      1,
      &store.addr,
      StoreState::Up,
      Some("tikv"),
    )])
    .await?;
    let client = pd
      .transport
      .client_for(codec.clone())
      .with_resource_group("anydb_internal");

    let start = table_key(1024, b"");
    let end = table_key(1025, b"");
    unsafe_destroy_range(
      &client,
      &start,
      &end,
      1024,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await?;

    let req = DestroyReq::new(
      codec.pack_key(&start),
      codec.pack_key(&end),
      TimeoutBudget::empty(),
      Instant::now(),
    )?
    .with_resource_group("anydb_gc_override");
    client.destroy_range(req).await?;

    let seen: Vec<String> = store
      .req_li
      .borrow()
      .iter()
      .map(|r| {
        r.context
          .as_ref()
          .and_then(|c| c.resource_control_context.as_ref())
          .map(|rc| rc.resource_group_name.clone())
          .unwrap_or_default()
      })
      .collect();
    assert_eq!(
      seen,
      vec![
        String::from("anydb_internal"),
        String::from("anydb_gc_override"),
      ]
    );

    pd.shutdown().await;
    store.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn transport_layer_load_drives_window_and_recovers() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = test_codec();
    let (client_io, server_io) = mock_pair(&rt)?;
    let channel = GrpcChannel::from_split("mock", client_io.clone(), client_io, H2Cfg::default())?;
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let srv = try_spawn_local(async move {
      let mut srv = H2Server::new(server_io.clone(), server_io);
      srv.handshake().await?;
      let (store_id_stream, store_raw) = srv.next_grpc_msg().await?;
      let store_req = GetStoreRequest::decode(store_raw.as_slice())
        .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
      let store_resp = GetStoreResponse {
        header: Some(ResponseHeader {
          cluster_id: 9,
          error: None,
        }),
        store: Some(Store {
          id: store_req.store_id,
          address: String::from("test://bootstrap"),
          state: StoreState::Up as i32,
          ..Default::default()
        }),
      };
      send_unary(&mut srv, store_id_stream, &store_resp).await?;

      let mut load_li = [280_u64, 0, 0].into_iter();
      let mut head_sent = false;
      let mut stop_rx = stop_rx;
      loop {
        let next = match select(srv.next_grpc_msg(), &mut stop_rx).await {
          Either::Left(Ok(pair)) => pair,
          Either::Left(Err(_)) | Either::Right(_) => break,
        };
        let (stream_id, raw) = next;
        let batch = BatchCommandsRequest::decode(raw.as_slice())
          .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
        if !head_sent {
          srv.send_head(stream_id, false).await?;
          head_sent = true;
        }
        let Some(load) = load_li.next() else {
          break;
        };
        let mut resp_li = Vec::with_capacity(batch.request_li.len());
        for req in batch.request_li {
          let Some(batch_req::Cmd::Get(_)) = req.cmd else {
            return Err(IoError::new(ErrorKind::InvalidData));
          };
          resp_li.push(BatchResp {
            cmd: Some(batch_resp::Cmd::Get(GetResponse {
              value: b"ok".to_vec(),
              ..Default::default()
            })),
          });
        }
        srv
          .send_msg(
            stream_id,
            &BatchCommandsResponse {
              response_li: resp_li,
              request_id_li: batch.request_id_li,
              transport_layer_load: load,
              health_feedback: None,
            },
          )
          .await?;
      }
      Ok::<(), IoError>(())
    })?;

    let transport = shared_test_transport(channel, 9);
    seed_region_cache(
      &mut transport.cache().borrow_mut(),
      &codec,
      &[b"a".to_vec()],
      1,
    );
    let client = transport.client_for(codec.clone());
    let get_req = || GetReq {
      key_li: vec![b"a".to_vec()],
      ts: 10,
      mode: ReadMode::Leader,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    };

    let before = client.window(1).limit();
    assert_eq!(client.get(get_req()).await?, vec![Some(b"ok".to_vec())]);
    let throttled = client.window(1).limit();
    assert!(throttled < before);
    assert_eq!(transport.health_score(1), None);

    assert_eq!(client.get(get_req()).await?, vec![Some(b"ok".to_vec())]);
    let recovered = client.window(1).limit();
    assert!(recovered > throttled);

    assert_eq!(client.get(get_req()).await?, vec![Some(b"ok".to_vec())]);
    assert!(client.window(1).limit() > recovered);

    let _ = stop_tx.send(());
    let _ = srv.await;
    Ok::<(), Box<dyn Error>>(())
  })
}
