//! r10k4: warm routing and store batching honor the caller's timeout budget.

use std::{
  cell::Cell,
  error::Error,
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{KeyspaceId, TimeoutBudget, TimeoutKind};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CoprReq, CoprTask, KeyspaceCodec, KvClient, KvError, LocalRegionCache, PdClient, REQ_TYPE_DAG,
  ReadMode, TiKvTransport,
};
use anydb_kv_proto::{
  coprocessor,
  pdpb::{BatchScanRegionsRequest, GetRegionResponse, ResponseHeader},
  tikvpb::BatchResp,
};
use hio::{
  Either, IoResult, JoinHandle, Runtime, chan::oneshot, select, tcp::listen, time::sleep,
  try_spawn_local,
};
use hipstr::LocalHipStr;

use super::{
  script::{TestResult, fast_retry_cfg, ready_pd_region, spawn_batch_store, spawn_scripted_pd},
  support::{H2Server, bootstrap_channel, send_unary},
};

const CLUSTER_ID: u64 = 9;

fn test_codec() -> KeyspaceCodec {
  KeyspaceCodec::new(KeyspaceId::new(9).expect("valid keyspace"), "ks_r10k4")
}

fn statement_budget(remain: Duration) -> TimeoutBudget {
  TimeoutBudget::new(Some(Instant::now() + remain), None, None)
}

async fn spawn_blocking_get_region_pd(block: Duration) -> Result<BlockingPd, Box<dyn Error>> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
  let addr = listener.local_addr()?;
  let (stop_tx, stop_rx) = oneshot::channel::<()>();
  let task = try_spawn_local(async move {
    let mut stop_rx = stop_rx;
    let stream = match select(listener.accept(), &mut stop_rx).await {
      Either::Left(Ok((stream, _))) => stream,
      Either::Left(Err(error)) => return Err(error),
      Either::Right(_) => return Ok(()),
    };
    let (rx, tx) = stream.into_split();
    let mut srv = H2Server::new(rx, tx);
    srv.handshake().await?;
    loop {
      let (id, _raw) = match select(srv.next_grpc_msg(), &mut stop_rx).await {
        Either::Left(Ok(item)) => item,
        Either::Left(Err(error)) => return Err(error),
        Either::Right(_) => return Ok(()),
      };
      match select(sleep(block), &mut stop_rx).await {
        Either::Left(()) => {}
        Either::Right(_) => return Ok(()),
      }
      let resp = GetRegionResponse {
        header: Some(ResponseHeader {
          cluster_id: CLUSTER_ID,
          ..ResponseHeader::default()
        }),
        ..GetRegionResponse::default()
      };
      send_unary(&mut srv, id, &resp).await?;
    }
  })?;
  let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default()).await?;
  let pd = Rc::new(PdClient::with_channel(
    channel,
    CLUSTER_ID,
    addr.to_string(),
  ));
  Ok((pd, stop_tx, task))
}

type BlockingPd = (
  Rc<PdClient>,
  oneshot::OneshotTx<()>,
  JoinHandle<IoResult<()>>,
);

#[test]
fn warm_prefix_and_store_batch_time_out_when_pd_blocks() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let store = spawn_batch_store(Rc::new(|_, _| Box::pin(async { BatchResp::default() })))?;
    let pd = spawn_scripted_pd(
      store,
      Rc::new(|_, _| {
        Box::pin(async {
          sleep(Duration::from_millis(400)).await;
          vec![ready_pd_region(1, &[], &[], 1)]
        })
      }),
    )
    .await?;
    let codec = test_codec();
    let client = pd
      .transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg(2, 8));

    let started = Instant::now();
    let err = client
      .warm_prefix(b"a", b"z", 16, statement_budget(Duration::from_millis(50)))
      .await
      .expect_err("blocked PD must expire the warm prefix budget");
    assert!(matches!(err, KvError::Timeout(TimeoutKind::Statement)));
    assert!(started.elapsed() < Duration::from_millis(300));

    *client.cache().borrow_mut() = LocalRegionCache::new(64);
    let range = codec.pack_range(b"a", b"z");
    let task = CoprTask {
      region_id: 0,
      store_id: 1,
      range: coprocessor::KeyRange {
        start: range.start.clone(),
        end: range.end.clone(),
      },
    };
    let req = CoprReq {
      dag_data: Rc::from(Vec::new()),
      out_field_li: Vec::new(),
      task_li: vec![task.clone(), task],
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
      not_fill_cache: true,
      request_source: LocalHipStr::from("r10k4_test"),
      budget: statement_budget(Duration::from_millis(50)),
      now: Instant::now(),
    };
    let started = Instant::now();
    let err = client
      .coprocessor(req)
      .await
      .expect_err("blocked PD must expire the store-batch budget");
    assert!(matches!(err, KvError::Timeout(TimeoutKind::Statement)));
    assert!(started.elapsed() < Duration::from_millis(300));

    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn warm_suffix_times_out_when_pd_blocks() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let (pd, stop_tx, poll_task) = spawn_blocking_get_region_pd(Duration::from_millis(400)).await?;
    let (boot_ch, boot_stop, boot_task) = bootstrap_channel().await?;
    let transport = TiKvTransport::from_pd(Rc::clone(&pd), Rc::new(boot_ch), None);
    let client = transport.client_for(test_codec());

    let started = Instant::now();
    let err = client
      .warm_suffix(b"a", b"z", 16, statement_budget(Duration::from_millis(50)))
      .await
      .expect_err("blocked PD must expire the warm suffix budget");
    assert!(matches!(err, KvError::Timeout(TimeoutKind::Statement)));
    assert!(started.elapsed() < Duration::from_millis(300));

    let _ = stop_tx.send(());
    let _ = poll_task.await;
    let _ = boot_stop.send(());
    let _ = boot_task.await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn warm_prefix_batches_contiguous_regions_into_one_scan() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let store = spawn_batch_store(Rc::new(|_, _| Box::pin(async { BatchResp::default() })))?;
    let seen_limit = Rc::new(Cell::new(0_i32));
    let limit_ref = Rc::clone(&seen_limit);
    let pd = spawn_scripted_pd(
      store,
      Rc::new(move |_, req: BatchScanRegionsRequest| {
        limit_ref.set(req.limit);
        Box::pin(async move {
          (0..64_u64)
            .map(|idx| {
              let start = if idx == 0 {
                Vec::new()
              } else {
                vec![b'a', idx as u8]
              };
              let end = if idx == 63 {
                Vec::new()
              } else {
                vec![b'a', (idx + 1) as u8]
              };
              ready_pd_region(idx + 1, &start, &end, 1)
            })
            .collect()
        })
      }),
    )
    .await?;
    let client = pd.transport.client_for(test_codec());
    *client.cache().borrow_mut() = LocalRegionCache::new(128);
    client
      .warm_prefix(b"a", b"z", 64, TimeoutBudget::empty())
      .await?;
    assert_eq!(pd.scan_cnt.get(), 1, "one BatchScanRegions must warm every region");
    assert_eq!(seen_limit.get(), 64);
    assert_eq!(client.cache().borrow().len(), 64);
    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })?;
  Ok(())
}
