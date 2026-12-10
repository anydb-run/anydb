//! Single-core shared `TiKvTransport`, `KeyspaceLayout` resolution and per-keyspace clients
//! multiplexing over one HTTP/2 connection, and single-keyspace transaction guards.

#[path = "support/h2.rs"]
mod h2;

use std::{
  cell::Cell,
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{EngineKind, KeyspaceId, KeyspaceLayout, KeyspaceSlot, TimeoutBudget};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CommitKind, GetReq, KeyspaceCodec, KvClient, KvError, PdClient, ReadMode, RegionMeta, TiKvClient,
  TiKvTransport, TiKvTxn, TxnCfg, resolve_keyspace_layout,
};
use anydb_kv_mock::{MockCluster, begin_mock};
use anydb_kv_proto::{
  keyspacepb::{KeyspaceMeta, KeyspaceState, LoadKeyspaceRequest, LoadKeyspaceResponse},
  kvrpcpb::{PrewriteResponse, StoreSafeTsRequest, StoreSafeTsResponse},
  metapb::{Peer, RegionEpoch, Store, StoreState},
  pdpb,
  tikvpb::{
    BatchCommandsRequest, BatchCommandsResponse, BatchResp, batch_req::Cmd as BatchCmd, batch_resp,
  },
};
use h2::{H2Server, TransportCfg, open_channel, test_transport};
use hio::{
  Either, IoError, MockRuntime, Runtime,
  buf::{AsyncReadRent, AsyncWriteRent},
  sync::oneshot,
  tcp::listen,
  time::{sleep, timeout_at},
};
use hio_trait::{ErrorKind, IoResult};
use ihash::{HashMap, HashMapExt};
use prost::Message;

/// Resets one response stream so the client sees it as terminated.
async fn send_reset<Rx: AsyncReadRent, Tx: AsyncWriteRent>(
  srv: &mut H2Server<Rx, Tx>,
  id: u32,
) -> IoResult<()> {
  let frame = H2Server::<Rx, Tx>::frame(3, 0, id, &8_u32.to_be_bytes());
  srv.write_raw(&frame).await
}

/// Serves `GetStore` over a real loopback connection for the runtime tests.
async fn pd_over_tcp(cluster_id: u64, store_addr: String) -> Result<PdClient, KvError> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))
    .map_err(|_| KvError::RegionError("bind pd listener failed"))?;
  let addr = listener
    .local_addr()
    .map_err(|_| KvError::RegionError("read pd listener address failed"))?;
  let _srv = hio::try_spawn_local(async move {
    let Ok((stream, _peer)) = listener.accept().await else {
      return;
    };
    let (rx, tx) = stream.into_split();
    let mut srv = H2Server::new(rx, tx);
    if srv.handshake().await.is_err() {
      return;
    }
    loop {
      let Ok((stream_id, raw)) = srv.next_grpc_msg().await else {
        break;
      };
      let Ok(req) = pdpb::GetStoreRequest::decode(raw.as_slice()) else {
        continue;
      };
      let resp = pdpb::GetStoreResponse {
        header: Some(pdpb::ResponseHeader {
          cluster_id,
          error: None,
        }),
        store: Some(Store {
          id: req.store_id,
          address: store_addr.clone(),
          state: StoreState::Up as i32,
          ..Store::default()
        }),
      };
      if srv.send_head(stream_id, false).await.is_err()
        || srv.send_msg(stream_id, &resp).await.is_err()
        || srv.send_head(stream_id, true).await.is_err()
      {
        break;
      }
    }
  })
  .map_err(|_| KvError::RegionError("spawn pd listener failed"))?;
  let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default()).await?;
  Ok(PdClient::with_channel(
    channel,
    cluster_id,
    addr.to_string(),
  ))
}

type TestResult<T = ()> = Result<T, KvError>;

fn region_covering_every_keyspace() -> RegionMeta {
  RegionMeta {
    id: 101,
    start_key: b"x".to_vec(),
    end_key: b"y".to_vec(),
    epoch: RegionEpoch {
      conf_ver: 1,
      version: 1,
    },
    leader: Some(Peer {
      id: 1,
      store_id: 1,
      role: 0,
      is_witness: false,
    }),
    peer_li: vec![Peer {
      id: 1,
      store_id: 1,
      role: 0,
      is_witness: false,
    }],
    term: 1,
    store_id: 1,
    bucket: None,
  }
}
#[test]
fn resolve_keyspace_layout_resolves_slot_and_rejects_missing_when_disabled() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let layout = KeyspaceLayout::new("tenant_a")?;
    let slot_li = [
      KeyspaceSlot::Sys,
      KeyspaceSlot::Engine(EngineKind::Pg),
      KeyspaceSlot::Engine(EngineKind::Valkey),
    ];

    // auto_create = false rejects missing keyspaces.
    let err = resolve_keyspace_layout(&cluster, &layout, &slot_li, false).await;
    assert!(matches!(err, Err(KvError::InvalidKeyspace(_))));

    // auto_create = true creates and resolves in exact slot order.
    let resolved_li = cluster.resolve_layout(&layout, &slot_li, true).await?;
    assert_eq!(resolved_li.len(), 3);
    assert_eq!(resolved_li[0].0, KeyspaceSlot::Sys);
    assert_eq!(resolved_li[0].1.name(), "tenant_a_sys");
    assert_eq!(resolved_li[1].0, KeyspaceSlot::Engine(EngineKind::Pg));
    assert_eq!(resolved_li[1].1.name(), "tenant_a_pg");
    assert_eq!(resolved_li[2].0, KeyspaceSlot::Engine(EngineKind::Valkey));
    assert_eq!(resolved_li[2].1.name(), "tenant_a_valkey");

    // Re-resolving with auto_create = false now succeeds and matches IDs.
    let reloaded_li = resolve_keyspace_layout(&cluster, &layout, &slot_li, false).await?;
    for ((_, a), (_, b)) in resolved_li.iter().zip(reloaded_li.iter()) {
      a.assert_keyspace_id(b.id())?;
    }
    let wrong_id = KeyspaceId::new(resolved_li[1].1.id().get())?;
    assert!(matches!(
      resolved_li[0].1.assert_keyspace_id(wrong_id),
      Err(KvError::InvalidKeyspace(_))
    ));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn resolve_layout_over_grpc_pd_channel_respects_auto_create_false() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let (pd_channel, server_io) = open_channel(&rt)?;
    let (done_tx, done_rx) = oneshot::channel::<()>();
    let srv = hio::try_spawn_local(async move {
      let mut srv = H2Server::new(server_io.clone(), server_io);
      srv.handshake().await?;
      let mut ks_map = HashMap::new();
      ks_map.insert(
        String::from("prod_sys"),
        KeyspaceMeta {
          id: Some(10),
          name: String::from("prod_sys"),
          state: KeyspaceState::Enabled as i32,
          created_at: 0,
          state_changed_at: 0,
          config: Default::default(),
        },
      );
      ks_map.insert(
        String::from("prod_pg"),
        KeyspaceMeta {
          id: Some(11),
          name: String::from("prod_pg"),
          state: KeyspaceState::Enabled as i32,
          created_at: 0,
          state_changed_at: 0,
          config: Default::default(),
        },
      );
      let mut done_rx = done_rx;
      loop {
        let frame_fut = srv.next_grpc_msg();
        let wait = hio::select(
          &mut done_rx,
          timeout_at(Instant::now() + Duration::from_secs(2), frame_fut),
        )
        .await;
        match wait {
          Either::Left(_) => break,
          Either::Right(Ok(Ok((stream_id, raw)))) => {
            let req = LoadKeyspaceRequest::decode(raw.as_slice())
              .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
            let resp = LoadKeyspaceResponse {
              header: None,
              keyspace: ks_map.get(&req.name).cloned(),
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
    .map_err(|_| KvError::RegionError("spawn pd mock failed"))?;

    let pd = Rc::new(PdClient::with_channel(
      pd_channel,
      42,
      String::from("127.0.0.1:2379"),
    ));
    let (tikv_channel, _tikv_peer) = open_channel(&rt)?;
    let transport = TiKvTransport::from_pd(pd, Rc::new(tikv_channel), None);
    let layout = KeyspaceLayout::new("prod")?;

    let two_slot_li = [KeyspaceSlot::Sys, KeyspaceSlot::Engine(EngineKind::Pg)];
    let resolved_li = transport
      .resolve_layout(&layout, &two_slot_li, false)
      .await?;
    assert_eq!(resolved_li[0].1.id().get(), 10);
    assert_eq!(resolved_li[1].1.id().get(), 11);
    assert_eq!(
      transport
        .client_for_slot(KeyspaceSlot::Sys)?
        .keyspace_id()
        .get(),
      10
    );
    assert_eq!(
      transport
        .client_for_slot(KeyspaceSlot::Engine(EngineKind::Pg))?
        .keyspace_id()
        .get(),
      11
    );

    // Missing `_valkey` is rejected when auto_create = false.
    let err = transport
      .resolve_layout(&layout, &[KeyspaceSlot::Engine(EngineKind::Valkey)], false)
      .await;
    assert!(matches!(err, Err(KvError::InvalidKeyspace(_))));

    let _ = done_tx.send(());
    let _ = srv.await;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
#[test]
fn bootstrap_store_eviction_reconnects_from_real_address() -> TestResult {
  // A real runtime is required because the transport dials a loopback address
  // and `current_net_core` is only installed by the platform runtime.
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0))
      .map_err(|_| KvError::RegionError("bind reconnect listener failed"))?;
    let addr = listener
      .local_addr()
      .map_err(|_| KvError::RegionError("read reconnect listener address failed"))?;
    let accept_cnt = Rc::new(Cell::new(0_usize));
    let srv_cnt = Rc::clone(&accept_cnt);
    let (close_second_tx, mut close_second_rx) = oneshot::channel::<()>();
    // Serve one safe-ts request per accepted connection, then keep it open
    // until the test consumed the response so the FIN never races the reply.
    let srv = hio::try_spawn_local(async move {
      while srv_cnt.get() < 2 {
        let (stream, _peer) = listener
          .accept()
          .await
          .map_err(|_| KvError::RegionError("accept reconnect client failed"))?;
        srv_cnt.set(srv_cnt.get().saturating_add(1));
        let (rx, tx) = stream.into_split();
        let mut srv = H2Server::new(rx, tx);
        srv
          .handshake()
          .await
          .map_err(|_| KvError::RegionError("reconnect handshake failed"))?;
        let (stream_id, raw) = srv
          .next_grpc_msg()
          .await
          .map_err(|_| KvError::RegionError("read reconnect request failed"))?;
        let _req = StoreSafeTsRequest::decode(raw.as_slice())
          .map_err(|_| KvError::RegionError("decode safe-ts request failed"))?;
        let safe_ts = 700 + srv_cnt.get() as u64;
        srv
          .send_head(stream_id, false)
          .await
          .map_err(|_| KvError::RegionError("send reconnect headers failed"))?;
        srv
          .send_msg(stream_id, &StoreSafeTsResponse { safe_ts })
          .await
          .map_err(|_| KvError::RegionError("send reconnect response failed"))?;
        srv
          .send_head(stream_id, true)
          .await
          .map_err(|_| KvError::RegionError("send reconnect trailer failed"))?;
        if srv_cnt.get() == 1 {
          // Closing while the follow-up request is in flight surfaces a
          // transport failure that evicts the dead pooled connection.
          let _ = srv.next_grpc_msg().await;
        } else {
          let _ = hio::select(&mut close_second_rx, srv.next_grpc_msg()).await;
        }
      }
      Ok::<(), KvError>(())
    })
    .map_err(|_| KvError::RegionError("spawn reconnect server failed"))?;

    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
      .await
      .expect("connect transport");
    let addr_text = addr.to_string();
    let pd = Rc::new(pd_over_tcp(9, addr_text.clone()).await?);
    let transport = TiKvTransport::from_pd(pd, Rc::new(channel), Some(addr_text));
    let codec = KeyspaceCodec::new(KeyspaceId::new(7)?, "anydb");
    let client = transport.client_for(codec);

    // The first request rides the live bootstrap channel.
    let first = client
      .get_store_safe_ts(1, b"a", b"b", TimeoutBudget::empty(), Instant::now())
      .await
      .expect("first safe ts");
    assert_eq!(first, 701);

    // The next request reaches the server while it still owns the bootstrap
    // connection; the server then closes, so this call fails and evicts it.
    let _ = client
      .get_store_safe_ts(1, b"a", b"b", TimeoutBudget::empty(), Instant::now())
      .await;
    sleep(Duration::from_millis(20)).await;

    // The reconnect must dial the real target address rather than reuse the
    // evicted bootstrap channel.
    let second = client
      .get_store_safe_ts(1, b"a", b"b", TimeoutBudget::empty(), Instant::now())
      .await
      .expect("reconnect safe ts");
    assert_eq!(second, 702);
    assert_eq!(accept_cnt.get(), 2);
    let _ = close_second_tx.send(());

    srv
      .await
      .map_err(|_| KvError::RegionError("reconnect server join failed"))??;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
#[test]
fn mock_cluster_concurrent_slot_isolates_key_and_forbids_cross_keyspace_txn() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let layout = KeyspaceLayout::new("multi")?;
    let slot_li = [
      KeyspaceSlot::Sys,
      KeyspaceSlot::Engine(EngineKind::Pg),
      KeyspaceSlot::Engine(EngineKind::Valkey),
    ];
    let resolved_li = cluster.resolve_layout(&layout, &slot_li, true).await?;

    let mut task_li = Vec::with_capacity(resolved_li.len());
    for (slot, codec) in &resolved_li {
      let client = cluster.client_for_slot(&layout, *slot)?;
      assert_eq!(client.keyspace().id(), codec.id());
      let cluster_cloned = cluster.clone();
      let codec_cloned = codec.clone();
      let tag = slot.suffix().as_bytes().to_vec();
      task_li.push(
        hio::try_spawn_local(async move {
          let mut txn = begin_mock(
            cluster_cloned,
            codec_cloned,
            TxnCfg::new(),
            TimeoutBudget::empty(),
          )
          .await?;
          txn.put(b"same_logical_key", &tag)?;
          txn.commit().await?;
          Ok::<(), KvError>(())
        })
        .map_err(|_| KvError::RegionError("spawn mock write failed"))?,
      );
    }

    for task in task_li {
      task
        .await
        .map_err(|_| KvError::RegionError("mock write join failed"))??;
    }

    let sys_id = resolved_li[0].1.id();
    let pg_id = resolved_li[1].1.id();
    for (slot, codec) in &resolved_li {
      let txn = begin_mock(
        cluster.clone(),
        codec.clone(),
        TxnCfg::new(),
        TimeoutBudget::empty(),
      )
      .await?;
      assert_eq!(txn.keyspace_id(), codec.id());
      txn.assert_keyspace(codec.id())?;
      let other = if codec.id() == sys_id { pg_id } else { sys_id };
      assert!(matches!(
        txn.assert_keyspace(other),
        Err(KvError::InvalidKeyspace(
          "cross-keyspace transaction is forbidden"
        ))
      ));
      assert_eq!(
        txn.get(b"same_logical_key").await?,
        Some(slot.suffix().as_bytes().to_vec())
      );
    }
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
#[test]
fn tikv_txn_single_region_commits_with_one_pc() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let (tikv_channel, server_io) = open_channel(&rt)?;
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let saw_one_pc = Rc::new(Cell::new(false));
    let srv_saw_one_pc = Rc::clone(&saw_one_pc);
    let srv = hio::try_spawn_local(async move {
      let mut srv = H2Server::new(server_io.clone(), server_io);
      srv.handshake().await?;
      let mut head_id = None;
      let mut batch_no = 0_u32;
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
            if head_id != Some(stream_id) {
              srv.send_head(stream_id, false).await?;
              head_id = Some(stream_id);
            }
            let batch_req = BatchCommandsRequest::decode(raw.as_slice())
              .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
            let mut resp_li = Vec::with_capacity(batch_req.request_li.len());
            for req in batch_req.request_li {
              let Some(cmd) = req.cmd else {
                return Err(IoError::new(ErrorKind::InvalidData));
              };
              let resp = match cmd {
                BatchCmd::Prewrite(prewrite) => {
                  srv_saw_one_pc.set(prewrite.try_one_pc);
                  batch_no = batch_no.saturating_add(1);
                  let commit_ts = 199 + u64::from(batch_no);
                  batch_resp::Cmd::Prewrite(PrewriteResponse {
                    one_pc_commit_ts: commit_ts,
                    min_commit_ts: commit_ts,
                    ..Default::default()
                  })
                }
                _ => return Err(IoError::new(ErrorKind::InvalidData)),
              };
              resp_li.push(BatchResp { cmd: Some(resp) });
            }
            let batch_resp = BatchCommandsResponse {
              response_li: resp_li,
              request_id_li: batch_req.request_id_li,
              transport_layer_load: 0,
              health_feedback: None,
            };
            srv.send_msg(stream_id, &batch_resp).await?;
            if batch_no == 1 {
              // Kill the coalesced stream: the next commit must rebuild it
              // instead of degrading to unary calls forever.
              send_reset(&mut srv, stream_id).await?;
            }
          }
          Either::Right(_) => break,
        }
      }
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("spawn tikv mock failed"))?;

    let transport = test_transport(&rt, tikv_channel, TransportCfg::new(7, 1));
    transport
      .cache()
      .borrow_mut()
      .insert(region_covering_every_keyspace());
    let codec = MockCluster::new().codec("anydb")?;
    let client = TiKvClient::from_transport(transport.clone(), codec.clone());
    let mut txn = TiKvTxn::begin_at(client, TxnCfg::new(), TimeoutBudget::empty(), 100).await?;
    txn.put(b"point/one-pc", b"value")?;
    let outcome = txn.commit().await?;
    assert!(saw_one_pc.get(), "single-region commit must request 1PC");
    assert_eq!(outcome.kind, CommitKind::OnePc);
    assert_eq!(outcome.commit_ts, 200);

    // Give the read pump time to observe the reset before the next command.
    sleep(Duration::from_millis(20)).await;
    let next_client = TiKvClient::from_transport(transport, codec);
    let mut next =
      TiKvTxn::begin_at(next_client, TxnCfg::new(), TimeoutBudget::empty(), 101).await?;
    next.put(b"point/one-pc", b"value")?;
    let rebuilt = next.commit().await?;
    assert_eq!(rebuilt.kind, CommitKind::OnePc);
    assert_eq!(rebuilt.commit_ts, 201);

    let _ = stop_tx.send(());
    let _ = srv.await;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn kv_call_store_connect_respects_budget() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let boot = listen((Ipv4Addr::LOCALHOST, 0))
      .map_err(|_| KvError::RegionError("bind bootstrap listener failed"))?;
    let boot_addr = boot
      .local_addr()
      .map_err(|_| KvError::RegionError("read bootstrap address failed"))?;
    // Accepts TCP but never completes HTTP/2, so only the budget ends the dial.
    let hang = listen((Ipv4Addr::LOCALHOST, 0))
      .map_err(|_| KvError::RegionError("bind store listener failed"))?;
    let hang_addr = hang
      .local_addr()
      .map_err(|_| KvError::RegionError("read store address failed"))?
      .to_string();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let srv = hio::try_spawn_local(async move {
      let (stream, _peer) = boot.accept().await?;
      let (rx, tx) = stream.into_split();
      H2Server::new(rx, tx).handshake().await?;
      let _held = hang.accept().await?;
      let _ = stop_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("spawn budget server failed"))?;

    let boot_channel =
      GrpcChannel::connect("127.0.0.1", boot_addr.port(), H2Cfg::default()).await?;
    let boot_text = boot_addr.to_string();
    let pd = Rc::new(pd_over_tcp(7, hang_addr).await?);
    let transport = TiKvTransport::from_pd(pd, Rc::new(boot_channel), Some(boot_text));
    transport
      .cache()
      .borrow_mut()
      .insert(region_covering_every_keyspace());
    let client = TiKvClient::from_transport(transport, MockCluster::new().codec("anydb")?);
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(50)), None, None);
    let result = client
      .get(GetReq {
        key_li: vec![b"point/late".to_vec()],
        ts: 100,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: None,
      })
      .await;
    assert!(
      matches!(result, Err(KvError::Timeout(_))),
      "an unbounded connect must surface the caller's timeout"
    );

    let _ = stop_tx.send(());
    srv
      .await
      .map_err(|_| KvError::RegionError("budget server join failed"))?
      .map_err(|_| KvError::RegionError("budget server io failed"))?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
