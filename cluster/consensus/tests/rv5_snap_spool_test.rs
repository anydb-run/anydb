//! Integration tests for async `SnapSpool`, orphan cleanup, zero-byte chunk guard, and read cancellation fences.

mod support;

use std::{
  cell::Cell,
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::{Path, PathBuf},
  rc::Rc,
  thread,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DriverErr, DurableLog, EnvelopeAck, FsDurableLog, HioFsDurableLog, M_ENVELOPE, M_SNAP_STREAM,
  SVC_WITNESS, SnapChunkMsg, SnapEndMsg, SnapSpoolReader, SnapSpoolStore, SnapStreamMeta,
  SnapStreamReq, WitnessDriver, WitnessNetCfg, WitnessNode,
};
use anydb_mock_cluster::envelope_to_wire;
use hio::{
  PlatDriver, Runtime, current_driver, current_net_core, select, spawn_local, time::sleep,
};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallCtx, CallOpts, MsgKind, RpcClient, RpcFrame, RpcHandler, RpcResult, RpcServer, decode_msg,
  encode_msg, read_frame, write_frame,
};
use hio_sync::Notify;
use memento_hash::NodeId;
use quepaxa_io::{ConsensusCfg, Envelope, Msg, Slot};
use support::{FaultFsDriver, make_tmp_dir};

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn snap_tmp_files_and_bytes(snap_tmp: &Path) -> (usize, u64) {
  let mut files = 0_usize;
  let mut bytes = 0_u64;
  for entry in fs::read_dir(snap_tmp).unwrap() {
    let entry = entry.unwrap();
    files += 1;
    bytes = bytes.saturating_add(entry.metadata().unwrap().len());
  }
  (files, bytes)
}

#[hio::test]
async fn rv25_02_async_4mib_snap_spool_nonblocking_timer_and_no_tmp() {
  let dir1 = make_tmp_dir("rv25_n1");
  let dir2 = make_tmp_dir("rv25_n2");
  let dir3 = make_tmp_dir("rv25_n3");
  let members = [NodeId(1), NodeId(2), NodeId(3)];
  let cfg_net = WitnessNetCfg {
    tick_interval: Duration::from_millis(15),
    rpc_timeout: Duration::from_millis(400),
    connect_timeout: Duration::from_millis(400),
    reconnect_backoff: Duration::from_millis(20),
    snap_timeout: Duration::from_secs(15),
    snap_chunk_byte: 8 * 1024,
    max_snap_queue_bytes: 32 * 1024,
    max_snap_total_bytes: 8 * 1024 * 1024,
    ..WitnessNetCfg::default()
  };
  let make_node = |id: NodeId, dir: PathBuf| {
    let net = cfg_net.clone();
    async move {
      let log = FsDurableLog::open_current(dir).await.unwrap();
      let c_cfg = ConsensusCfg {
        self_id: id,
        member_li: members.to_vec(),
        retransmit_tick: 2,
        heartbeat_tick: 2,
        max_payload_byte: 64 * 1024,
      };
      let drv = WitnessDriver::open(c_cfg, log, 0).await.unwrap();
      let route = DcidRoute::new(0, (id.0 & 0xFF) as u8);
      WitnessNode::<PlatDriver, FsDurableLog>::start(
        drv,
        PlainEndpoint::bind(
          current_net_core(),
          loopback(),
          PlainCfg::new(route)
            .with_mode(PlainMode::Crc32c)
            .with_handshake_timeout(net.connect_timeout),
        )
        .unwrap(),
        PlainEndpoint::bind(
          current_net_core(),
          loopback(),
          PlainCfg::new(route)
            .with_mode(PlainMode::Crc32c)
            .with_handshake_timeout(net.connect_timeout),
        )
        .unwrap(),
        net,
      )
      .unwrap()
    }
  };

  let n1 = make_node(NodeId(1), dir1.clone()).await;
  let n2 = make_node(NodeId(2), dir2.clone()).await;
  let n3 = make_node(NodeId(3), dir3.clone()).await;
  let nodes = [&n1, &n2, &n3];
  for (i, a) in nodes.iter().enumerate() {
    for (j, b) in nodes.iter().enumerate() {
      if i != j {
        a.try_set_peer_addr(b.self_id(), b.local_addr()).unwrap();
      }
    }
  }

  n1.set_peer_blocked(NodeId(3), true);
  n2.set_peer_blocked(NodeId(3), true);
  n3.set_peer_blocked(NodeId(1), true);
  n3.set_peer_blocked(NodeId(2), true);

  for s in 0..=2_u64 {
    n1.propose(format!("rv25-02-{s}").into_bytes())
      .await
      .unwrap();
  }
  while n1.committed_slot() < Some(Slot(2)) || n2.committed_slot() < Some(Slot(2)) {
    sleep(Duration::from_millis(10)).await;
  }

  let payload_4mib: Vec<u8> = (0..(4 * 1024 * 1024))
    .map(|i| ((i * 17 + (i >> 8)) & 0xFF) as u8)
    .collect();
  n1.compact_through(Slot(2), payload_4mib.clone())
    .await
    .unwrap();
  n2.compact_through(Slot(2), payload_4mib.clone())
    .await
    .unwrap();

  let tmp_before: Vec<String> = fs::read_dir(env::temp_dir())
    .unwrap()
    .filter_map(|e| e.ok())
    .filter_map(|e| e.file_name().into_string().ok())
    .filter(|name| name.starts_with("anydb_snap_"))
    .collect();

  let timer_stop = Rc::new(Cell::new(false));
  let max_gap = Rc::new(Cell::new(Duration::ZERO));
  let tick_cnt = Rc::new(Cell::new(0_u64));
  let t_stop = Rc::clone(&timer_stop);
  let t_gap = Rc::clone(&max_gap);
  let t_cnt = Rc::clone(&tick_cnt);
  let timer_task = spawn_local(async move {
    let mut last = Instant::now();
    while !t_stop.get() {
      sleep(Duration::from_millis(5)).await;
      let now = Instant::now();
      let gap = now.saturating_duration_since(last);
      if gap > t_gap.get() {
        t_gap.set(gap);
      }
      t_cnt.set(t_cnt.get().saturating_add(1));
      last = now;
    }
  });

  n1.set_peer_blocked(NodeId(3), false);
  n2.set_peer_blocked(NodeId(3), false);
  n3.set_peer_blocked(NodeId(1), false);
  n3.set_peer_blocked(NodeId(2), false);

  let deadline = Instant::now() + Duration::from_secs(12);
  while n3.last_snapshot_meta().is_none() {
    assert!(
      Instant::now() < deadline,
      "timed out waiting for 4 MiB snapshot install on n3"
    );
    sleep(Duration::from_millis(10)).await;
  }

  timer_stop.set(true);
  let _ = timer_task.await;

  let installed = n3.last_snapshot_async().await.unwrap().unwrap();
  assert_eq!(installed.through_slot, Slot(2));
  assert_eq!(installed.state_byte.len(), payload_4mib.len());
  assert_eq!(installed.state_byte, payload_4mib);
  assert_eq!(n3.stats().snap_installed, 1);
  assert_eq!(n3.stats().snap_spool_cleanup_err, 0);
  assert_eq!(n3.stats().cur_snap_queue_bytes, 0);
  assert!(n3.stats().peak_snap_queue_bytes <= 32 * 1024);
  assert!(
    tick_cnt.get() >= 3,
    "timer ticks stalled: {}",
    tick_cnt.get()
  );
  assert!(
    max_gap.get() < Duration::from_millis(100),
    "core-0 timer blocked for {:?}",
    max_gap.get()
  );

  let tmp_after: Vec<String> = fs::read_dir(env::temp_dir())
    .unwrap()
    .filter_map(|e| e.ok())
    .filter_map(|e| e.file_name().into_string().ok())
    .filter(|name| name.starts_with("anydb_snap_"))
    .collect();
  assert_eq!(tmp_after, tmp_before);
  let snap_tmp_dir = dir3.join("snap_tmp");
  if snap_tmp_dir.exists() {
    let remaining: Vec<_> = fs::read_dir(&snap_tmp_dir)
      .unwrap()
      .filter_map(|e| e.ok())
      .collect();
    assert!(
      remaining.is_empty(),
      "leftover snap_tmp files: {remaining:?}"
    );
  }

  n1.shutdown().await;
  n2.shutdown().await;
  n3.shutdown().await;
  let _ = fs::remove_dir_all(&dir1);
  let _ = fs::remove_dir_all(&dir2);
  let _ = fs::remove_dir_all(&dir3);
}

#[hio::test]
async fn rv35_03_spool_preserves_cleanup_errs_on_read_fail_and_propagates_orphan_unlink_err() {
  let dir = make_tmp_dir("rv35_03_errs");
  let fault = Rc::new(FaultFsDriver::new(current_driver()));

  let log = HioFsDurableLog::open(Rc::clone(&fault), dir.clone())
    .await
    .unwrap();
  let spool = log.snap_spool();
  let mut file = spool.create_spool(64).await.unwrap();
  spool
    .write_chunk(&mut file, vec![0x5A_u8; 64])
    .await
    .unwrap();
  fault.update(|h| {
    h.fail_read = true;
    h.fail_unlink = true;
  });
  let errs = Cell::new(0_u64);
  let res = spool.stream_read(file, &errs, |_| Ok(())).await;
  assert!(
    matches!(res, Err(DriverErr::Io(_))),
    "expected Io error from failing read, got {res:?}"
  );
  assert_eq!(errs.get(), 1, "unlink error must not be lost on read_res?");
  log.close().await.unwrap();

  let open_err = HioFsDurableLog::open(Rc::clone(&fault), dir.clone()).await;
  assert!(
    matches!(open_err, Err(DriverErr::Io(_))),
    "expected startup open error when orphan unlink fails"
  );

  fault.update(|h| {
    h.fail_read = false;
    h.fail_unlink = false;
  });
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn rv35_03_spool_filenames_do_not_collide_across_threads() {
  let shared_dir = make_tmp_dir("rv35_03_threads");
  thread::scope(|s| {
    for payload in [b"t1".as_slice(), b"t2".as_slice()] {
      let dir = shared_dir.clone();
      s.spawn(move || {
        let rt = Runtime::new().unwrap();
        rt.block_on(Box::pin(async move {
          let log = FsDurableLog::open_current(dir).await.unwrap();
          let spool = log.snap_spool();
          let mut f = spool.create_spool(16).await.unwrap();
          spool.write_chunk(&mut f, payload.to_vec()).await.unwrap();
          let errs = Cell::new(0_u64);
          let mut data = Vec::new();
          spool
            .stream_read(f, &errs, |chunk| {
              data.extend_from_slice(chunk);
              Ok(())
            })
            .await
            .unwrap();
          assert_eq!(data, payload);
          assert_eq!(errs.get(), 0);
          log.close().await.unwrap();
        }));
      });
    }
  });
  let _ = fs::remove_dir_all(&shared_dir);
}

#[derive(Clone)]
struct ZeroChunkSnapHandler {
  sent: Rc<Notify>,
}

impl RpcHandler<PlatDriver> for ZeroChunkSnapHandler {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    if first.method_id != M_SNAP_STREAM {
      return Ok(());
    }
    let _req: SnapStreamReq = decode_msg(&first.payload)?;
    let meta = SnapStreamMeta::new(9, 1024, 0xABCD_EF01, 1024);
    write_frame(
      &mut stream,
      &RpcFrame::new(
        MsgKind::StreamItem,
        SVC_WITNESS,
        M_SNAP_STREAM,
        encode_msg(&meta)?,
      ),
      false,
    )
    .await?;
    let empty_chunk: SnapChunkMsg<Vec<u8>> = SnapChunkMsg {
      seq: 0,
      offset: 0,
      data: Vec::new(),
    };
    write_frame(
      &mut stream,
      &RpcFrame::new(
        MsgKind::StreamItem,
        SVC_WITNESS,
        M_SNAP_STREAM,
        encode_msg(&empty_chunk)?,
      ),
      true,
    )
    .await?;
    self.sent.notify_one();
    Ok(())
  }
}

#[hio::test]
async fn cs2_03_zero_byte_snap_chunk_rejected_without_spool_or_budget_leak() {
  let dir = make_tmp_dir("cs2_03_zero_chunk");
  let log = FsDurableLog::open_current(dir.clone()).await.unwrap();
  let c_cfg = ConsensusCfg {
    self_id: NodeId(1),
    member_li: vec![NodeId(1), NodeId(2)],
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  };
  let driver = WitnessDriver::open(c_cfg, log, 0).await.unwrap();
  let net_cfg = WitnessNetCfg {
    connect_timeout: Duration::from_millis(300),
    rpc_timeout: Duration::from_millis(300),
    snap_timeout: Duration::from_secs(2),
    max_snap_queue_bytes: 32 * 1024,
    ..WitnessNetCfg::default()
  };
  let route = DcidRoute::new(0, 71);
  let node = WitnessNode::start(
    driver,
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(route).with_mode(PlainMode::Crc32c),
    )
    .unwrap(),
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(route).with_mode(PlainMode::Crc32c),
    )
    .unwrap(),
    net_cfg,
  )
  .unwrap();

  let sent = Rc::new(Notify::new());
  let srv_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 72)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let srv_addr = srv_ep.local_addr().unwrap();
  let handler = ZeroChunkSnapHandler {
    sent: Rc::clone(&sent),
  };
  let srv_task = spawn_local(async move {
    let _ = RpcServer::new(srv_ep).serve(handler).await;
  });
  node.try_set_peer_addr(NodeId(2), srv_addr).unwrap();

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 73)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(node.local_addr()).await.unwrap();
  let trigger = envelope_to_wire(&Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg: Msg::CatchUpReply {
      entry_li: Vec::new(),
      snap_slot: Some(Slot(9)),
    },
  });
  let _: EnvelopeAck = RpcClient::new(conn.clone())
    .unary_with_opts(
      SVC_WITNESS,
      M_ENVELOPE,
      &trigger,
      CallOpts::default().with_timeout(Duration::from_secs(2)),
    )
    .await
    .unwrap();
  sent.notified().await;
  while node.stats().snap_pull_active {
    sleep(Duration::from_millis(5)).await;
  }

  let stats = node.stats();
  assert_eq!(stats.snap_pull_err, 1);
  assert_eq!(stats.peak_snap_queue_bytes, 0);
  assert_eq!(stats.cur_snap_queue_bytes, 0);
  assert!(node.last_snapshot().is_none());
  let snap_tmp = dir.join("snap_tmp");
  if snap_tmp.exists() {
    assert_eq!(fs::read_dir(&snap_tmp).unwrap().count(), 0);
  }

  conn.close().await;
  srv_task.cancel();
  let _ = srv_task.await;
  node.shutdown().await;
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn cs2_03_drop_finish_read_mid_stream_drops_handle_and_cleans_tmp() {
  let dir = make_tmp_dir("cs2_03_drop_read");
  let fault = Rc::new(FaultFsDriver::new(current_driver()));
  let log = HioFsDurableLog::open(Rc::clone(&fault), dir.clone())
    .await
    .unwrap();
  let spool = log.snap_spool();
  let mut file = spool.create_spool(128 * 1024).await.unwrap();
  spool
    .write_chunk(&mut file, vec![0xA5_u8; 128 * 1024])
    .await
    .unwrap();

  let entered = Rc::new(Notify::new());
  let release = Rc::new(Notify::new());
  let cancel = Rc::new(Notify::new());
  fault.update(|h| h.pause_read = Some((Rc::clone(&entered), Rc::clone(&release))));
  let drops_before = fault.hook.borrow().file_drops;

  let errs = Cell::new(0_u64);
  let spool_task = spool.clone();
  let cancel_task = Rc::clone(&cancel);
  let job = spawn_local(async move {
    let mut reader = spool_task.open_reader(file).unwrap();
    let _ = select(reader.next_chunk(), cancel_task.notified()).await;
  });

  entered.notified().await;
  cancel.notify_one();
  job.await.unwrap();
  release.notify_one();

  assert_eq!(
    fault.hook.borrow().file_drops,
    drops_before + 1,
    "Drop guard in reader must call file_drop once on cancellation"
  );
  let snap_tmp = dir.join("snap_tmp");
  assert_eq!(
    fs::read_dir(&snap_tmp).unwrap().count(),
    1,
    "orphan tmp file remains queued for async cleanup after read cancel"
  );
  let _ = spool.drain_pending_unlinks(&errs).await;
  assert_eq!(errs.get(), 0);
  assert_eq!(fs::read_dir(&snap_tmp).unwrap().count(), 0);

  log.close().await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn la5_27_cancelled_spool_cleanup_returns_paths_to_pending_drain() {
  let dir = make_tmp_dir("la5_27_spool_path");
  let fault = Rc::new(FaultFsDriver::new(current_driver()));
  let log = HioFsDurableLog::open(Rc::clone(&fault), dir.clone())
    .await
    .unwrap();
  let spool = log.snap_spool();
  let errs = Cell::new(0_u64);
  let snap_tmp = dir.join("snap_tmp");

  for _ in 0..100 {
    let mut file = spool.create_spool(32).await.unwrap();
    spool
      .write_chunk(&mut file, vec![0x31_u8; 32])
      .await
      .unwrap();
    let entered = Rc::new(Notify::new());
    let release = Rc::new(Notify::new());
    let cancel = Rc::new(Notify::new());
    fault.update(|h| h.pause_close = Some((Rc::clone(&entered), Rc::clone(&release))));
    let store = spool.clone();
    let cancel_task = Rc::clone(&cancel);
    let job = spawn_local(async move {
      let errs = Cell::new(0_u64);
      let _ = select(store.cleanup_file(file, &errs), cancel_task.notified()).await;
    });
    entered.notified().await;
    cancel.notify_one();
    job.await.unwrap();
    release.notify_one();
    assert_eq!(snap_tmp_files_and_bytes(&snap_tmp), (1, 32));
    assert!(spool.pending_unlink_len() > 0);
    spool.drain_pending_unlinks(&errs).await;
    assert_eq!(errs.get(), 0);
    assert_eq!(snap_tmp_files_and_bytes(&snap_tmp), (0, 0));
    assert_eq!(spool.pending_unlink_len(), 0);
  }

  // Cancel finish during close and during unlink; both paths must remain drainable.
  for cancel_during_unlink in [false, true] {
    for _ in 0..100 {
      let mut file = spool.create_spool(32).await.unwrap();
      spool
        .write_chunk(&mut file, vec![0x42_u8; 32])
        .await
        .unwrap();
      let reader = spool.open_reader(file).unwrap();
      let entered = Rc::new(Notify::new());
      let release = Rc::new(Notify::new());
      let cancel = Rc::new(Notify::new());
      if cancel_during_unlink {
        fault.update(|h| h.pause_unlink = Some((Rc::clone(&entered), Rc::clone(&release))));
      } else {
        fault.update(|h| h.pause_close = Some((Rc::clone(&entered), Rc::clone(&release))));
      }
      let cancel_task = Rc::clone(&cancel);
      let job = spawn_local(async move {
        let errs = Cell::new(0_u64);
        let _ = select(reader.finish(&errs), cancel_task.notified()).await;
      });
      entered.notified().await;
      cancel.notify_one();
      job.await.unwrap();
      release.notify_one();
      assert_eq!(snap_tmp_files_and_bytes(&snap_tmp), (1, 32));
      assert!(spool.pending_unlink_len() > 0);
      spool.drain_pending_unlinks(&errs).await;
      assert_eq!(errs.get(), 0);
      assert_eq!(snap_tmp_files_and_bytes(&snap_tmp), (0, 0));
      assert_eq!(spool.pending_unlink_len(), 0);
    }
  }

  // Cancel drain while the first item is unlinking; all items must drain later.
  for _ in 0..100 {
    for _ in 0..3 {
      let mut file = spool.create_spool(32).await.unwrap();
      spool
        .write_chunk(&mut file, vec![0x43_u8; 32])
        .await
        .unwrap();
      drop(file);
    }
    assert_eq!(snap_tmp_files_and_bytes(&snap_tmp), (3, 96));
    let entered = Rc::new(Notify::new());
    let release = Rc::new(Notify::new());
    let cancel = Rc::new(Notify::new());
    fault.update(|h| h.pause_unlink = Some((Rc::clone(&entered), Rc::clone(&release))));
    let store = spool.clone();
    let cancel_task = Rc::clone(&cancel);
    let job = spawn_local(async move {
      let errs = Cell::new(0_u64);
      let _ = select(store.drain_pending_unlinks(&errs), cancel_task.notified()).await;
    });
    entered.notified().await;
    cancel.notify_one();
    job.await.unwrap();
    release.notify_one();
    assert_eq!(snap_tmp_files_and_bytes(&snap_tmp), (3, 96));
    assert!(spool.pending_unlink_len() > 0);
    spool.drain_pending_unlinks(&errs).await;
    assert_eq!(errs.get(), 0);
    assert_eq!(snap_tmp_files_and_bytes(&snap_tmp), (0, 0));
    assert_eq!(spool.pending_unlink_len(), 0);
  }

  log.close().await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[derive(Clone)]
struct CorruptCrcSpoolHandler {
  done: Rc<Notify>,
}

impl RpcHandler<PlatDriver> for CorruptCrcSpoolHandler {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    if first.method_id != M_SNAP_STREAM {
      return Ok(());
    }
    let _req: SnapStreamReq = decode_msg(&first.payload)?;
    let total = 64 * 1024_usize;
    let bad_crc = 0xDEAD_BEEF_u32;
    let meta = SnapStreamMeta::new(9, total as u64, bad_crc, 16 * 1024);
    write_frame(
      &mut stream,
      &RpcFrame::new(
        MsgKind::StreamItem,
        SVC_WITNESS,
        M_SNAP_STREAM,
        encode_msg(&meta)?,
      ),
      false,
    )
    .await?;
    let mut seq = 0_u64;
    let mut off = 0_u64;
    while (off as usize) < total {
      let chunk = SnapChunkMsg {
        seq,
        offset: off,
        data: vec![0x5E_u8; 16 * 1024],
      };
      write_frame(
        &mut stream,
        &RpcFrame::new(
          MsgKind::StreamItem,
          SVC_WITNESS,
          M_SNAP_STREAM,
          encode_msg(&chunk)?,
        ),
        false,
      )
      .await?;
      seq += 1;
      off += 16 * 1024;
      // The receiver only sends credit while more chunks remain.
      if (off as usize) < total {
        let _credit = read_frame(&mut stream).await?;
      }
    }
    let end = SnapEndMsg {
      total_bytes: total as u64,
      chunk_cnt: seq,
      crc32: bad_crc,
    };
    write_frame(
      &mut stream,
      &RpcFrame::new(
        MsgKind::StreamEnd,
        SVC_WITNESS,
        M_SNAP_STREAM,
        encode_msg(&end)?,
      ),
      true,
    )
    .await?;
    self.done.notify_one();
    Ok(())
  }
}

#[hio::test]
async fn rl4_04_corrupt_spool_crc_rejected_and_cleaned_up_at_stream_end() {
  let dir = make_tmp_dir("rl4_04_bad_spool_crc");
  let log = FsDurableLog::open_current(dir.clone()).await.unwrap();
  let c_cfg = ConsensusCfg {
    self_id: NodeId(1),
    member_li: vec![NodeId(1), NodeId(2)],
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  };
  let driver = WitnessDriver::open(c_cfg, log, 0).await.unwrap();
  let net_cfg = WitnessNetCfg {
    connect_timeout: Duration::from_millis(300),
    rpc_timeout: Duration::from_millis(300),
    snap_timeout: Duration::from_secs(2),
    snap_chunk_byte: 16 * 1024,
    max_snap_queue_bytes: 32 * 1024,
    ..WitnessNetCfg::default()
  };
  let route = DcidRoute::new(0, 74);
  let node = WitnessNode::start(
    driver,
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(route).with_mode(PlainMode::Crc32c),
    )
    .unwrap(),
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(route).with_mode(PlainMode::Crc32c),
    )
    .unwrap(),
    net_cfg,
  )
  .unwrap();

  let done = Rc::new(Notify::new());
  let srv_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 75)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let srv_addr = srv_ep.local_addr().unwrap();
  let handler = CorruptCrcSpoolHandler {
    done: Rc::clone(&done),
  };
  let srv_task = spawn_local(async move {
    let _ = RpcServer::new(srv_ep).serve(handler).await;
  });
  node.try_set_peer_addr(NodeId(2), srv_addr).unwrap();

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 76)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(node.local_addr()).await.unwrap();
  let trigger = envelope_to_wire(&Envelope {
    from: NodeId(2),
    to: NodeId(1),
    msg: Msg::CatchUpReply {
      entry_li: Vec::new(),
      snap_slot: Some(Slot(9)),
    },
  });
  let _: EnvelopeAck = RpcClient::new(conn.clone())
    .unary_with_opts(
      SVC_WITNESS,
      M_ENVELOPE,
      &trigger,
      CallOpts::default().with_timeout(Duration::from_secs(2)),
    )
    .await
    .unwrap();
  done.notified().await;
  while node.stats().snap_pull_active {
    sleep(Duration::from_millis(5)).await;
  }

  let stats = node.stats();
  assert_eq!(stats.snap_pull_err, 1);
  assert_eq!(stats.snap_spool_cleanup_err, 0);
  assert!(node.last_snapshot().is_none());
  let snap_tmp = dir.join("snap_tmp");
  if snap_tmp.exists() {
    assert_eq!(fs::read_dir(&snap_tmp).unwrap().count(), 0);
  }

  conn.close().await;
  srv_task.cancel();
  let _ = srv_task.await;
  node.shutdown().await;
  let _ = fs::remove_dir_all(&dir);
}
