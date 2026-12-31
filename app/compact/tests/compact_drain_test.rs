mod support;

use core::{
  cell::RefCell,
  future::{Future, poll_fn},
  task::Poll,
};
use std::{
  fs,
  net::SocketAddr,
  pin::pin,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{LocalNotify, sst_obj_key};
use anydb_mock_obj::MemObjStore;
use anydb_obj_server::ObjRpcServer;
use anydb_spi_compact::{CompactScheduler, CompactionJobState, CompactionManifestFence, SstId};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::{
  current_driver, current_net_core,
  proc::{ProcSignal, ProcSpawnDriver},
  spawn_local,
  sync::Notify,
  time::sleep,
  watch::{ProcExitStatus, WatchDriver},
};
use hio_exec::select;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use support::{
  ChildGuard, SstEntry, TestConf, decode_sst, encode_sst, free_udp_addr, ready_cnt, spawn_compactd,
  temp_dir, write_conf,
};

async fn terminate_compactd(pid: u32, guard: &mut ChildGuard) {
  let drv = current_driver();
  let exit_fut = drv.proc_wait_exit(pid);
  let mut exit_pin = pin!(exit_fut);
  let _ = poll_fn(|cx| Poll::Ready(exit_pin.as_mut().poll(cx))).await;
  current_driver()
    .proc_kill(pid, ProcSignal::Terminate)
    .unwrap();
  let exit = exit_pin.await.unwrap();
  guard.0.take();
  assert!(
    matches!(exit, ProcExitStatus::Exited(0)),
    "daemon must exit 0 on SIGTERM: {exit:?}"
  );
}

#[derive(Clone)]
struct BlockingObjStore {
  inner: MemObjStore,
  block_get_key: Rc<RefCell<Option<Box<str>>>>,
  get_gate: Rc<LocalNotify>,
}

impl BlockingObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      block_get_key: Rc::new(RefCell::new(None)),
      get_gate: Rc::new(LocalNotify::new()),
    }
  }

  async fn wait_if_blocked(&self, key: &ObjKey) {
    loop {
      let blocked = self
        .block_get_key
        .borrow()
        .as_deref()
        .is_some_and(|target| target == key.as_str());
      if !blocked {
        break;
      }
      self.get_gate.notified().await;
      self.get_gate.notify_one();
    }
  }
}

impl ObjStore for BlockingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.wait_if_blocked(key).await;
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for BlockingObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.wait_if_blocked(&req.key).await;
    self.inner.get_stream(req, on_chunk).await
  }
}

#[hio::test]
async fn multi_daemon_multi_scope_distinct_worker_id_and_dynamic_sst_id() {
  let obj = MemObjStore::new();
  let ep = PlainEndpoint::bind(
    current_net_core(),
    "127.0.0.1:0".parse().unwrap(),
    PlainCfg::new(DcidRoute::new(0, 78))
      .with_mode(PlainMode::Crc32c)
      .with_max_streams_bidi(100_000),
  )
  .unwrap();
  let srv_addr = ep.local_addr().unwrap();
  let srv = Rc::new(ObjRpcServer::new(ep, obj.clone()));
  let srv_c = Rc::clone(&srv);
  let _srv_task = spawn_local(async move {
    let _ = srv_c.serve().await;
  });

  let scopes = [
    ("shard:1", 1_u64, 10_u64),
    ("shard:2", 2_u64, 20_u64),
    ("shard:3", 3_u64, 30_u64),
    ("shard:4", 4_u64, 40_u64),
  ];
  for (scope, shard_num, high_sst) in scopes {
    let sst1 = encode_sst(&[
      SstEntry {
        key: format!("{scope}-k1").into_bytes(),
        seq: 1,
        value: Some(b"old".to_vec()),
      },
      SstEntry {
        key: format!("{scope}-del").into_bytes(),
        seq: 2,
        value: Some(b"gone".to_vec()),
      },
    ]);
    let sst2 = encode_sst(&[
      SstEntry {
        key: format!("{scope}-k1").into_bytes(),
        seq: 10,
        value: Some(format!("{scope}-fresh").into_bytes()),
      },
      SstEntry {
        key: format!("{scope}-del").into_bytes(),
        seq: 11,
        value: None,
      },
    ]);
    obj
      .put(
        &sst_obj_key(scope, SstId(1)).unwrap(),
        &sst1,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    obj
      .put(
        &sst_obj_key(scope, SstId(high_sst)).unwrap(),
        &sst2,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    let store = CompactionsStore::new(obj.clone(), scope);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };
    store
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(shard_num),
        input_sst_li: vec![SstId(1), SstId(high_sst)],
        target_level: 6,
        fence,
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: true,
        input_level_li: vec![(1, SstId(1)), (0, SstId(high_sst))],
        now_ms: 100,
      })
      .await
      .unwrap();
  }

  let dir_a = temp_dir("multi-a");
  let work_a = dir_a.join("work");
  let ready_a = dir_a.join("ready.txt");
  write_conf(&TestConf {
    dir: &dir_a,
    node_id: "compact-node-alpha",
    peer_listen: free_udp_addr(),
    seed: srv_addr,
    work: &work_a,
    shutdown_grace_ms: 500,
    max_job_cnt: 2,
  });
  let dir_b = temp_dir("multi-b");
  let work_b = dir_b.join("work");
  let ready_b = dir_b.join("ready.txt");
  write_conf(&TestConf {
    dir: &dir_b,
    node_id: "compact-node-beta",
    peer_listen: free_udp_addr(),
    seed: srv_addr,
    work: &work_b,
    shutdown_grace_ms: 500,
    max_job_cnt: 2,
  });

  let (pid_a, mut guard_a) = spawn_compactd(&dir_a, &ready_a);
  let (pid_b, mut guard_b) = spawn_compactd(&dir_b, &ready_b);

  let ready_deadline = Instant::now() + Duration::from_secs(10);
  while ready_cnt(&ready_a) < 1 || ready_cnt(&ready_b) < 1 {
    assert!(
      Instant::now() < ready_deadline,
      "timed out waiting for both daemons ready"
    );
    sleep(Duration::from_millis(5)).await;
  }

  let wait_deadline = Instant::now() + Duration::from_secs(20);
  loop {
    let mut done_cnt = 0_usize;
    for (scope, ..) in scopes {
      let st = CompactionsStore::new(obj.clone(), scope)
        .load_state()
        .await
        .unwrap();
      if st.job_li[0].state == CompactionJobState::Compacted {
        done_cnt += 1;
      }
    }
    if done_cnt == scopes.len() {
      break;
    }
    assert!(
      Instant::now() < wait_deadline,
      "timed out waiting for all multi-scope jobs (done={done_cnt})"
    );
    sleep(Duration::from_millis(10)).await;
  }

  for (scope, _, high_sst) in scopes {
    let st = CompactionsStore::new(obj.clone(), scope)
      .load_state()
      .await
      .unwrap();
    let job = &st.job_li[0];
    assert_eq!(job.state, CompactionJobState::Compacted);
    assert_eq!(job.err_msg, None);
    assert_eq!(job.output_sst_li, vec![SstId(high_sst + 1)]);
    assert!(matches!(
      job.worker_id.as_deref(),
      Some("compact-node-alpha") | Some("compact-node-beta")
    ));
    let out_raw = obj
      .get(&sst_obj_key(scope, SstId(high_sst + 1)).unwrap())
      .await
      .unwrap();
    let entries = decode_sst(&out_raw.data).await;
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].key, format!("{scope}-k1").into_bytes());
    assert_eq!(
      entries[0].value.as_deref(),
      Some(format!("{scope}-fresh").as_bytes())
    );
  }

  terminate_compactd(pid_a, &mut guard_a).await;
  terminate_compactd(pid_b, &mut guard_b).await;

  srv.begin_drain();
  let _ = fs::remove_dir_all(&dir_a);
  let _ = fs::remove_dir_all(&dir_b);
}

#[hio::test]
async fn graceful_drain_while_running_returns_to_submitted_and_resumes_on_restart() {
  let obj = BlockingObjStore::new();
  let scope = "shard:9";
  let sst1 = encode_sst(&[
    SstEntry {
      key: b"k-keep".to_vec(),
      seq: 1,
      value: Some(b"old".to_vec()),
    },
    SstEntry {
      key: b"k-drop".to_vec(),
      seq: 2,
      value: Some(b"v".to_vec()),
    },
  ]);
  let sst2 = encode_sst(&[
    SstEntry {
      key: b"k-keep".to_vec(),
      seq: 5,
      value: Some(b"resumed".to_vec()),
    },
    SstEntry {
      key: b"k-drop".to_vec(),
      seq: 6,
      value: None,
    },
  ]);
  let key1 = sst_obj_key(scope, SstId(1)).unwrap();
  obj
    .inner
    .put(&key1, &sst1, PutCond::if_absent())
    .await
    .unwrap();
  obj
    .inner
    .put(
      &sst_obj_key(scope, SstId(15)).unwrap(),
      &sst2,
      PutCond::if_absent(),
    )
    .await
    .unwrap();
  *obj.block_get_key.borrow_mut() = Some(Box::from(key1.as_str()));

  let store = CompactionsStore::new(obj.clone(), scope);
  let fence = CompactionManifestFence {
    compactor_epoch: Epoch(1),
    manifest_ver: 1,
    min_l0_ulid_ms: 100,
  };
  store
    .plan_job_with_meta(PlanJobOpts {
      shard: ShardId::new(9),
      input_sst_li: vec![SstId(1), SstId(15)],
      target_level: 6,
      fence,
      tier_spec: None,
      key_range: CompactionRange::full(),
      max_output_bytes: 0,
      can_drop_tombstones: true,
      input_level_li: vec![(1, SstId(1)), (0, SstId(15))],
      now_ms: 100,
    })
    .await
    .unwrap();

  let ep = PlainEndpoint::bind(
    current_net_core(),
    "127.0.0.1:0".parse().unwrap(),
    PlainCfg::new(DcidRoute::new(0, 79))
      .with_mode(PlainMode::Crc32c)
      .with_max_streams_bidi(100_000),
  )
  .unwrap();
  let srv_addr = ep.local_addr().unwrap();
  let srv = Rc::new(ObjRpcServer::new(ep, obj.clone()));
  let srv_c = Rc::clone(&srv);
  let _srv_task = spawn_local(async move {
    let _ = srv_c.serve().await;
  });

  let dir1 = temp_dir("drain-1");
  let work1 = dir1.join("work");
  let ready1 = dir1.join("ready.txt");
  write_conf(&TestConf {
    dir: &dir1,
    node_id: "compact-drain-1",
    peer_listen: free_udp_addr(),
    seed: srv_addr,
    work: &work1,
    shutdown_grace_ms: 80,
    max_job_cnt: 1,
  });
  let (pid1, mut guard1) = spawn_compactd(&dir1, &ready1);

  let ready_deadline = Instant::now() + Duration::from_secs(10);
  while ready_cnt(&ready1) < 1 {
    assert!(
      Instant::now() < ready_deadline,
      "timed out waiting for daemon 1 ready"
    );
    sleep(Duration::from_millis(5)).await;
  }

  let running_deadline = Instant::now() + Duration::from_secs(10);
  loop {
    let st = store.load_state().await.unwrap();
    if st.job_li[0].state == CompactionJobState::Running {
      assert_eq!(st.job_li[0].worker_id.as_deref(), Some("compact-drain-1"));
      break;
    }
    assert!(
      Instant::now() < running_deadline,
      "timed out waiting for job to enter Running"
    );
    sleep(Duration::from_millis(5)).await;
  }

  terminate_compactd(pid1, &mut guard1).await;

  let after_drain = store.load_state().await.unwrap();
  assert_eq!(
    after_drain.job_li[0].state,
    CompactionJobState::Submitted,
    "graceful drain must return Running job to Submitted, not Failed"
  );
  assert_eq!(after_drain.job_li[0].worker_id, None);
  assert_eq!(after_drain.job_li[0].err_msg, None);

  *obj.block_get_key.borrow_mut() = None;
  obj.get_gate.notify_one();

  let dir2 = temp_dir("drain-2");
  let work2 = dir2.join("work");
  let ready2 = dir2.join("ready.txt");
  write_conf(&TestConf {
    dir: &dir2,
    node_id: "compact-drain-2",
    peer_listen: free_udp_addr(),
    seed: srv_addr,
    work: &work2,
    shutdown_grace_ms: 500,
    max_job_cnt: 1,
  });
  let (pid2, mut guard2) = spawn_compactd(&dir2, &ready2);

  let done_deadline = Instant::now() + Duration::from_secs(15);
  loop {
    let st = store.load_state().await.unwrap();
    if st.job_li[0].state == CompactionJobState::Compacted {
      break;
    }
    assert!(
      Instant::now() < done_deadline,
      "timed out waiting for resumed job completion, state={:?}",
      st.job_li[0].state
    );
    sleep(Duration::from_millis(10)).await;
  }

  let final_st = store.load_state().await.unwrap();
  assert_eq!(final_st.job_li[0].state, CompactionJobState::Compacted);
  assert_eq!(
    final_st.job_li[0].worker_id.as_deref(),
    Some("compact-drain-2")
  );
  assert_eq!(final_st.job_li[0].output_sst_li, vec![SstId(16)]);
  assert_eq!(final_st.job_li[0].err_msg, None);
  let out_raw = obj
    .inner
    .get(&sst_obj_key(scope, SstId(16)).unwrap())
    .await
    .unwrap();
  let entries = decode_sst(&out_raw.data).await;
  assert_eq!(entries.len(), 1);
  assert_eq!(entries[0].key, b"k-keep");
  assert_eq!(entries[0].value.as_deref(), Some(b"resumed".as_slice()));

  terminate_compactd(pid2, &mut guard2).await;

  srv.begin_drain();
  let _ = fs::remove_dir_all(&dir1);
  let _ = fs::remove_dir_all(&dir2);
}

#[test]
fn local_bind_for_seed_matches_family_and_reachability() {
  use anydb_compact::local_bind_for_seed;

  let pub_v4: SocketAddr = "203.0.113.10:19001".parse().unwrap();
  let loop_v4: SocketAddr = "127.0.0.1:19001".parse().unwrap();
  let pub_v6: SocketAddr = "[2001:db8::10]:19001".parse().unwrap();
  let loop_v6: SocketAddr = "[::1]:19001".parse().unwrap();

  assert_eq!(
    local_bind_for_seed("[::]:0".parse().unwrap(), pub_v4),
    "0.0.0.0:0".parse::<SocketAddr>().unwrap()
  );
  assert_eq!(
    local_bind_for_seed("[::1]:0".parse().unwrap(), pub_v4),
    "0.0.0.0:0".parse::<SocketAddr>().unwrap()
  );
  assert_eq!(
    local_bind_for_seed("127.0.0.1:9200".parse().unwrap(), pub_v4),
    "0.0.0.0:0".parse::<SocketAddr>().unwrap()
  );
  assert_eq!(
    local_bind_for_seed("10.0.0.1:9200".parse().unwrap(), pub_v4),
    "10.0.0.1:0".parse::<SocketAddr>().unwrap()
  );
  assert_eq!(
    local_bind_for_seed("127.0.0.1:9200".parse().unwrap(), pub_v6),
    "[::]:0".parse::<SocketAddr>().unwrap()
  );
  assert_eq!(
    local_bind_for_seed("10.0.0.1:9200".parse().unwrap(), pub_v6),
    "[::]:0".parse::<SocketAddr>().unwrap()
  );
  assert_eq!(
    local_bind_for_seed("[::1]:9200".parse().unwrap(), pub_v6),
    "[::]:0".parse::<SocketAddr>().unwrap()
  );
  assert_eq!(
    local_bind_for_seed("[fd00::1]:9200".parse().unwrap(), pub_v6),
    "[fd00::1]:0".parse::<SocketAddr>().unwrap()
  );
  assert_eq!(
    local_bind_for_seed("127.0.0.1:9200".parse().unwrap(), loop_v4),
    "127.0.0.1:0".parse::<SocketAddr>().unwrap()
  );
  assert_eq!(
    local_bind_for_seed("[::1]:9200".parse().unwrap(), loop_v6),
    "[::1]:0".parse::<SocketAddr>().unwrap()
  );
}

async fn plan_single_job(
  obj: &MemObjStore,
  scope: &str,
  shard_num: u64,
  first_sst: u64,
) -> (SstId, Vec<u8>, Vec<u8>) {
  let key = format!("{scope}-k1").into_bytes();
  let sst1 = encode_sst(&[
    SstEntry {
      key: key.clone(),
      seq: 1,
      value: Some(b"old".to_vec()),
    },
    SstEntry {
      key: format!("{scope}-del").into_bytes(),
      seq: 2,
      value: Some(b"gone".to_vec()),
    },
  ]);
  let sst2 = encode_sst(&[
    SstEntry {
      key: key.clone(),
      seq: 10,
      value: Some(format!("{scope}-fresh").into_bytes()),
    },
    SstEntry {
      key: format!("{scope}-del").into_bytes(),
      seq: 11,
      value: None,
    },
  ]);
  let s1 = SstId(first_sst);
  let s2 = SstId(first_sst + 1);
  for (sst_id, raw) in [(s1, sst1.as_slice()), (s2, sst2.as_slice())] {
    obj
      .put(
        &sst_obj_key(scope, sst_id).unwrap(),
        raw,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
  }
  let _ = CompactionsStore::new(obj.clone(), scope)
    .plan_job_with_meta(PlanJobOpts {
      shard: ShardId::new(shard_num),
      input_sst_li: vec![s1, s2],
      target_level: 6,
      fence: CompactionManifestFence {
        compactor_epoch: Epoch(1),
        manifest_ver: 1,
        min_l0_ulid_ms: 100,
      },
      tier_spec: None,
      key_range: CompactionRange::full(),
      max_output_bytes: 0,
      can_drop_tombstones: true,
      input_level_li: vec![(1, s1), (0, s2)],
      now_ms: 100,
    })
    .await
    .unwrap();
  (
    SstId(first_sst + 2),
    key,
    format!("{scope}-fresh").into_bytes(),
  )
}

#[hio::test]
async fn single_seed_disconnect_reconnects_and_completes_job_without_restart() {
  let obj = MemObjStore::new();
  let ep = PlainEndpoint::bind(
    current_net_core(),
    "127.0.0.1:0".parse().unwrap(),
    PlainCfg::new(DcidRoute::new(0, 84))
      .with_mode(PlainMode::Crc32c)
      .with_max_streams_bidi(100_000)
      // A short server-side idle timeout retires the connection left behind by the stopped
      // server generation so the exact same UDP address can be rebound without waiting 30s.
      .with_idle_timeout(Duration::from_millis(1_000)),
  )
  .unwrap();
  let srv_addr = ep.local_addr().unwrap();
  let srv1 = Rc::new(ObjRpcServer::new(ep, obj.clone()));
  let srv1_c = Rc::clone(&srv1);
  let stop_srv1 = Rc::new(Notify::new());
  let stop_srv1_c = Rc::clone(&stop_srv1);
  let srv1_gone = Rc::new(Notify::new());
  let srv1_gone_c = Rc::clone(&srv1_gone);
  let _srv1_task = spawn_local(async move {
    let _ = select(srv1_c.serve(), stop_srv1_c.notified()).await;
    drop(srv1_c);
    srv1_gone_c.notify_one();
  });

  let pre_scope = "shard:6";
  let pre_exp = plan_single_job(&obj, pre_scope, 6, 1).await;
  let dir = temp_dir("single-seed");
  let work = dir.join("work");
  let ready_file = dir.join("ready.txt");
  write_conf(&TestConf {
    dir: &dir,
    node_id: "compact-single-seed",
    peer_listen: free_udp_addr(),
    seed: srv_addr,
    work: &work,
    shutdown_grace_ms: 500,
    max_job_cnt: 1,
  });
  let (pid, mut guard) = spawn_compactd(&dir, &ready_file);

  let ready_deadline = Instant::now() + Duration::from_secs(10);
  while ready_cnt(&ready_file) < 1 {
    assert!(
      Instant::now() < ready_deadline,
      "timed out waiting for single-seed daemon readiness"
    );
    sleep(Duration::from_millis(5)).await;
  }

  let pre_store = CompactionsStore::new(obj.clone(), pre_scope);
  let pre_deadline = Instant::now() + Duration::from_secs(15);
  loop {
    let st = pre_store.load_state().await.unwrap();
    if st.job_li[0].state == CompactionJobState::Compacted {
      assert_eq!(st.job_li[0].output_sst_li, vec![pre_exp.0]);
      break;
    }
    assert!(
      Instant::now() < pre_deadline,
      "timed out waiting for pre-disconnect compaction, state={:?}",
      st.job_li[0].state
    );
    sleep(Duration::from_millis(10)).await;
  }

  // Stop the only seed completely and wait until its server handle is released.
  srv1.begin_drain();
  stop_srv1.notify_one();
  srv1_gone.notified().await;
  assert_eq!(Rc::strong_count(&srv1), 1);
  drop(srv1);
  sleep(Duration::from_millis(300)).await;

  // Rebind a fresh server on the exact same address while compactd stays alive.
  let rebind_deadline = Instant::now() + Duration::from_secs(15);
  let ep2 = loop {
    match PlainEndpoint::bind(
      current_net_core(),
      srv_addr,
      PlainCfg::new(DcidRoute::new(0, 85))
        .with_mode(PlainMode::Crc32c)
        .with_max_streams_bidi(100_000),
    ) {
      Ok(ep) => break ep,
      Err(_) => {
        assert!(
          Instant::now() < rebind_deadline,
          "timed out rebinding stopped seed address {srv_addr}"
        );
        sleep(Duration::from_millis(10)).await;
      }
    }
  };
  let srv2 = Rc::new(ObjRpcServer::new(ep2, obj.clone()));
  let srv2_c = Rc::clone(&srv2);
  let _srv2_task = spawn_local(async move {
    let _ = srv2_c.serve().await;
  });

  let post_scope = "shard:7";
  let post_exp = plan_single_job(&obj, post_scope, 7, 100).await;
  let post_store = CompactionsStore::new(obj.clone(), post_scope);
  let post_deadline = Instant::now() + Duration::from_secs(20);
  loop {
    let st = post_store.load_state().await.unwrap();
    if st.job_li[0].state == CompactionJobState::Compacted {
      assert_eq!(st.job_li[0].output_sst_li, vec![post_exp.0]);
      assert_eq!(st.job_li[0].err_msg, None);
      let out_raw = obj
        .get(&sst_obj_key(post_scope, post_exp.0).unwrap())
        .await
        .unwrap();
      let entries = decode_sst(&out_raw.data).await;
      assert_eq!(entries.len(), 1);
      assert_eq!(entries[0].key, post_exp.1);
      assert_eq!(entries[0].value.as_deref(), Some(post_exp.2.as_slice()));
      break;
    }
    assert!(
      Instant::now() < post_deadline,
      "timed out waiting for post-reconnect compaction, state={:?}",
      st.job_li[0].state
    );
    sleep(Duration::from_millis(20)).await;
  }
  assert_eq!(
    ready_cnt(&ready_file),
    1,
    "single-seed reconnect must keep serving without process restart or reload"
  );

  terminate_compactd(pid, &mut guard).await;

  srv2.begin_drain();
  let _ = fs::remove_dir_all(&dir);
}
