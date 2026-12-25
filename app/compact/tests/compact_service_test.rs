use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  task::Poll,
  time::Duration,
};
use std::{
  env, fs,
  net::{SocketAddr, UdpSocket},
  path::{Path, PathBuf},
  pin::pin,
  process,
  rc::Rc,
  time::Instant,
};

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{LocalNotify, SstEntry, decode_sst, encode_sst, sst_obj_key};
use anydb_mock_obj::MemObjStore;
use anydb_obj_server::ObjRpcServer;
use anydb_spi_compact::{CompactScheduler, CompactionJobState, CompactionManifestFence, SstId};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore, PutCond,
  RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::{Epoch, JobId, ShardId};
use hio::{
  current_driver, current_net_core,
  proc::{ProcSignal, ProcSpawnDriver, SpawnOpt, StdioMode},
  spawn_local,
  time::sleep,
  watch::{ProcExitStatus, WatchDriver, wait_proc_exit},
};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_trait::PathView;

thread_local! {
  static TEST_SEQ: Cell<u64> = const { Cell::new(1) };
}

fn temp_dir(tag: &str) -> PathBuf {
  let n = TEST_SEQ.with(|c| {
    let v = c.get();
    c.set(v + 1);
    v
  });
  let dir = env::temp_dir().join(format!("anydb-compact-svc-{tag}-{}-{n}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).unwrap();
  dir
}

fn free_udp_addr() -> SocketAddr {
  let sock = UdpSocket::bind("127.0.0.1:0").unwrap();
  sock.local_addr().unwrap()
}

struct TestConf<'a> {
  dir: &'a Path,
  node_id: &'a str,
  peer_listen: SocketAddr,
  seed: SocketAddr,
  work: &'a Path,
  shutdown_grace_ms: u64,
  max_job_cnt: usize,
}

fn write_conf_dir(
  dir: &Path,
  node_id: &str,
  peer_listen: SocketAddr,
  seed: SocketAddr,
  work: &Path,
) {
  write_conf(&TestConf {
    dir,
    node_id,
    peer_listen,
    seed,
    work,
    shutdown_grace_ms: 2000,
    max_job_cnt: 4,
  });
}

fn write_conf(spec: &TestConf<'_>) {
  let node_nt = format!(
    "\
node_id: {}
peer_listen: {}
shutdown_grace_ms: {}
consensus:
  seed_li:
    - {}
",
    spec.node_id, spec.peer_listen, spec.shutdown_grace_ms, spec.seed
  );
  let compact_nt = format!(
    "\
enabled: true
work_dir: {}
poll_ms: 15
heartbeat_ms: 100
lease_timeout_ms: 2000
gc_grace_ms: 30000
max_job_cnt: {}
bottommost_level: 6
",
    spec.work.display(),
    spec.max_job_cnt
  );
  fs::write(spec.dir.join("node.nt"), node_nt).unwrap();
  fs::write(spec.dir.join("compact.nt"), compact_nt).unwrap();
}

async fn send_sighup(pid: u32) {
  let pid_s = pid.to_string();
  let args = [PathView::new(b"-HUP"), PathView::new(pid_s.as_bytes())];
  let opt = SpawnOpt::new()
    .with_arg_li(&args)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);
  let child = current_driver()
    .proc_spawn(PathView::from(Path::new("/bin/kill")), &opt, &[])
    .unwrap();
  let exit = wait_proc_exit(child.pid).await.unwrap();
  assert!(
    matches!(exit, ProcExitStatus::Exited(0)),
    "kill -HUP {pid} -> {exit:?}"
  );
}

fn ready_cnt(path: &Path) -> usize {
  fs::read_to_string(path)
    .map(|s| s.lines().filter(|l| l.starts_with("ready ")).count())
    .unwrap_or(0)
}

struct ChildGuard(Option<u32>);

impl Drop for ChildGuard {
  fn drop(&mut self) {
    if let Some(pid) = self.0.take() {
      let _ = current_driver().proc_kill(pid, ProcSignal::Kill);
    }
  }
}

#[hio::test]
async fn unreachable_obj_store_fails_fast_with_zero_readiness() {
  let dir = temp_dir("unreachable");
  let work = dir.join("work");
  let ready_file = dir.join("ready.txt");
  let dead_seed = free_udp_addr();
  let peer = free_udp_addr();
  write_conf_dir(&dir, "compact-unreach", peer, dead_seed, &work);

  let conf_str = dir.to_string_lossy().into_owned();
  let ready_str = ready_file.to_string_lossy().into_owned();
  let args = [
    PathView::new(b"--conf-dir"),
    PathView::new(conf_str.as_bytes()),
  ];
  let env_kv = [(
    PathView::new(b"ANYDB_READY_FILE"),
    PathView::new(ready_str.as_bytes()),
  )];
  let opt = SpawnOpt::new()
    .with_arg_li(&args)
    .with_env_li(&env_kv)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);

  let start = Instant::now();
  let child = current_driver()
    .proc_spawn(
      PathView::from(Path::new(env!("CARGO_BIN_EXE_anydb-compactd"))),
      &opt,
      &[],
    )
    .unwrap();
  let exit = wait_proc_exit(child.pid).await.unwrap();
  assert!(
    !matches!(exit, ProcExitStatus::Exited(0)),
    "must fail when seed is unreachable, got {exit:?}"
  );
  assert_eq!(
    ready_cnt(&ready_file),
    0,
    "must emit zero readiness on failure"
  );
  assert!(start.elapsed() < Duration::from_secs(10));

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn legacy_config_flag_is_rejected() {
  let args = [PathView::new(b"--config"), PathView::new(b"/tmp/legacy.nt")];
  let opt = SpawnOpt::new()
    .with_arg_li(&args)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);
  let child = current_driver()
    .proc_spawn(
      PathView::from(Path::new(env!("CARGO_BIN_EXE_anydb-compactd"))),
      &opt,
      &[],
    )
    .unwrap();
  let exit = wait_proc_exit(child.pid).await.unwrap();
  assert!(!matches!(exit, ProcExitStatus::Exited(0)));
}

async fn seed_jobs(
  obj: &MemObjStore,
  scope: &str,
  job_cnt: usize,
  start_sst: u64,
  base_fence: u64,
) -> Vec<(JobId, Vec<u8>, Vec<u8>)> {
  let store = CompactionsStore::new(obj.clone(), scope);
  let mut expected_li = Vec::with_capacity(job_cnt);
  let mut next_sst = start_sst;
  for idx in 0..job_cnt {
    let k1 = format!("{scope}-k-{idx:04}-a").into_bytes();
    let k2 = format!("{scope}-k-{idx:04}-b").into_bytes();
    let s1 = SstId(next_sst);
    let s2 = SstId(next_sst + 1);
    next_sst += 2;

    let raw1 = encode_sst(&[
      SstEntry {
        key: k1.clone(),
        seq: 10,
        value: Some(b"old".to_vec()),
      },
      SstEntry {
        key: k2.clone(),
        seq: 11,
        value: Some(b"del".to_vec()),
      },
    ])
    .unwrap();
    let raw2 = encode_sst(&[
      SstEntry {
        key: k1.clone(),
        seq: 20,
        value: Some(format!("v-{idx}").into_bytes()),
      },
      SstEntry {
        key: k2.clone(),
        seq: 21,
        value: None,
      },
    ])
    .unwrap();
    obj
      .put(
        &sst_obj_key(scope, s1).unwrap(),
        &raw1,
        PutCond::if_absent(),
      )
      .await
      .unwrap();
    obj
      .put(
        &sst_obj_key(scope, s2).unwrap(),
        &raw2,
        PutCond::if_absent(),
      )
      .await
      .unwrap();

    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: base_fence + (idx + 1) as u64,
      min_l0_ulid_ms: base_fence + (idx + 1) as u64,
    };
    let job = store
      .plan_jobs(ShardId::new(1), vec![s1, s2], 6, fence, 1_000)
      .await
      .unwrap();
    expected_li.push((job.id, k1, format!("v-{idx}").into_bytes()));
  }
  expected_li
}

#[hio::test]
async fn real_service_compacts_100_jobs_handles_sighup_reload_and_clean_drain() {
  let obj = MemObjStore::new();
  let ep = PlainEndpoint::bind(
    current_net_core(),
    "127.0.0.1:0".parse().unwrap(),
    PlainCfg::new(DcidRoute::new(0, 77))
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

  let exp_a = seed_jobs(&obj, "scope-a", 50, 1, 0).await;
  let exp_b = seed_jobs(&obj, "scope-b", 50, 1, 0).await;

  let dir = temp_dir("e2e");
  let work = dir.join("work");
  let ready_file = dir.join("ready.txt");
  let peer_addr = free_udp_addr();
  write_conf_dir(&dir, "compact-e2e", peer_addr, srv_addr, &work);

  let conf_str = dir.to_string_lossy().into_owned();
  let ready_str = ready_file.to_string_lossy().into_owned();
  let args = [
    PathView::new(b"--conf-dir"),
    PathView::new(conf_str.as_bytes()),
  ];
  let env_kv = [(
    PathView::new(b"ANYDB_READY_FILE"),
    PathView::new(ready_str.as_bytes()),
  )];
  let opt = SpawnOpt::new()
    .with_arg_li(&args)
    .with_env_li(&env_kv)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);
  let child = current_driver()
    .proc_spawn(
      PathView::from(Path::new(env!("CARGO_BIN_EXE_anydb-compactd"))),
      &opt,
      &[],
    )
    .unwrap();
  let pid = child.pid;
  let mut guard = ChildGuard(Some(pid));

  let deadline = Instant::now() + Duration::from_secs(10);
  while ready_cnt(&ready_file) < 1 {
    assert!(
      Instant::now() < deadline,
      "timed out waiting for initial readiness"
    );
    sleep(Duration::from_millis(5)).await;
  }

  let store_a = CompactionsStore::new(obj.clone(), "scope-a");
  let store_b = CompactionsStore::new(obj.clone(), "scope-b");

  let mut reloaded = false;
  let total_deadline = Instant::now() + Duration::from_secs(30);
  loop {
    let st_a = store_a.load_state().await.unwrap();
    let st_b = store_b.load_state().await.unwrap();
    let done_cnt = st_a
      .job_li
      .iter()
      .chain(st_b.job_li.iter())
      .filter(|j| j.state == CompactionJobState::Compacted)
      .count();

    if !reloaded && done_cnt >= 20 {
      reloaded = true;
      send_sighup(pid).await;
      let reload_deadline = Instant::now() + Duration::from_secs(10);
      while ready_cnt(&ready_file) < 2 {
        assert!(
          Instant::now() < reload_deadline,
          "timed out waiting for post-SIGHUP readiness"
        );
        sleep(Duration::from_millis(5)).await;
      }
    }

    if done_cnt == 100 && reloaded {
      break;
    }
    assert!(
      Instant::now() < total_deadline,
      "timed out waiting for 100 jobs (done={done_cnt}, reloaded={reloaded})"
    );
    sleep(Duration::from_millis(10)).await;
  }

  for (scope, exp_li, st) in [
    ("scope-a", exp_a, store_a.load_state().await.unwrap()),
    ("scope-b", exp_b, store_b.load_state().await.unwrap()),
  ] {
    for (job_id, key, val) in exp_li {
      let job = st.job_li.iter().find(|j| j.id == job_id).unwrap();
      assert_eq!(job.state, CompactionJobState::Compacted);
      assert_eq!(job.output_sst_li.len(), 1);
      let out_raw = obj
        .get(&sst_obj_key(scope, job.output_sst_li[0]).unwrap())
        .await
        .unwrap();
      let entries = decode_sst(&out_raw.data).unwrap();
      assert_eq!(
        entries.len(),
        1,
        "tombstone must be dropped at bottommost level"
      );
      assert_eq!(entries[0].key, key);
      assert_eq!(entries[0].value.as_deref(), Some(val.as_slice()));
    }
  }

  let _ = seed_jobs(&obj, "scope-a", 4, 5000, 100).await;
  sleep(Duration::from_millis(15)).await;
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

  for st in [
    store_a.load_state().await.unwrap(),
    store_b.load_state().await.unwrap(),
  ] {
    let running_cnt = st
      .job_li
      .iter()
      .filter(|j| j.state == CompactionJobState::Running)
      .count();
    let failed_cnt = st
      .job_li
      .iter()
      .filter(|j| j.state == CompactionJobState::Failed)
      .count();
    assert_eq!(running_cnt, 0, "must leave zero hanging Running leases");
    assert_eq!(
      failed_cnt, 0,
      "graceful drain must cause zero permanent failures"
    );
  }

  srv.begin_drain();
  let _ = fs::remove_dir_all(&dir);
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

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for BlockingObjStore {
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

fn spawn_compactd(conf_dir: &Path, ready_file: &Path) -> (u32, ChildGuard) {
  let conf_str = conf_dir.to_string_lossy().into_owned();
  let ready_str = ready_file.to_string_lossy().into_owned();
  let args = [
    PathView::new(b"--conf-dir"),
    PathView::new(conf_str.as_bytes()),
  ];
  let env_kv = [(
    PathView::new(b"ANYDB_READY_FILE"),
    PathView::new(ready_str.as_bytes()),
  )];
  let opt = SpawnOpt::new()
    .with_arg_li(&args)
    .with_env_li(&env_kv)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);
  let child = current_driver()
    .proc_spawn(
      PathView::from(Path::new(env!("CARGO_BIN_EXE_anydb-compactd"))),
      &opt,
      &[],
    )
    .unwrap();
  let pid = child.pid;
  (pid, ChildGuard(Some(pid)))
}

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
    ])
    .unwrap();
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
    ])
    .unwrap();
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
      .plan_jobs(
        ShardId::new(shard_num),
        vec![SstId(1), SstId(high_sst)],
        6,
        fence,
        100,
      )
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
    let entries = decode_sst(&out_raw.data).unwrap();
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
  ])
  .unwrap();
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
  ])
  .unwrap();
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
    .plan_jobs(ShardId::new(9), vec![SstId(1), SstId(15)], 6, fence, 100)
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

  // Trigger graceful SIGTERM while job is actively stalled in Running.
  terminate_compactd(pid1, &mut guard1).await;

  let after_drain = store.load_state().await.unwrap();
  assert_eq!(
    after_drain.job_li[0].state,
    CompactionJobState::Submitted,
    "graceful drain must return Running job to Submitted, not Failed"
  );
  assert_eq!(
    after_drain.job_li[0].worker_id, None,
    "must leave zero orphan leases"
  );
  assert_eq!(
    after_drain.job_li[0].err_msg, None,
    "must leave zero permanent failures"
  );

  // Unblock object I/O and start restarted daemon to resume completion.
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
  let entries = decode_sst(&out_raw.data).unwrap();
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

  // IPv6 peer_listen + public IPv4 seed -> 0.0.0.0:0
  assert_eq!(
    local_bind_for_seed("[::]:0".parse().unwrap(), pub_v4),
    "0.0.0.0:0".parse::<SocketAddr>().unwrap()
  );
  assert_eq!(
    local_bind_for_seed("[::1]:0".parse().unwrap(), pub_v4),
    "0.0.0.0:0".parse::<SocketAddr>().unwrap()
  );

  // Loopback IPv4 peer_listen + public IPv4 seed -> 0.0.0.0:0
  assert_eq!(
    local_bind_for_seed("127.0.0.1:9200".parse().unwrap(), pub_v4),
    "0.0.0.0:0".parse::<SocketAddr>().unwrap()
  );

  // Non-loopback IPv4 peer_listen + public IPv4 seed -> <peer_v4>:0
  assert_eq!(
    local_bind_for_seed("10.0.0.1:9200".parse().unwrap(), pub_v4),
    "10.0.0.1:0".parse::<SocketAddr>().unwrap()
  );

  // IPv4 peer_listen + IPv6 seed -> [::]:0
  assert_eq!(
    local_bind_for_seed("127.0.0.1:9200".parse().unwrap(), pub_v6),
    "[::]:0".parse::<SocketAddr>().unwrap()
  );
  assert_eq!(
    local_bind_for_seed("10.0.0.1:9200".parse().unwrap(), pub_v6),
    "[::]:0".parse::<SocketAddr>().unwrap()
  );

  // Loopback IPv6 peer_listen + public IPv6 seed -> [::]:0
  assert_eq!(
    local_bind_for_seed("[::1]:9200".parse().unwrap(), pub_v6),
    "[::]:0".parse::<SocketAddr>().unwrap()
  );

  // Non-loopback IPv6 peer_listen + public IPv6 seed -> <peer_v6>:0
  assert_eq!(
    local_bind_for_seed("[fd00::1]:9200".parse().unwrap(), pub_v6),
    "[fd00::1]:0".parse::<SocketAddr>().unwrap()
  );

  // Same-family loopback -> loopback keeps loopback bind
  assert_eq!(
    local_bind_for_seed("127.0.0.1:9200".parse().unwrap(), loop_v4),
    "127.0.0.1:0".parse::<SocketAddr>().unwrap()
  );
  assert_eq!(
    local_bind_for_seed("[::1]:9200".parse().unwrap(), loop_v6),
    "[::1]:0".parse::<SocketAddr>().unwrap()
  );
}
