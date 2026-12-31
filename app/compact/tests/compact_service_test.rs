mod support;

use core::{fmt::Write as _, future::poll_fn, task::Poll, time::Duration};
use std::{error::Error, fs, net::SocketAddr, path::Path, pin::pin, rc::Rc, time::Instant};

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::sst_obj_key;
use anydb_mock_obj::MemObjStore;
use anydb_obj_server::ObjRpcServer;
use anydb_spi_compact::{CompactScheduler, CompactionJobState, CompactionManifestFence, SstId};
use anydb_spi_obj::{ObjStore, PutCond};
use anydb_spi_type::{Epoch, JobId, ShardId};
use hio::{
  current_driver, current_net_core,
  proc::{ProcSignal, ProcSpawnDriver, SpawnOpt, StdioMode},
  spawn_local,
  sync::Notify,
  time::sleep,
  watch::{ProcExitStatus, WatchDriver, wait_proc_exit},
};
use hio_exec::select;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_trait::PathView;
use support::{
  SstEntry, TestConf, decode_sst, encode_sst, free_udp_addr, ready_cnt, spawn_compactd, temp_dir,
  write_conf,
};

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

async fn send_sighup(pid: u32) {
  let pid_s = pid.to_string();
  let args = [PathView::new(b"-HUP"), PathView::new(pid_s.as_bytes())];
  let opt = SpawnOpt::new()
    .with_arg_li(&args)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);
  let child = current_driver()
    .proc_spawn(PathView::from(Path::new("kill")), &opt, &[])
    .unwrap();
  let exit = wait_proc_exit(child.pid).await.unwrap();
  assert!(
    matches!(exit, ProcExitStatus::Exited(0)),
    "kill -HUP {pid} -> {exit:?}"
  );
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
    matches!(exit, ProcExitStatus::Exited(1)),
    "must exit 1 when seed is unreachable, got {exit:?}"
  );
  assert_eq!(ready_cnt(&ready_file), 0);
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
  assert!(matches!(exit, ProcExitStatus::Exited(1)));
}

#[hio::test]
async fn check_accepts_shared_compact_nt_without_work_dir() {
  let dir = temp_dir("no-workdir-check");
  fs::write(
    dir.join("node.nt"),
    "\
node_id: compact-shared
peer_listen: 127.0.0.1:19301
data_dir: /var/lib/anydb/compact-shared
consensus:
  seed_li:
    - 127.0.0.1:19302
",
  )
  .unwrap();
  fs::write(
    dir.join("compact.nt"),
    "\
enabled: true
poll_ms: 15
heartbeat_ms: 100
lease_timeout_ms: 2000
gc_grace_ms: 30000
max_job_cnt: 4
bottommost_level: 6
",
  )
  .unwrap();
  let conf_str = dir.to_string_lossy().into_owned();
  let args = [
    PathView::new(b"--conf-dir"),
    PathView::new(conf_str.as_bytes()),
    PathView::new(b"--check"),
  ];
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
  assert!(
    matches!(exit, ProcExitStatus::Exited(0)),
    "shared compact.nt without work_dir must pass --check, got {exit:?}"
  );
  let _ = fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[hio::test]
async fn non_utf8_conf_dir_env_fails_nonzero_instead_of_falling_back() {
  let args = [PathView::new(b"--check")];
  let env_kv = [(
    PathView::new(b"ANYDB_CONF_DIR"),
    PathView::new(b"/tmp/anydb-\xff-invalid"),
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
  let exit = wait_proc_exit(child.pid).await.unwrap();
  assert!(
    matches!(exit, ProcExitStatus::Exited(1)),
    "non-UTF-8 ANYDB_CONF_DIR must exit 1, got {exit:?}"
  );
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
    ]);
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
    ]);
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
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(1),
        input_sst_li: vec![s1, s2],
        target_level: 6,
        fence,
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: true,
        input_level_li: vec![(1, s1), (0, s2)],
        now_ms: 1_000,
      })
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

  let (pid, mut guard) = spawn_compactd(&dir, &ready_file);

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
      let entries = decode_sst(&out_raw.data).await;
      assert_eq!(entries.len(), 1);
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
    assert_eq!(
      st.job_li
        .iter()
        .filter(|j| j.state == CompactionJobState::Running)
        .count(),
      0
    );
    assert_eq!(
      st.job_li
        .iter()
        .filter(|j| j.state == CompactionJobState::Failed)
        .count(),
      0
    );
  }

  srv.begin_drain();
  let _ = fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[hio::test]
async fn explicit_bin_path_symlink_reexecs_on_sighup_and_missing_arg_fails() {
  use std::os::unix::fs::symlink;

  let bad_args = [PathView::new(b"--bin-path")];
  let bad_opt = SpawnOpt::new()
    .with_arg_li(&bad_args)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);
  let bad_child = current_driver()
    .proc_spawn(
      PathView::from(Path::new(env!("CARGO_BIN_EXE_anydb-compactd"))),
      &bad_opt,
      &[],
    )
    .unwrap();
  let bad_exit = wait_proc_exit(bad_child.pid).await.unwrap();
  assert!(
    matches!(bad_exit, ProcExitStatus::Exited(1)),
    "missing --bin-path value must exit 1, got {bad_exit:?}"
  );

  let obj = MemObjStore::new();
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

  let dir = temp_dir("bin-path");
  let work = dir.join("work");
  let ready_file = dir.join("ready.txt");
  let target_link = dir.join("anydb-compactd-target");
  symlink(env!("CARGO_BIN_EXE_anydb-compactd"), &target_link).unwrap();
  write_conf_dir(&dir, "compact-binpath", free_udp_addr(), srv_addr, &work);

  let conf_str = dir.to_string_lossy().into_owned();
  let bin_str = target_link.to_string_lossy().into_owned();
  let ready_str = ready_file.to_string_lossy().into_owned();
  let args = [
    PathView::new(b"--conf-dir"),
    PathView::new(conf_str.as_bytes()),
    PathView::new(b"--bin-path"),
    PathView::new(bin_str.as_bytes()),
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
  let mut guard = support::ChildGuard(Some(pid));

  let deadline = Instant::now() + Duration::from_secs(10);
  while ready_cnt(&ready_file) < 1 {
    assert!(Instant::now() < deadline, "timed out waiting for ready #1");
    sleep(Duration::from_millis(5)).await;
  }

  send_sighup(pid).await;
  let reload_deadline = Instant::now() + Duration::from_secs(10);
  while ready_cnt(&ready_file) < 2 {
    assert!(
      Instant::now() < reload_deadline,
      "timed out waiting for ready #2 after SIGHUP reexec via --bin-path"
    );
    sleep(Duration::from_millis(5)).await;
  }

  let drv = current_driver();
  let exit_fut = drv.proc_wait_exit(pid);
  let mut exit_pin = pin!(exit_fut);
  let _ = poll_fn(|cx| Poll::Ready(exit_pin.as_mut().poll(cx))).await;
  drv.proc_kill(pid, ProcSignal::Terminate).unwrap();
  let exit = exit_pin.await.unwrap();
  guard.0.take();
  assert!(
    matches!(exit, ProcExitStatus::Exited(0)),
    "reexeced daemon must exit 0 on SIGTERM: {exit:?}"
  );

  srv.begin_drain();
  let _ = fs::remove_dir_all(&dir);
}

fn write_multi_seed_conf(
  dir: &Path,
  node_id: &str,
  peer_listen: SocketAddr,
  seed_li: &[SocketAddr],
  work_dir: &Path,
) -> Result<(), Box<dyn Error>> {
  let mut node_nt = format!(
    "\
node_id: {node_id}
peer_listen: {peer_listen}
shutdown_grace_ms: 1000
consensus:
  seed_li:
"
  );
  for seed in seed_li {
    writeln!(node_nt, "    - {seed}")?;
  }
  let compact_nt = format!(
    "\
enabled: true
work_dir: {}
poll_ms: 15
heartbeat_ms: 100
lease_timeout_ms: 1000
gc_grace_ms: 30000
max_job_cnt: 4
bottommost_level: 6
",
    work_dir.display()
  );
  fs::write(dir.join("node.nt"), node_nt)?;
  fs::write(dir.join("compact.nt"), compact_nt)?;
  Ok(())
}

async fn run_dual_seed_failover_impl() -> Result<(), Box<dyn Error>> {
  let obj = MemObjStore::new();
  let ep1 = PlainEndpoint::bind(
    current_net_core(),
    "127.0.0.1:0".parse()?,
    PlainCfg::new(DcidRoute::new(0, 81))
      .with_mode(PlainMode::Crc32c)
      .with_max_streams_bidi(100_000),
  )?;
  let srv1_addr = ep1.local_addr()?;
  let srv1 = Rc::new(ObjRpcServer::new(ep1, obj.clone()));
  let srv1_c = Rc::clone(&srv1);
  let stop_srv1 = Rc::new(Notify::new());
  let stop_srv1_c = Rc::clone(&stop_srv1);
  let _srv1_task = spawn_local(async move {
    let _ = select(srv1_c.serve(), stop_srv1_c.notified()).await;
    drop(srv1_c);
  });

  let ep2 = PlainEndpoint::bind(
    current_net_core(),
    "127.0.0.1:0".parse()?,
    PlainCfg::new(DcidRoute::new(0, 82))
      .with_mode(PlainMode::Crc32c)
      .with_max_streams_bidi(100_000),
  )?;
  let srv2_addr = ep2.local_addr()?;
  let srv2 = Rc::new(ObjRpcServer::new(ep2, obj.clone()));
  let srv2_c = Rc::clone(&srv2);
  let _srv2_task = spawn_local(async move {
    let _ = srv2_c.serve().await;
  });

  let exp_pre = seed_jobs(&obj, "scope-pre", 1, 1, 0).await;
  let dir = temp_dir("dual-seed");
  let work_dir = dir.join("uncreated/work");
  let ready_file = dir.join("ready.txt");
  write_multi_seed_conf(
    &dir,
    "compact-failover",
    free_udp_addr(),
    &[srv1_addr, srv2_addr],
    &work_dir,
  )?;

  let (pid, mut guard) = spawn_compactd(&dir, &ready_file);
  let expected_ready = format!("ready node=compact-failover seed={srv1_addr}\n");
  let ready_deadline = Instant::now() + Duration::from_secs(10);
  loop {
    let ready_line = fs::read_to_string(&ready_file).unwrap_or_default();
    if ready_line.contains(&expected_ready) {
      break;
    }
    if Instant::now() >= ready_deadline {
      return Err(
        format!("expected initial connection to seed-1 ({srv1_addr}), got: {ready_line}").into(),
      );
    }
    sleep(Duration::from_millis(5)).await;
  }
  assert!(!dir.join("uncreated").exists());

  let store_pre = CompactionsStore::new(obj.clone(), "scope-pre");
  let pre_deadline = Instant::now() + Duration::from_secs(10);
  loop {
    let st = store_pre.load_state().await?;
    if st.job_li[0].state == CompactionJobState::Compacted {
      break;
    }
    if Instant::now() >= pre_deadline {
      return Err("timed out waiting for pre-failover compaction job".into());
    }
    sleep(Duration::from_millis(10)).await;
  }
  assert_eq!(exp_pre.len(), 1);

  // Shut down seed-1 completely before publishing a new job.
  srv1.begin_drain();
  drop(srv1);
  stop_srv1.notify_one();
  sleep(Duration::from_millis(20)).await;

  let exp_post = seed_jobs(&obj, "scope-failover", 1, 100, 10).await;
  let store_post = CompactionsStore::new(obj.clone(), "scope-failover");
  let post_deadline = Instant::now() + Duration::from_secs(15);
  loop {
    let st = store_post.load_state().await?;
    if st.job_li[0].state == CompactionJobState::Compacted {
      assert_eq!(st.job_li[0].id, exp_post[0].0);
      assert_eq!(st.job_li[0].output_sst_li.len(), 1);
      let out_raw = obj
        .get(&sst_obj_key(
          "scope-failover",
          st.job_li[0].output_sst_li[0],
        )?)
        .await?;
      let entries = decode_sst(&out_raw.data).await;
      assert_eq!(entries.len(), 1);
      assert_eq!(entries[0].key, exp_post[0].1);
      assert_eq!(entries[0].value.as_deref(), Some(exp_post[0].2.as_slice()));
      break;
    }
    if Instant::now() >= post_deadline {
      return Err(
        format!(
          "timed out waiting for seed-2 failover compaction, state={:?}",
          st.job_li[0].state
        )
        .into(),
      );
    }
    sleep(Duration::from_millis(10)).await;
  }
  assert_eq!(
    ready_cnt(&ready_file),
    1,
    "failover must keep serving without process restart or SIGHUP"
  );

  let drv = current_driver();
  let exit_fut = drv.proc_wait_exit(pid);
  let mut exit_pin = pin!(exit_fut);
  let _ = poll_fn(|cx| Poll::Ready(exit_pin.as_mut().poll(cx))).await;
  drv.proc_kill(pid, ProcSignal::Terminate)?;
  let exit = exit_pin.await?;
  guard.0.take();
  assert!(matches!(exit, ProcExitStatus::Exited(0)));

  srv2.begin_drain();
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[hio::test]
async fn dual_seed_failover_switches_to_seed2_and_completes_job_without_restart() {
  assert_eq!(
    run_dual_seed_failover_impl()
      .await
      .map_err(|err| err.to_string()),
    Ok(())
  );
}

#[cfg(unix)]
async fn run_stateless_work_dir_impl() -> Result<(), Box<dyn Error>> {
  use std::os::unix::fs::PermissionsExt;

  let obj = MemObjStore::new();
  let ep = PlainEndpoint::bind(
    current_net_core(),
    "127.0.0.1:0".parse()?,
    PlainCfg::new(DcidRoute::new(0, 83))
      .with_mode(PlainMode::Crc32c)
      .with_max_streams_bidi(100_000),
  )?;
  let srv_addr = ep.local_addr()?;
  let srv = Rc::new(ObjRpcServer::new(ep, obj));
  let srv_c = Rc::clone(&srv);
  let _srv_task = spawn_local(async move {
    let _ = srv_c.serve().await;
  });

  let dir = temp_dir("ro-workdir");
  let ro_parent = dir.join("readonly_parent");
  fs::create_dir_all(&ro_parent)?;
  fs::set_permissions(&ro_parent, fs::Permissions::from_mode(0o555))?;
  let work_dir = ro_parent.join("uncreatable/work");
  let ready_file = dir.join("ready.txt");
  write_multi_seed_conf(
    &dir,
    "compact-ro-work",
    free_udp_addr(),
    &[srv_addr],
    &work_dir,
  )?;

  let (pid, mut guard) = spawn_compactd(&dir, &ready_file);
  let deadline = Instant::now() + Duration::from_secs(10);
  while ready_cnt(&ready_file) < 1 {
    if Instant::now() >= deadline {
      let _ = fs::set_permissions(&ro_parent, fs::Permissions::from_mode(0o755));
      return Err("timed out waiting for readiness with read-only work_dir parent".into());
    }
    sleep(Duration::from_millis(5)).await;
  }
  assert!(
    !ro_parent.join("uncreatable").exists(),
    "stateless compactd must not create local work_dir"
  );

  let drv = current_driver();
  let exit_fut = drv.proc_wait_exit(pid);
  let mut exit_pin = pin!(exit_fut);
  let _ = poll_fn(|cx| Poll::Ready(exit_pin.as_mut().poll(cx))).await;
  drv.proc_kill(pid, ProcSignal::Terminate)?;
  let exit = exit_pin.await?;
  guard.0.take();
  assert!(matches!(exit, ProcExitStatus::Exited(0)));

  srv.begin_drain();
  let _ = fs::set_permissions(&ro_parent, fs::Permissions::from_mode(0o755));
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[cfg(unix)]
#[hio::test]
async fn stateless_startup_ignores_missing_and_readonly_work_dir() {
  assert_eq!(
    run_stateless_work_dir_impl()
      .await
      .map_err(|err| err.to_string()),
    Ok(())
  );
}
