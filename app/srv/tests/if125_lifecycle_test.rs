//! Lifecycle, single-stop-bridge, readiness gate, graceful reload, and RPC drain tests (`IF125`).

#[cfg(feature = "role-obj")]
use core::future::Future;
use core::{
  cell::{Cell, RefCell},
  future::pending,
  time::Duration,
};
use std::{
  env, error,
  ffi::OsString,
  fs,
  io::{self, ErrorKind},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  thread::{Builder as ThreadBuilder, sleep as thread_sleep},
  time::{Instant, SystemTime, UNIX_EPOCH},
};
#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-s3",
  feature = "role-compact"
))]
use std::{
  io::{BufRead, BufReader, Error as IoError, Read, Write},
  net::{Shutdown as StdShutdown, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::net::UnixStream as StdUnixStream,
};

use anydb_net::Shutdown;
#[cfg(feature = "role-obj")]
use anydb_obj_disk::{DiskCfg, DiskObjStore};
#[cfg(feature = "role-obj")]
use anydb_obj_server::{ObjRpcServer, PeerObjClient};
#[cfg(feature = "role-obj")]
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore, PutCond,
  RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::EngineId;
#[cfg(feature = "role-obj")]
use anydb_spi_type::Epoch;
#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-s3",
  feature = "role-compact"
))]
use anydb_srv::{
  config::DaemonCfg,
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    run_generic_topology_until_unpinned,
  },
};
use anydb_srv::{
  config::{self, FileCfg},
  error::Error,
  reload::{
    ReloadCfg, ReloadController, ReloadOutcome, UnpinnedReexecGuard, drain_bus,
    spawn_core_drain_agent,
  },
  role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, is_raw_dev_path, validate_node_roles},
  server::bootstrap::{await_listener_li, spawn_stop_bridge, stop_bus},
};
use clap_args::clap::Command;
#[cfg(feature = "role-obj")]
use hio::current_net_core;
#[cfg(feature = "role-obj")]
use hio::{Either, select};
use hio::{
  Runtime,
  rt::{PlatTopo, run_each_resolved, run_each_unpinned_with},
  spawn_local,
  topo::{Placement, Topology},
};
use hio_chan::mpmc;
use hio_conn::CoreStat as ServerStat;
use hio_exec::{sleep, timeout};
#[cfg(feature = "role-obj")]
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
#[cfg(feature = "role-obj")]
use hio_rpc::RpcClient;
#[cfg(feature = "role-obj")]
use hio_sync::Notify;
use sd_reload::{Error as ReloadErr, GracefulReload, ListenFd, Result as ReloadRes, Signal};

type TestResult = Result<(), Box<dyn error::Error>>;

fn unique_dir(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb_if125_{tag}_{}_{}", process::id(), nanos));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

#[derive(Default)]
struct MockState {
  pending: Option<Signal>,
  install_cnt: u32,
  ready_cnt: u32,
  reloading_cnt: u32,
  stopping_cnt: u32,
  status_li: Vec<String>,
  reexec_li: Vec<(PathBuf, Vec<OsString>)>,
  fail_reexec: bool,
}

#[derive(Clone, Default)]
struct MockReload {
  state: Rc<RefCell<MockState>>,
}

impl MockReload {
  fn with_signal(sig: Signal) -> Self {
    let mock = Self::default();
    mock.state.borrow_mut().pending = Some(sig);
    mock
  }
}

impl GracefulReload for MockReload {
  fn install_signals(&self) -> ReloadRes<()> {
    self.state.borrow_mut().install_cnt += 1;
    Ok(())
  }

  fn poll_signal(&self) -> Option<Signal> {
    self.state.borrow().pending
  }

  fn take_signal(&self) -> Option<Signal> {
    self.state.borrow_mut().pending.take()
  }

  fn clear_signal(&self) {
    self.state.borrow_mut().pending = None;
  }

  fn notify_ready(&self) -> ReloadRes<bool> {
    self.state.borrow_mut().ready_cnt += 1;
    Ok(true)
  }

  fn notify_reloading(&self) -> ReloadRes<bool> {
    self.state.borrow_mut().reloading_cnt += 1;
    Ok(true)
  }

  fn notify_stopping(&self) -> ReloadRes<bool> {
    self.state.borrow_mut().stopping_cnt += 1;
    Ok(true)
  }

  fn notify_status(&self, text: &str) -> ReloadRes<bool> {
    self.state.borrow_mut().status_li.push(text.to_owned());
    Ok(true)
  }

  fn notify_watchdog(&self) -> ReloadRes<bool> {
    Ok(true)
  }

  fn listen_fd_li(&self) -> Vec<ListenFd> {
    Vec::new()
  }

  fn reexec(&self, bin_path: &Path, arg_li: &[OsString]) -> ReloadRes<()> {
    let mut state = self.state.borrow_mut();
    state
      .reexec_li
      .push((bin_path.to_path_buf(), arg_li.to_vec()));
    if state.fail_reexec {
      return Err(ReloadErr::Io(io::Error::other("simulated execve failure")));
    }
    Ok(())
  }
}

#[test]
fn single_stop_bridge_wakes_both_backend_and_protocol_across_two_cores_on_one_signal() -> TestResult
{
  // Mode 1: Single per-core stop signal arrives via StopTx while external null_tx stays alive.
  let (stop_tx_li, stop_rx_raw) = stop_bus(2);
  let rx0 = stop_rx_raw[0].clone();
  let rx1 = stop_rx_raw[1].clone();
  let (ext_tx, ext_rx) = mpmc::null_async();

  let started = Instant::now();
  let outcome_li = run_each_unpinned_with(
    2,
    |_core_idx, _cpu, builder| builder,
    move |ctx| {
      let core_rx = if ctx.core_idx == 0 {
        Some(rx0.clone())
      } else {
        Some(rx1.clone())
      };
      let ext = ext_rx.clone();
      let tx_li = stop_tx_li.clone();
      async move {
        let stop = Shutdown::new();
        spawn_stop_bridge(stop.clone(), core_rx, ext);

        let backend_stop = stop.clone();
        let backend_task = spawn_local(async move {
          backend_stop.wait().await;
          1_u8
        });

        let proto_stop = stop.clone();
        let proto_task = spawn_local(async move {
          proto_stop.wait().await;
          1_u8
        });

        if ctx.core_idx == 0 {
          sleep(Duration::from_millis(25)).await;
          for tx in &tx_li {
            let _ = tx.try_send(());
          }
        }

        let b_res = timeout(Duration::from_secs(2), backend_task)
          .await
          .map_err(|_| String::from("backend task timed out waiting on stop"))?
          .map_err(|err| err.to_string())?;
        let p_res = timeout(Duration::from_secs(2), proto_task)
          .await
          .map_err(|_| String::from("protocol task timed out waiting on stop"))?
          .map_err(|err| err.to_string())?;
        Ok::<u8, String>(b_res + p_res)
      }
    },
  )?;
  drop(ext_tx);
  assert!(started.elapsed() < Duration::from_secs(2));
  assert_eq!(outcome_li.len(), 2);
  for res in outcome_li {
    assert_eq!(res?, 2);
  }

  // Mode 2: Dropping external Null sender once wakes backend + protocol on both cores.
  let (_unused_tx_li, stop_rx_raw2) = stop_bus(2);
  let rx2_0 = stop_rx_raw2[0].clone();
  let rx2_1 = stop_rx_raw2[1].clone();
  let (ext_tx2, ext_rx2) = mpmc::null_async();
  let stopper = ThreadBuilder::new()
    .name(String::from("if125_ext_stop"))
    .spawn(move || {
      thread_sleep(Duration::from_millis(30));
      drop(ext_tx2);
    })?;
  let outcome_li2 = run_each_unpinned_with(
    2,
    |_core_idx, _cpu, builder| builder,
    move |ctx| {
      let core_rx = if ctx.core_idx == 0 {
        Some(rx2_0.clone())
      } else {
        Some(rx2_1.clone())
      };
      let ext = ext_rx2.clone();
      async move {
        let stop = Shutdown::new();
        spawn_stop_bridge(stop.clone(), core_rx, ext);
        let b_stop = stop.clone();
        let b_task = spawn_local(async move {
          b_stop.wait().await;
          1_u8
        });
        let p_stop = stop.clone();
        let p_task = spawn_local(async move {
          p_stop.wait().await;
          1_u8
        });
        let b = timeout(Duration::from_secs(2), b_task)
          .await
          .map_err(|_| String::from("external close backend timeout"))?
          .map_err(|err| err.to_string())?;
        let p = timeout(Duration::from_secs(2), p_task)
          .await
          .map_err(|_| String::from("external close proto timeout"))?
          .map_err(|err| err.to_string())?;
        Ok::<u8, String>(b + p)
      }
    },
  )?;
  stopper.join().map_err(|_| "stopper thread panicked")?;
  for res in outcome_li2 {
    assert_eq!(res?, 2);
  }
  Ok(())
}

#[test]
fn await_listener_li_propagates_first_or_last_failure_without_stalling() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    // Subcase A: first listener stalled on stop.wait(), last listener fails immediately.
    let stop_a = Shutdown::new();
    let s1 = stop_a.clone();
    let h1 = spawn_local(async move {
      s1.wait().await;
      Ok(())
    });
    let h2 = spawn_local(async move {
      sleep(Duration::from_millis(15)).await;
      Err(Error::Server(String::from(
        "last listener bind/serve error",
      )))
    });
    let res_a = timeout(
      Duration::from_secs(2),
      await_listener_li(&stop_a, vec![h1, h2]),
    )
    .await;
    let inner_a = res_a.map_err(|_| "await_listener_li stalled behind first listener")?;
    assert!(inner_a.is_err());
    assert!(
      stop_a.hit(),
      "last listener failure must trigger core shutdown"
    );

    // Subcase B (reverse): first listener fails, last listener stalled on stop.wait().
    let stop_b = Shutdown::new();
    let f1 = spawn_local(async move {
      sleep(Duration::from_millis(15)).await;
      Err(Error::Server(String::from("first listener error")))
    });
    let s2 = stop_b.clone();
    let f2 = spawn_local(async move {
      s2.wait().await;
      Ok(())
    });
    let res_b = timeout(
      Duration::from_secs(2),
      await_listener_li(&stop_b, vec![f1, f2]),
    )
    .await;
    let inner_b = res_b.map_err(|_| "await_listener_li stalled behind last listener")?;
    assert!(inner_b.is_err());
    assert!(
      stop_b.hit(),
      "first listener failure must trigger core shutdown"
    );

    // Subcase C: immediate pre-ready failure alongside multiple pending tasks.
    let stop_c = Shutdown::new();
    let c1 = spawn_local(async move { Err(Error::Server(String::from("spawned bind failure"))) });
    let c2 = spawn_local(async move {
      pending::<()>().await;
      Ok(())
    });
    let res_c = timeout(
      Duration::from_secs(2),
      await_listener_li(&stop_c, vec![c1, c2]),
    )
    .await;
    let inner_c = res_c.map_err(|_| "await_listener_li stalled on pending task")?;
    assert!(inner_c.is_err());
    assert!(stop_c.hit());
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn reload_controller_defers_ready_waits_for_gate_and_inflight_stat() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let mock = MockReload::with_signal(Signal::Reload);
    let ctrl = ReloadController::new(
      mock.clone(),
      ReloadCfg {
        bin_path: PathBuf::from("/opt/bin/anydbd"),
        arg_li: vec![OsString::from("--config"), OsString::from("/etc/anydb.nt")],
        drain_timeout: Duration::from_secs(2),
      },
    );

    assert!(ctrl.arm().is_ok());
    assert_eq!(mock.state.borrow().install_cnt, 1);
    assert_eq!(
      mock.state.borrow().ready_cnt,
      0,
      "READY=1 must be deferred until boot and listeners finish binding"
    );
    assert!(ctrl.notify_ready("ready")?);
    assert_eq!(mock.state.borrow().ready_cnt, 1);

    // Hold both DrainGate guard and active_inflight across poll_once_async.
    let guard = ctrl.gate().enter().expect("drain gate starts open");
    let stat = ServerStat::new();
    assert_eq!(stat.active(), 0);
    let active_inflight_cnt = Rc::new(Cell::new(1_usize));

    let inflight_drop = Rc::clone(&active_inflight_cnt);
    spawn_local(async move {
      sleep(Duration::from_millis(25)).await;
      drop(guard);
      sleep(Duration::from_millis(35)).await;
      inflight_drop.set(0);
    });

    let stop = Shutdown::new();
    let stat_chk = stat.clone();
    let inflight_poll = Rc::clone(&active_inflight_cnt);
    let inflight_reexec = Rc::clone(&active_inflight_cnt);
    let seen_inflight_at_reexec = Rc::new(Cell::new(usize::MAX));
    let seen_chk = Rc::clone(&seen_inflight_at_reexec);

    let outcome = ctrl
      .poll_once_async(
        &stop,
        move || {
          usize::try_from(stat.active())
            .unwrap_or(0)
            .saturating_add(inflight_poll.get())
        },
        move |backend, bin, args| {
          let rem = usize::try_from(stat_chk.active())
            .unwrap_or(0)
            .saturating_add(inflight_reexec.get());
          seen_chk.set(rem);
          let backend = backend.clone();
          let bin = bin.to_path_buf();
          let args = args.to_vec();
          async move { backend.reexec(&bin, &args) }
        },
      )
      .await;
    assert_eq!(outcome, ReloadOutcome::Reloaded);
    assert_eq!(
      seen_inflight_at_reexec.get(),
      0,
      "reexec must wait until active_inflight reaches 0"
    );
    assert_eq!(mock.state.borrow().reexec_li.len(), 1);

    // Aborting reexec must cancel DrainGate back to open.
    mock.state.borrow_mut().fail_reexec = true;
    mock.state.borrow_mut().pending = Some(Signal::Reload);
    let abort_ctrl = ReloadController::new(
      mock.clone(),
      ReloadCfg {
        bin_path: PathBuf::from("/opt/bin/anydbd"),
        arg_li: Vec::new(),
        drain_timeout: Duration::from_millis(100),
      },
    );
    let aborted = abort_ctrl
      .poll_once_async(
        &stop,
        || 0,
        |backend, bin, args| {
          let backend = backend.clone();
          let bin = bin.to_path_buf();
          let args = args.to_vec();
          async move { backend.reexec(&bin, &args) }
        },
      )
      .await;
    assert!(matches!(aborted, ReloadOutcome::ReloadAborted(_)));
    assert!(
      !abort_ctrl.gate().is_draining(),
      "failed reexec must reopen DrainGate"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })
}

#[test]
fn unpinned_reexec_guard_sees_full_process_cpu_topology_from_pinned_worker() -> TestResult {
  let host_topo = PlatTopo::probe()?;
  let expected_cnt = host_topo.allowed_cpu_li().len();
  let single_cpu = host_topo.resolve_core_li(1, &Placement::Auto)?;
  assert_eq!(single_cpu.len(), 1);

  let guard = UnpinnedReexecGuard::spawn()?;
  let client = guard.client()?;

  let out_li = match run_each_resolved(&host_topo, &single_cpu, |_idx, _cpu, builder| builder, {
    let client = client.clone();
    move |_ctx| {
      let c = client.clone();
      async move { c.probe_allowed_cpu_cnt().await }
    }
  }) {
    Ok(res) => res,
    // macOS does not support OS thread CPU pinning (`ErrorKind::Unsupported`); verify via unpinned worker.
    Err(err) if cfg!(not(target_os = "linux")) && err.kind() == ErrorKind::Unsupported => {
      run_each_unpinned_with(
        1,
        |_idx, _cpu, builder| builder,
        move |_ctx| {
          let c = client.clone();
          async move { c.probe_allowed_cpu_cnt().await }
        },
      )?
    }
    Err(err) => return Err(err.into()),
  };
  assert_eq!(out_li.len(), 1);
  let probed_cnt = out_li[0].as_ref().map_err(|err| err.clone())?;
  assert_eq!(
    *probed_cnt, expected_cnt,
    "reexec thread must preserve caller's full CPU mask ({expected_cnt}) instead of pinned 1-CPU worker mask"
  );
  Ok(())
}

#[test]
fn event_loop_avoids_blocking_raw_dev_metadata_and_serves_preloaded_cache() -> TestResult {
  let dir = unique_dir("raw_dev_cache");
  let preloaded_file = dir.join("disk0.img");
  let uncached_file = dir.join("uncached.img");
  fs::write(&preloaded_file, b"raw-img")?;
  fs::write(&uncached_file, b"uncached-img")?;

  // Boot-thread role validation preloads raw_dev_cache via probe_raw_dev_sync.
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = config::build_cfg(&matches, FileCfg::default())?;
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg.engine.data_dir = Some(dir.clone());
  cfg.node.enabled_role_li = vec![NodeRole::Obj];
  cfg.node.nvme_li = vec![NvmeDeviceCfg {
    path: preloaded_file.clone(),
    io_budget_cost: 1024,
    ec_k: 1,
    ec_m: 0,
  }];
  let mask = CompiledRoleMask {
    obj: true,
    ..CompiledRoleMask {
      sql: false,
      kv: false,
      obj: false,
      s3: false,
      consensus: false,
      worker: false,
      cron: false,
      compact: false,
      dns: false,
      mail: false,
    }
  };
  let _ = validate_node_roles(&cfg, mask, &[])?;

  let runtime = Runtime::new()?;
  runtime.block_on(async {
    // Inside hio event loop: preloaded cache hits, `/dev/*` hits, uncached skips blocking fs::metadata.
    assert!(is_raw_dev_path(&preloaded_file));
    assert!(is_raw_dev_path(Path::new("/dev/null")));
    assert!(
      !is_raw_dev_path(&uncached_file),
      "uncached path inside hio event loop must not call blocking std::fs::metadata"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  // Outside hio event loop: direct sync probe sees the backing file.
  assert!(is_raw_dev_path(&uncached_file));
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[cfg(feature = "role-obj")]
#[derive(Clone)]
struct DelayDiskObj {
  disk: Rc<DiskObjStore>,
  entered_get: Rc<Notify>,
  delay: Duration,
}

#[cfg(feature = "role-obj")]
impl ObjStore for DelayDiskObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.disk.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.entered_get.notify_waiter_li();
    sleep(self.delay).await;
    self.disk.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.disk.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.disk.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.disk.delete(key).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.disk.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.disk.fence_epoch(scope, epoch).await
  }
}

#[cfg(feature = "role-obj")]
impl ObjStreamStore for DelayDiskObj {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    init.validate()?;
    let mut buf = Vec::new();
    while let Some(chunk) = next_chunk().await? {
      buf.extend_from_slice(&chunk);
    }
    self.disk.put(&init.key, &buf, init.cond).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, mut on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    let bytes = match req.range {
      Some(range) => self.disk.range_read(&req.key, range).await?,
      None => self.disk.get(&req.key).await?.data,
    };
    let chunk_byte = req.chunk_byte.max(1);
    let mut total = 0_u64;
    for chunk in bytes.chunks(chunk_byte) {
      total = total.saturating_add(chunk.len() as u64);
      on_chunk(chunk.to_vec()).await?;
    }
    Ok(total)
  }
}

#[cfg(feature = "role-obj")]
#[test]
fn rpc_server_begin_drain_completes_inflight_and_exits_quickly_with_idle_conn() -> TestResult {
  let dir = unique_dir("rpc_drain");
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let disk = Rc::new(DiskObjStore::open(DiskCfg::new(dir.clone())).await?);
    let entered_get = Rc::new(Notify::new());
    let delay_store = DelayDiskObj {
      disk: Rc::clone(&disk),
      entered_get: Rc::clone(&entered_get),
      delay: Duration::from_millis(80),
    };

    let srv_ep = PlainEndpoint::bind(
      current_net_core(),
      "127.0.0.1:0".parse()?,
      PlainCfg::new(DcidRoute {
        gen_id: 0,
        core_id: 0,
      }),
    )?;
    let addr = srv_ep.local_addr()?;
    let srv = ObjRpcServer::new(srv_ep, delay_store);
    let stop = Shutdown::new();
    let srv_stop = stop.clone();

    let srv_task = spawn_local(async move {
      let mut serve = core::pin::pin!(srv.serve());
      match select(srv_stop.wait(), &mut serve).await {
        Either::Left(()) => {
          srv.begin_drain();
          serve
            .await
            .map_err(|err| Error::Server(format!("obj rpc serve failed: {err}")))?;
          let metrics = srv.metrics();
          if metrics.inflight_streams > 0 || metrics.queued_streams > 0 {
            let _ = timeout(Duration::from_secs(5), async {
              loop {
                let cur = srv.metrics();
                if cur.inflight_streams == 0 && cur.queued_streams == 0 {
                  break;
                }
                sleep(Duration::from_millis(2)).await;
              }
            })
            .await;
            hio::yield_now().await;
          }
          Ok(())
        }
        Either::Right(Ok(())) => Ok(()),
        Either::Right(Err(err)) => Err(Error::Server(format!("obj rpc serve failed: {err}"))),
      }
    });

    // Open an idle QUIC client connection that stays open across stop (would hang 60s without begin_drain).
    let idle_ep = PlainEndpoint::bind(
      current_net_core(),
      "127.0.0.1:0".parse()?,
      PlainCfg::new(DcidRoute {
        gen_id: 0,
        core_id: 1,
      }),
    )?;
    let _idle_conn = idle_ep.connect(addr).await?;

    let rpc_ep = PlainEndpoint::bind(
      current_net_core(),
      "127.0.0.1:0".parse()?,
      PlainCfg::new(DcidRoute {
        gen_id: 0,
        core_id: 2,
      }),
    )?;
    let rpc_conn = rpc_ep.connect(addr).await?;
    let client: PeerObjClient<_, DiskObjStore> =
      PeerObjClient::remote(RpcClient::new(rpc_conn), Duration::from_secs(5));

    let key = ObjKey::parse("drain/test.bin")?;
    client
      .put(&key, b"drain-payload", PutCond::overwrite())
      .await?;

    let get_wait = entered_get.notified();
    let inflight_call = spawn_local(async move { client.get(&key).await });

    // Wait until the server handler has actually entered DelayDiskObj::get, then trigger stop.
    timeout(Duration::from_secs(2), get_wait)
      .await
      .map_err(|_| "timed out waiting for in-flight RPC entry")?;
    let drain_start = Instant::now();
    stop.trigger();

    let obj_data = timeout(Duration::from_secs(3), inflight_call)
      .await
      .map_err(|_| "in-flight RPC timed out during drain")?
      .map_err(|err| err.to_string())??;
    assert_eq!(obj_data.data.as_slice(), b"drain-payload");

    let srv_res = timeout(Duration::from_secs(3), srv_task)
      .await
      .map_err(|_| "RPC server hung after begin_drain() with idle connection open")?
      .map_err(|err| err.to_string())?;
    srv_res?;
    assert!(
      drain_start.elapsed() < Duration::from_secs(3),
      "drain took too long: {:?}",
      drain_start.elapsed()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-s3",
  feature = "role-compact"
))]
fn free_tcp_addr() -> SocketAddr {
  let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral tcp");
  listener.local_addr().expect("local tcp addr")
}

#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-s3",
  feature = "role-compact"
))]
fn base_kv_s3_cfg(dir: &Path, worker_cnt: usize, admin_uds: Option<PathBuf>) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  cfg.conf_dir = dir.to_path_buf();
  cfg.admin_listen = free_tcp_addr();
  cfg.admin_uds = admin_uds;
  cfg.engine.data_dir = Some(dir.to_path_buf());
  cfg.engine.worker_core_cnt = worker_cnt;
  cfg.engine.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::S3, NodeRole::Compact];
  let mut kv_port = None;
  for _ in 0..32 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr().expect("udp addr").port();
      if base < 65000
        && let Ok(u1) = UdpSocket::bind(SocketAddr::from(([127, 0, 0, 1], base + 1)))
        && let Ok(u2) = UdpSocket::bind(SocketAddr::from(([127, 0, 0, 1], base + 2)))
      {
        drop((u0, u1, u2));
        kv_port = Some(base);
        break;
      }
    }
  }
  let kv_port = kv_port.expect("3 consecutive v4 UDP ports");
  cfg.node.peer_listen = Some(SocketAddr::from(([127, 0, 0, 1], kv_port)));
  cfg.node.s3_listen = Some(free_tcp_addr());
  cfg.node.s3_enabled = true;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-s3",
  feature = "role-compact"
))]
fn http_roundtrip(addr: SocketAddr, raw_req: &str) -> Result<String, IoError> {
  let mut stream = TcpStream::connect(addr)?;
  stream.set_read_timeout(Some(Duration::from_secs(3)))?;
  stream.write_all(raw_req.as_bytes())?;
  let _ = stream.shutdown(StdShutdown::Write);
  let mut out = String::new();
  let _ = stream.read_to_string(&mut out);
  Ok(out)
}

#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-s3",
  feature = "role-compact"
))]
fn send_uds_init(sock: &Path) {
  let mut stream = None;
  for _ in 0..80 {
    if let Ok(conn) = StdUnixStream::connect(sock) {
      stream = Some(conn);
      break;
    }
    thread_sleep(Duration::from_millis(25));
  }
  let conn = stream.unwrap_or_else(|| panic!("failed to connect admin UDS {}", sock.display()));
  conn
    .set_read_timeout(Some(Duration::from_secs(3)))
    .expect("set uds timeout");
  let mut writer = conn.try_clone().expect("clone uds");
  let mut reader = BufReader::new(conn);
  let mut challenge_line = String::new();
  reader
    .read_line(&mut challenge_line)
    .expect("read challenge");
  let _challenge: AdminUdsChallenge =
    sonic_rs::from_str(challenge_line.trim()).expect("decode challenge");
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("If125InitPass!"),
    engine_mask: u64::MAX,
  };
  let mut payload = sonic_rs::to_string(&req).expect("encode init req");
  payload.push('\n');
  writer.write_all(payload.as_bytes()).expect("write init");
  writer.flush().expect("flush init");
  let mut resp_line = String::new();
  reader.read_line(&mut resp_line).expect("read init resp");
  let resp: AdminUdsResponse = sonic_rs::from_str(resp_line.trim()).expect("decode resp");
  assert!(resp.ok, "admin uds init failed: {:?}", resp.message);
}

#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-s3",
  feature = "role-compact"
))]
#[test]
fn startup_gate_blocks_uninitialized_traffic_without_uds_and_converges_dual_core_after_init()
-> TestResult {
  // Phase 0: Dual-core role-s3 stays gated behind boot_gate before Init and exits cleanly on stop.
  let dir_s3 = unique_dir("gate_s3_uninit");
  let cfg_s3 = base_kv_s3_cfg(&dir_s3, 2, None);
  let admin_s3 = cfg_s3.admin_listen;
  let s3_listen_ref = cfg_s3.node.s3_listen.expect("s3 addr");
  let (s3_stop_tx, s3_stop_rx) = mpmc::null_async();
  let h0 = ThreadBuilder::new()
    .name(String::from("if125_s3_no_uds"))
    .spawn(move || run_generic_topology_until_unpinned(cfg_s3, s3_stop_rx))?;

  let mut s3_saw_503 = false;
  for _ in 0..80 {
    if h0.is_finished() {
      h0.join().map_err(|_| "role-s3 uninit thread panicked")??;
      return Err("role-s3 uninit topology exited unexpectedly before stop".into());
    }
    if let Ok(resp) = http_roundtrip(
      admin_s3,
      &format!("GET /healthz HTTP/1.1\r\nHost: {admin_s3}\r\nConnection: close\r\n\r\n"),
    ) {
      assert!(
        resp.starts_with("HTTP/1.1 503"),
        "uninitialized role-s3 node without admin_uds must return 503, got: {resp}"
      );
      s3_saw_503 = true;
      break;
    }
    thread_sleep(Duration::from_millis(25));
  }
  assert!(
    s3_saw_503,
    "role-s3 admin endpoint never answered /healthz 503"
  );
  for _ in 0..8 {
    assert!(
      TcpStream::connect(s3_listen_ref).is_err(),
      "S3 gateway listener must stay closed prior to boot_gate Init"
    );
    thread_sleep(Duration::from_millis(25));
  }
  let s3_stop_start = Instant::now();
  drop(s3_stop_tx);
  h0.join().map_err(|_| "role-s3 uninit thread panicked")??;
  assert!(
    s3_stop_start.elapsed() < Duration::from_secs(5),
    "dual-core role-s3 uninit shutdown took too long: {:?}",
    s3_stop_start.elapsed()
  );
  let _ = fs::remove_dir_all(&dir_s3);

  // Phase 1: Dual-core uninitialized node with admin_uds=None stays 503.
  let dir_uninit = unique_dir("gate_no_uds");
  let mut cfg_uninit = base_kv_s3_cfg(&dir_uninit, 2, None);
  cfg_uninit.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Compact];
  cfg_uninit.node.s3_enabled = false;
  cfg_uninit.node.s3_listen = None;
  let admin_uninit = cfg_uninit.admin_listen;
  let (stop_tx1, stop_rx1) = mpmc::null_async();
  let h1 = ThreadBuilder::new()
    .name(String::from("if125_uninit_no_uds"))
    .spawn(move || run_generic_topology_until_unpinned(cfg_uninit, stop_rx1))?;

  let mut saw_503 = false;
  for _ in 0..80 {
    if let Ok(resp) = http_roundtrip(
      admin_uninit,
      &format!("GET /healthz HTTP/1.1\r\nHost: {admin_uninit}\r\nConnection: close\r\n\r\n"),
    ) {
      assert!(
        resp.starts_with("HTTP/1.1 503"),
        "uninitialized node without admin_uds must return 503, got: {resp}"
      );
      saw_503 = true;
      break;
    }
    thread_sleep(Duration::from_millis(25));
  }
  assert!(saw_503, "admin endpoint never answered /healthz 503");
  drop(stop_tx1);
  h1.join().map_err(|_| "uninit thread panicked")??;
  let _ = fs::remove_dir_all(&dir_uninit);

  // Phase 2: Dual-core with admin_uds rejects traffic before Init, converges after Init, and drains cleanly.
  let dir = unique_dir("gate_dual_init");
  let sock = PathBuf::from(format!("/tmp/anydb_if125_gate_{}.sock", process::id()));
  let _ = fs::remove_file(&sock);
  let cfg = base_kv_s3_cfg(&dir, 2, Some(sock.clone()));
  let admin_addr = cfg.admin_listen;
  let s3_addr2 = cfg.node.s3_listen.expect("s3 addr phase 2");

  let (stop_tx2, stop_rx2) = mpmc::null_async();
  let h2 = ThreadBuilder::new()
    .name(String::from("if125_dual_init"))
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx2))?;

  let mut saw_pre_init_503 = false;
  for _ in 0..80 {
    if let Ok(resp) = http_roundtrip(
      admin_addr,
      &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
    ) && resp.starts_with("HTTP/1.1 503")
    {
      saw_pre_init_503 = true;
      break;
    }
    thread_sleep(Duration::from_millis(25));
  }
  assert!(saw_pre_init_503, "admin must report 503 prior to Init");
  assert!(
    TcpStream::connect(s3_addr2).is_err(),
    "S3 gateway listener must stay closed prior to Init"
  );

  send_uds_init(&sock);

  let mut converged = false;
  for _ in 0..80 {
    if let Ok(resp) = http_roundtrip(
      admin_addr,
      &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
    ) && resp.starts_with("HTTP/1.1 200")
      && TcpStream::connect(s3_addr2).is_ok()
    {
      converged = true;
      break;
    }
    thread_sleep(Duration::from_millis(25));
  }
  assert!(
    converged,
    "admin /healthz and S3 listener must converge after dual-core Init"
  );

  let stop_start = Instant::now();
  drop(stop_tx2);
  h2.join().map_err(|_| "dual init thread panicked")??;
  assert!(
    stop_start.elapsed() < Duration::from_secs(5),
    "dual-core KvRpcServer/ObjRpcServer/S3 drain took too long: {:?}",
    stop_start.elapsed()
  );
  let _ = fs::remove_file(&sock);

  // Phase 3: Restart dual-core with admin_uds=None on persisted store converges directly to 200.
  let cfg_restart = base_kv_s3_cfg(&dir, 2, None);
  let restart_admin = cfg_restart.admin_listen;
  let restart_s3 = cfg_restart.node.s3_listen.expect("s3 addr phase 3");
  let (stop_tx3, stop_rx3) = mpmc::null_async();
  let h3 = ThreadBuilder::new()
    .name(String::from("if125_dual_restart"))
    .spawn(move || run_generic_topology_until_unpinned(cfg_restart, stop_rx3))?;

  let mut restart_ok = false;
  for _ in 0..80 {
    if let Ok(resp) = http_roundtrip(
      restart_admin,
      &format!("GET /healthz HTTP/1.1\r\nHost: {restart_admin}\r\nConnection: close\r\n\r\n"),
    ) && resp.starts_with("HTTP/1.1 200")
      && TcpStream::connect(restart_s3).is_ok()
    {
      restart_ok = true;
      break;
    }
    thread_sleep(Duration::from_millis(25));
  }
  assert!(
    restart_ok,
    "persisted dual-core restart must converge directly to 200 and open S3"
  );

  drop(stop_tx3);
  h3.join().map_err(|_| "restart thread panicked")??;
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-s3",
  feature = "role-compact"
))]
fn spawn_notify_child_if_requested() -> Option<TestResult> {
  let dir_raw = env::var_os("ANYDB_IF125_NOTIFY_DIR")?;
  let sock_raw = env::var_os("ANYDB_IF125_NOTIFY_ADMIN_SOCK")?;
  let done_raw = env::var_os("ANYDB_IF125_NOTIFY_DONE")?;
  let admin_raw = env::var("ANYDB_IF125_NOTIFY_ADMIN_ADDR").ok()?;
  let s3_raw = env::var("ANYDB_IF125_NOTIFY_S3_ADDR").ok()?;
  let peer_raw = env::var("ANYDB_IF125_NOTIFY_PEER_ADDR").ok()?;
  let dir = PathBuf::from(dir_raw);
  let sock = PathBuf::from(sock_raw);
  let done = PathBuf::from(done_raw);
  let mut cfg = base_kv_s3_cfg(&dir, 2, Some(sock));
  cfg.admin_listen = admin_raw.parse().ok()?;
  cfg.node.s3_listen = Some(s3_raw.parse().ok()?);
  cfg.node.peer_listen = Some(peer_raw.parse().ok()?);
  let (_stop_tx, stop_rx) = mpmc::null_async();
  let res = run_generic_topology_until_unpinned(cfg, stop_rx)
    .map_err(|e| -> Box<dyn error::Error> { e.into() });
  let status = match &res {
    Ok(()) => String::from("ok"),
    Err(err) => err.to_string(),
  };
  let _ = fs::write(done, status);
  Some(res)
}

#[cfg(all(
  target_os = "linux",
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-s3",
  feature = "role-compact"
))]
#[test]
fn uninit_node_with_admin_uds_emits_ready_once_before_init_and_opens_business_after_init()
-> TestResult {
  if let Some(child_res) = spawn_notify_child_if_requested() {
    return child_res;
  }

  use std::os::unix::net::UnixDatagram;

  use hio::proc::{ProcSignal, ProcSpawnDriver, SpawnOpt, StdioMode};
  use hio_trait::PathView;

  let dir = unique_dir("ready_before_init");
  let sock = PathBuf::from(format!("/tmp/anydb_if125_ready_{}.sock", process::id()));
  let notify_sock = PathBuf::from(format!("/tmp/anydb_if125_sd_{}.sock", process::id()));
  let done_file = dir.join("child_done");
  let _ = fs::remove_file(&sock);
  let _ = fs::remove_file(&notify_sock);
  let notify_rx = UnixDatagram::bind(&notify_sock)?;
  notify_rx.set_nonblocking(true)?;

  let probe_cfg = base_kv_s3_cfg(&dir, 2, Some(sock.clone()));
  let admin_addr = probe_cfg.admin_listen;
  let s3_addr = probe_cfg.node.s3_listen.expect("s3 addr");
  let peer_addr = probe_cfg.node.peer_listen.expect("peer addr");
  let admin_addr_str = admin_addr.to_string();
  let s3_addr_str = s3_addr.to_string();
  let peer_addr_str = peer_addr.to_string();
  drop(probe_cfg);

  let exe = env::current_exe()?;
  let rt = Runtime::new()?;
  rt.block_on(async {
    let arg_li = [
      PathView::new(b"--exact"),
      PathView::new(
        b"uninit_node_with_admin_uds_emits_ready_once_before_init_and_opens_business_after_init",
      ),
    ];
    let env_li = [
      (
        PathView::new(b"NOTIFY_SOCKET"),
        PathView::from(notify_sock.as_path()),
      ),
      (
        PathView::new(b"ANYDB_IF125_NOTIFY_DIR"),
        PathView::from(dir.as_path()),
      ),
      (
        PathView::new(b"ANYDB_IF125_NOTIFY_ADMIN_SOCK"),
        PathView::from(sock.as_path()),
      ),
      (
        PathView::new(b"ANYDB_IF125_NOTIFY_DONE"),
        PathView::from(done_file.as_path()),
      ),
      (
        PathView::new(b"ANYDB_IF125_NOTIFY_ADMIN_ADDR"),
        PathView::new(admin_addr_str.as_bytes()),
      ),
      (
        PathView::new(b"ANYDB_IF125_NOTIFY_S3_ADDR"),
        PathView::new(s3_addr_str.as_bytes()),
      ),
      (
        PathView::new(b"ANYDB_IF125_NOTIFY_PEER_ADDR"),
        PathView::new(peer_addr_str.as_bytes()),
      ),
    ];
    let opt = SpawnOpt::new()
      .with_arg_li(&arg_li)
      .with_env_li(&env_li)
      .with_stdin(StdioMode::Null)
      .with_stdout(StdioMode::Null)
      .with_stderr(StdioMode::Null);
    let driver = hio::current_driver();
    let child = driver.proc_spawn(PathView::from(exe.as_path()), &opt, &[])?;

    let mut ready_cnt = 0_u32;
    let mut status_li = Vec::new();
    let mut buf = [0_u8; 4096];
    let mut drain_notify = |ready_cnt: &mut u32, status_li: &mut Vec<String>| {
      while let Ok(n) = notify_rx.recv(&mut buf) {
        let msg = String::from_utf8_lossy(&buf[..n]);
        for line in msg.lines() {
          if line == "READY=1" {
            *ready_cnt += 1;
          } else if let Some(st) = line.strip_prefix("STATUS=") {
            status_li.push(st.to_owned());
          }
        }
      }
    };

    let mut pre_init_ready = false;
    for _ in 0..240 {
      drain_notify(&mut ready_cnt, &mut status_li);
      if ready_cnt == 1
        && sock.exists()
        && let Ok(resp) = http_roundtrip(
          admin_addr,
          &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
        )
      {
        assert!(
          resp.starts_with("HTTP/1.1 503"),
          "expected /healthz 503 before init, got: {resp}"
        );
        pre_init_ready = true;
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    assert!(
      pre_init_ready,
      "expected real NOTIFY_SOCKET READY=1 (ready_cnt == 1), admin.sock, and /healthz 503 before init; ready_cnt={ready_cnt}, status_li={status_li:?}"
    );
    assert_eq!(status_li, ["awaiting-init"]);
    assert!(
      TcpStream::connect(s3_addr).is_err(),
      "S3 listener must stay closed prior to admin UDS init"
    );

    send_uds_init(&sock);

    let mut post_init_ok = false;
    for _ in 0..240 {
      drain_notify(&mut ready_cnt, &mut status_li);
      if let Ok(resp) = http_roundtrip(
        admin_addr,
        &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
      ) && resp.starts_with("HTTP/1.1 200")
        && TcpStream::connect(s3_addr).is_ok()
        && status_li.iter().any(|s| s == "ready")
      {
        post_init_ok = true;
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    assert!(
      post_init_ok,
      "/healthz 200, S3 business port, and STATUS=ready must converge after admin UDS init; status_li={status_li:?}"
    );
    sleep(Duration::from_millis(50)).await;
    drain_notify(&mut ready_cnt, &mut status_li);
    assert_eq!(
      ready_cnt, 1,
      "READY=1 must be emitted exactly once across pre-init and post-init convergence"
    );
    assert_eq!(status_li, ["awaiting-init", "ready"]);

    driver.proc_kill(child.pid, ProcSignal::Terminate)?;
    let mut exit_status = None;
    for _ in 0..200 {
      if let Ok(raw) = fs::read_to_string(&done_file) {
        exit_status = Some(raw);
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
      exit_status.as_deref(),
      Some("ok"),
      "notify child must exit cleanly on SIGTERM"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  let _ = fs::remove_file(&sock);
  let _ = fs::remove_file(&notify_sock);
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[test]
fn multicore_reload_drains_peer_core_gate_and_cancels_on_abort() -> TestResult {
  use hio::rt::run_each_unpinned_with;
  use sd_reload::DrainGate;

  let (drain_tx_li, mut drain_rx_li) = drain_bus(1);
  let peer_rx = drain_rx_li.pop().ok_or("missing peer drain rx")?;
  let (rx_slot_tx, rx_slot_rx) = mpmc::one_async();
  let _ = rx_slot_tx.try_send(peer_rx);
  let (tx_slot_tx, tx_slot_rx) = mpmc::one_async();
  let _ = tx_slot_tx.try_send(drain_tx_li);
  let (held_tx, held_rx) = mpmc::one_async::<()>();
  let (done_tx, done_rx) = mpmc::one_async::<()>();
  let (peer_released_tx, peer_released_rx) = mpmc::one_async::<()>();
  let (reexec_saw_tx, reexec_saw_rx) = mpmc::one_async::<bool>();
  let (peer_reopened_tx, peer_reopened_rx) = mpmc::one_async::<bool>();

  let outcome_li = run_each_unpinned_with(
    2,
    |_, _, b| b,
    move |ctx| {
      let rx_slot_rx = rx_slot_rx.clone();
      let tx_slot_rx = tx_slot_rx.clone();
      let held_tx = held_tx.clone();
      let held_rx = held_rx.clone();
      let done_tx = done_tx.clone();
      let done_rx = done_rx.clone();
      let peer_released_tx = peer_released_tx.clone();
      let peer_released_rx = peer_released_rx.clone();
      let reexec_saw_tx = reexec_saw_tx.clone();
      let peer_reopened_tx = peer_reopened_tx.clone();

      async move {
        if ctx.core_idx == 1 {
          let rx = rx_slot_rx.try_recv().map_err(|e| e.to_string())?;
          let gate = DrainGate::new();
          let stop = Shutdown::new();
          spawn_core_drain_agent(gate.clone(), None, rx, stop.clone());
          let guard = gate.enter().ok_or_else(|| String::from("gate closed"))?;
          let _ = held_tx.try_send(());

          let mut deadline_entered = false;
          for _ in 0..40 {
            if gate.enter().is_none() {
              deadline_entered = true;
              break;
            }
            sleep(Duration::from_millis(5)).await;
          }
          if !deadline_entered {
            return Err(String::from("peer core gate never entered drain state"));
          }
          sleep(Duration::from_millis(35)).await;
          let _ = peer_released_tx.try_send(());
          drop(guard);

          let _ = done_rx.recv().await;
          let _ = peer_reopened_tx.try_send(gate.enter().is_some());
          stop.trigger();
          return Ok(());
        }

        let core_drain_tx = tx_slot_rx.try_recv().map_err(|e| e.to_string())?;
        let _ = held_rx.recv().await;
        let state = Rc::new(RefCell::new(MockState::default()));
        let mock = MockReload {
          state: Rc::clone(&state),
        };
        let ctrl = ReloadController::new(
          mock.clone(),
          ReloadCfg {
            bin_path: PathBuf::from("/opt/bin/anydbd"),
            arg_li: Vec::new(),
            drain_timeout: Duration::from_secs(1),
          },
        );
        state.borrow_mut().pending = Some(Signal::Reload);
        let stop = Shutdown::new();
        let outcome1 = ctrl
          .poll_once_with_peers_async(
            &stop,
            &core_drain_tx,
            || 0,
            |backend, bin, args| {
              let _ = reexec_saw_tx.try_send(peer_released_rx.try_recv().is_ok());
              let backend = backend.clone();
              let bin = bin.to_path_buf();
              let args = args.to_vec();
              async move { backend.reexec(&bin, &args) }
            },
          )
          .await;
        if outcome1 != ReloadOutcome::Reloaded {
          return Err(format!("expected Reloaded, got {outcome1:?}"));
        }

        state.borrow_mut().pending = Some(Signal::Reload);
        let outcome2 = ctrl
          .poll_once_with_peers_async(
            &stop,
            &core_drain_tx,
            || 0,
            |_, _, _| async { Err(ReloadErr::Io(io::Error::other("simulated reexec failure"))) },
          )
          .await;
        if !matches!(outcome2, ReloadOutcome::ReloadAborted(_)) {
          return Err(format!("expected ReloadAborted, got {outcome2:?}"));
        }
        let _ = done_tx.try_send(());
        Ok(())
      }
    },
  )?;
  for outcome in outcome_li {
    outcome?;
  }
  assert!(
    reexec_saw_rx.try_recv().unwrap_or(false),
    "core 0 reexec ran before peer worker core DrainGate drained"
  );
  assert!(
    peer_reopened_rx.try_recv().unwrap_or(false),
    "peer worker core DrainGate was not reopened after CancelDrain on reexec failure"
  );
  Ok(())
}
