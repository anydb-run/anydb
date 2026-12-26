//! Regression tests for RV9_01 (`obj_adapter`), RV9_03 (`lease`), and RV9_04 (`pg/topology`).

use core::{cell::Cell, time::Duration};
use std::rc::Rc;

use anydb_net::Shutdown;
use anydb_spi_tenant::TenantResult;
use anydb_spi_type::DeadlineMs;
use anydb_srv::server::{LeaseAuth, spawn_lease_renew_task};
use hio::{mock::MockDriver, yield_now};
use hio_exec::{Executor, sleep};
use hio_sync::AbortToken;

struct CountingLeaseAuth {
  active: Cell<usize>,
  pending_grace: Cell<usize>,
  pending_checks: Cell<usize>,
  flush_cnt: Cell<usize>,
}

impl CountingLeaseAuth {
  fn new(active: usize, pending_grace: usize) -> Self {
    Self {
      active: Cell::new(active),
      pending_grace: Cell::new(pending_grace),
      pending_checks: Cell::new(0),
      flush_cnt: Cell::new(0),
    }
  }
}

impl LeaseAuth for CountingLeaseAuth {
  fn lease_cnt(&self) -> usize {
    self.active.get()
  }

  fn pending_grace_cnt(&self) -> usize {
    self
      .pending_checks
      .set(self.pending_checks.get().saturating_add(1));
    self.pending_grace.get()
  }

  async fn flush_grace(
    &self,
    _deadline: Option<DeadlineMs>,
    _abort: &AbortToken,
  ) -> TenantResult<usize> {
    self.flush_cnt.set(self.flush_cnt.get().saturating_add(1));
    let cur = self.pending_grace.get();
    self.pending_grace.set(cur.saturating_sub(1));
    Ok(usize::from(cur > 0))
  }
}

#[test]
fn rv9_03_lease_sweeper_stays_timerless_with_active_conns_and_zero_grace() {
  let (driver, _wake) = MockDriver::new(&Default::default()).expect("mock driver");
  driver.advance_clock(Duration::from_secs(1));
  let exec = Executor::with_driver_clock(Rc::clone(&driver));

  let auth = Rc::new(CountingLeaseAuth::new(100, 0));
  let stop = Shutdown::new();

  {
    let _enter = exec.enter();
    spawn_lease_renew_task(Rc::clone(&auth), "pg", &stop);
  }

  // Initial poll runs the loop until it parks on WakeTap: zero user timers must be armed.
  let step1 = exec.poll_step(64).expect("poll step1");
  assert_eq!(
    step1.next_user_deadline_ns, None,
    "active connections with zero pending grace must arm zero timers"
  );
  assert_eq!(auth.flush_cnt.get(), 0);
  let checks_after_step1 = auth.pending_checks.get();

  // Advancing 30 simulated seconds must trigger zero timer wakes and zero flushes.
  driver.advance_clock(Duration::from_secs(30));
  let step_30s = exec.poll_step(64).expect("poll step 30s");
  assert_eq!(step_30s.next_user_deadline_ns, None);
  assert_eq!(auth.flush_cnt.get(), 0);
  assert_eq!(auth.pending_checks.get(), checks_after_step1);

  // Two disconnected scopes enter grace; a real core park/wake triggers WakeTap immediately.
  auth.pending_grace.set(2);
  exec.block_on(async {
    sleep(Duration::from_millis(1)).await;
    yield_now().await;
  });
  assert_eq!(auth.flush_cnt.get(), 1);
  assert_eq!(auth.pending_grace.get(), 1);

  // While 1 pending grace scope remains, the 5s GRACE_SWEEP_STEP timer IS armed
  // (hio_exec's 4-level wheel reports the Level-2 4096ms slot cascade boundary `33.768s`..`36.001s`).
  let step_pending = exec.poll_step(64).expect("poll step pending");
  let pending_deadline = step_pending
    .next_user_deadline_ns
    .expect("pending grace rows must arm the 5s sweep timer");
  assert!(
    (33_000_000_000..=36_100_000_000).contains(&pending_deadline),
    "unexpected 5s sweep timer deadline: {pending_deadline}"
  );

  // Advance 5 seconds so the second grace row flushes and drains pending_grace to 0.
  driver.advance_clock(Duration::from_secs(5));
  let step_drained = exec.poll_step(64).expect("poll step drained");
  assert_eq!(auth.flush_cnt.get(), 2);
  assert_eq!(auth.pending_grace.get(), 0);
  assert_eq!(
    step_drained.next_user_deadline_ns, None,
    "sweeper must drop its timer and re-park on WakeTap once pending grace hits zero"
  );

  // Another 30 simulated seconds with 100 active connections must stay silent and timerless.
  let checks_after_drain = auth.pending_checks.get();
  driver.advance_clock(Duration::from_secs(30));
  let step_after = exec.poll_step(64).expect("poll step after drain");
  assert_eq!(step_after.next_user_deadline_ns, None);
  assert_eq!(auth.flush_cnt.get(), 2);
  assert_eq!(auth.pending_checks.get(), checks_after_drain);

  stop.trigger();
  let _ = exec.poll_step(64).expect("poll stop");
}

#[cfg(feature = "role-obj")]
use std::{
  env, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

#[cfg(feature = "role-obj")]
struct CleanDir(PathBuf);

#[cfg(feature = "role-obj")]
impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[cfg(feature = "role-obj")]
fn rv9_temp_dir(tag: &str) -> CleanDir {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let path = env::temp_dir().join(format!("anydb-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&path);
  fs::create_dir_all(&path).expect("create temp dir");
  CleanDir(path)
}

#[cfg(feature = "role-obj")]
#[test]
fn rv9_01_local_disk_obj_queued_cancel_and_shielded_stream_exclusion() {
  use core::cell::RefCell;

  use anydb_obj_disk::{DiskCfg, DiskObjStore, SyncPolicy};
  use anydb_spi_obj::{ChecksumAlg, ObjKey, ObjStore, ObjStreamStore, PutCond, StreamPutInit};
  use anydb_srv::server::obj_adapter::LocalDiskObj;
  use hio::{Runtime, spawn_local};
  use hio_exec::timeout;
  use hio_sync::Notify;

  let dir = rv9_temp_dir("rv9-01");

  Runtime::new().expect("create runtime").block_on(async {
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let disk = DiskObjStore::open(cfg.clone()).await.expect("open disk");
    let store = LocalDiskObj::new(disk);

    let gate_wake = Rc::new(Notify::new());
    let stream_started = Rc::new(Notify::new());
    let stream_store = store.clone();
    let stream_wake = Rc::clone(&gate_wake);
    let started_notify = Rc::clone(&stream_started);
    let stream_task = spawn_local(async move {
      let key = ObjKey::parse("rv9/stream-hold").expect("key");
      let chunk_idx = RefCell::new(0_u8);
      stream_store
        .put_stream(
          StreamPutInit {
            key,
            cond: PutCond::if_absent(),
            chunk_byte: 1024,
            max_inflight: 2,
            checksum_alg: ChecksumAlg::Crc32c,
          },
          || {
            let mut idx = chunk_idx.borrow_mut();
            *idx = idx.saturating_add(1);
            let cur = *idx;
            let wake = Rc::clone(&stream_wake);
            let started = Rc::clone(&started_notify);
            async move {
              if cur == 1 {
                started.notify_one();
                wake.notified().await;
                Ok(Some(vec![0x11_u8; 1024]))
              } else {
                Ok(None)
              }
            }
          },
        )
        .await
    });

    timeout(Duration::from_secs(2), stream_started.notified())
      .await
      .expect("put_stream must reach chunk callback and hold the mutex");

    // Queue `k1`, a timed-out `k2`, and `k3` behind `put_stream`.
    let s1 = store.clone();
    let h1 = spawn_local(async move {
      let k1 = ObjKey::parse("rv9/k1").expect("k1");
      s1.put(&k1, b"first-value", PutCond::if_absent()).await
    });
    let s2 = store.clone();
    let h2 = spawn_local(async move {
      let k2 = ObjKey::parse("rv9/k2-cancelled").expect("k2");
      timeout(
        Duration::from_millis(2),
        s2.put(&k2, b"never-written", PutCond::if_absent()),
      )
      .await
    });
    let s3 = store.clone();
    let h3 = spawn_local(async move {
      let k3 = ObjKey::parse("rv9/k3").expect("k3");
      s3.put(&k3, b"third-value", PutCond::if_absent()).await
    });

    // Wait for `h2` to time out while `put_stream` still holds the mutex.
    let _timed_out: hio_exec::Elapsed = h2
      .await
      .expect("join cancelled task")
      .expect_err("queued put must time out cleanly");

    // Release `put_stream` and verify `k1` and `k3` finish cleanly without lock leak.
    gate_wake.notify_one();
    let stream_meta = stream_task
      .await
      .expect("join stream")
      .expect("put_stream succeeds");
    assert_eq!(stream_meta.size_byte, 1024);

    assert_eq!(
      h1.await.expect("join h1").expect("k1 put").size_byte,
      b"first-value".len() as u64
    );
    assert_eq!(
      h3.await.expect("join h3").expect("k3 put").size_byte,
      b"third-value".len() as u64
    );

    drop(store);
    let reopened = DiskObjStore::open(cfg).await.expect("reopen");
    assert_eq!(
      reopened
        .get(&ObjKey::parse("rv9/k1").expect("k1"))
        .await
        .expect("get k1")
        .data,
      b"first-value"
    );
    assert_eq!(
      reopened
        .get(&ObjKey::parse("rv9/k3").expect("k3"))
        .await
        .expect("get k3")
        .data,
      b"third-value"
    );
    assert!(
      matches!(
        reopened
          .get(&ObjKey::parse("rv9/k2-cancelled").expect("k2"))
          .await,
        Err(anydb_spi_obj::ObjErr::NotFound)
      ),
      "cancelled queued put must not leave a partial write"
    );
  });
}

#[cfg(all(
  feature = "role-sql",
  feature = "role-kv",
  feature = "role-obj",
  feature = "role-consensus"
))]
#[test]
fn rv9_04_pg_topology_multicore_boot_seeded_and_clean_shutdown() {
  use std::{
    fs,
    io::{Read, Write},
    net::{
      IpAddr, Ipv4Addr, Shutdown as StdShutdown, SocketAddr, TcpListener, TcpStream, UdpSocket,
    },
    os::unix::net::UnixStream as StdUnixStream,
    path::Path,
    thread::{Builder as ThreadBuilder, JoinHandle, sleep as std_sleep},
  };

  use anydb_base::admin_uds::{
    UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
  };
  use anydb_cli::{
    cfg::SslMode,
    wire::{ClientCfg, PgClient},
  };
  use anydb_spi_type::EngineId;
  use anydb_srv::{
    config::{self, FileCfg},
    error::Result as SrvResult,
    role::NodeRole,
    server::{
      admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
      run_generic_topology_until_unpinned, run_topology_until_unpinned,
    },
  };
  use clap_args::clap::Command;
  use hio::Runtime;
  use hio_chan::mpmc;

  fn free_tcp_addr() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
      .expect("bind tcp")
      .local_addr()
      .expect("tcp addr")
  }

  fn free_peer_block() -> SocketAddr {
    for _ in 0..32 {
      if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
        let base = u0.local_addr().expect("u0").port();
        if base < 65000
          && let Ok(u1) = UdpSocket::bind(("127.0.0.1", base + 1))
          && let Ok(u2) = UdpSocket::bind(("127.0.0.1", base + 2))
        {
          drop((u0, u1, u2));
          return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
        }
      }
    }
    panic!("failed to reserve 3 consecutive UDP ports");
  }

  fn wait_healthz(admin_addr: SocketAddr, handle: &JoinHandle<SrvResult<()>>) {
    for _ in 0..160 {
      assert!(
        !handle.is_finished(),
        "node thread exited early before /healthz"
      );
      if let Ok(mut s) = TcpStream::connect(admin_addr) {
        let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
        let _ = s.write_all(
          format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n")
            .as_bytes(),
        );
        let _ = s.shutdown(StdShutdown::Write);
        let mut resp = String::new();
        if s.read_to_string(&mut resp).is_ok() && resp.starts_with("HTTP/1.1 200") {
          return;
        }
      }
      std_sleep(Duration::from_millis(50));
    }
    panic!("admin /healthz on {admin_addr} never became ready");
  }

  fn send_uds_init(sock: &Path, handle: &JoinHandle<SrvResult<()>>) {
    let mut stream = None;
    for _ in 0..160 {
      assert!(
        !handle.is_finished(),
        "storage thread exited early before creating admin UDS"
      );
      if let Ok(conn) = StdUnixStream::connect(sock) {
        stream = Some(conn);
        break;
      }
      std_sleep(Duration::from_millis(25));
    }
    let mut conn = stream.expect("connect storage admin UDS");
    let timeout_ok = conn.set_read_timeout(Some(Duration::from_secs(3)));
    timeout_ok.expect("uds timeout");
    let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
    conn.read_exact(&mut hdr).expect("read challenge hdr");
    let mut ch_buf = vec![0u8; decode_uds_frame_len(hdr).expect("decode challenge len")];
    conn.read_exact(&mut ch_buf).expect("read challenge");
    let _challenge: AdminUdsChallenge = decode_uds_payload(&ch_buf).expect("decode challenge");
    let frame = encode_uds_frame(&AdminUdsRequest::Init {
      admin_user: String::from("admin"),
      password: String::from("TestPassw0rd!"),
      engine_mask: u64::MAX,
    })
    .expect("encode init");
    conn.write_all(&frame).expect("write init");
    conn.flush().expect("flush init");
    conn.read_exact(&mut hdr).expect("read resp hdr");
    let mut resp_buf = vec![0u8; decode_uds_frame_len(hdr).expect("decode resp len")];
    conn.read_exact(&mut resp_buf).expect("read init resp");
    let resp: AdminUdsResponse = decode_uds_payload(&resp_buf).expect("decode init resp");
    assert!(resp.ok, "UDS Init failed: {resp:?}");
  }

  let storage_dir = rv9_temp_dir("rv9-04-st");
  let sql_dir = rv9_temp_dir("rv9-04-sql");

  let peer_base = free_peer_block();
  let obj_addr = SocketAddr::new(peer_base.ip(), peer_base.port() + 1);
  let storage_admin = free_tcp_addr();

  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut st_cfg = config::build_cfg(&matches, FileCfg::default()).expect("default cfg");
  st_cfg.conf_dir = storage_dir.0.clone();
  st_cfg.engine.data_dir = Some(storage_dir.0.clone());
  st_cfg.engine.node_id = Some(1);
  st_cfg.engine.worker_core_cnt = 1;
  let storage_uds = storage_dir.0.join("admin.sock");
  let _ = fs::remove_file(&storage_uds);
  st_cfg.admin_listen = storage_admin;
  st_cfg.admin_uds = Some(storage_uds.clone());
  st_cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  st_cfg.node.peer_listen = Some(peer_base);
  st_cfg.node.shard_count = Some(2);
  st_cfg.node.init_shard_li = Some(vec![0, 1]);
  st_cfg.node.dns_enabled = Some(false);
  st_cfg.node.mail_enabled = Some(false);
  if let Some(pg) = st_cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }

  let (st_stop_tx, st_stop_rx) = mpmc::null_async();
  let st_handle = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(st_cfg, st_stop_rx))
    .expect("spawn storage");
  send_uds_init(&storage_uds, &st_handle);
  let _ = fs::remove_file(&storage_uds);
  wait_healthz(storage_admin, &st_handle);

  let pg_addr = free_tcp_addr();
  let sql_admin = free_tcp_addr();
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default sql cfg");
  cfg.conf_dir = sql_dir.0.clone();
  cfg.engine.data_dir = None;
  cfg.engine.node_id = Some(2);
  cfg.engine.worker_core_cnt = 2;
  cfg.admin_listen = sql_admin;
  cfg.admin_uds = None;
  cfg.node.enabled_role_li = vec![NodeRole::Sql];
  cfg.node.peer_listen = None;
  cfg.node.kv_peer_li = vec![peer_base];
  cfg.node.obj_peer_li = vec![obj_addr];
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = true;
    pg.plain_listen = pg_addr;
  }

  let (stop_tx, stop_rx) = mpmc::null_async();
  let handle = ThreadBuilder::new()
    .spawn(move || run_topology_until_unpinned(cfg, stop_rx))
    .expect("spawn topology");
  wait_healthz(sql_admin, &handle);

  // With admin_uds == None, the seeded default catalog allows immediate PG connection and SQL query.
  Runtime::new().expect("client rt").block_on(async {
    let mut client = PgClient::connect(&ClientCfg {
      host: String::from("127.0.0.1"),
      port: pg_addr.port(),
      user: String::from("anydb"),
      password: String::from("secret"),
      database: Some(String::from("anydb")),
      org: None,
      keyspace: None,
      application_name: String::from("rv9-04-topo-test"),
      ssl: SslMode::Disable,
    })
    .await
    .expect("pg client connect to seeded multi-core topology");
    let res = client.query("SELECT 42").await.expect("select 42");
    assert_eq!(res.row_cnt(), 1);
    assert_eq!(res.row_li[0][0].as_deref(), Some(b"42".as_slice()));
    client.close().await;
  });

  drop(stop_tx);
  handle
    .join()
    .expect("join topology thread")
    .expect("multi-core topology shutdown cleanly");
  drop(st_stop_tx);
  st_handle
    .join()
    .expect("join storage thread")
    .expect("storage node shutdown cleanly");
}

#[cfg(feature = "role-sql")]
#[test]
fn rv9_04_pg_topology_cancel_plan_bounds_and_clean_sequential_error_recovery() {
  use std::net::{IpAddr, Ipv4Addr, SocketAddr};

  use anydb_net::PID_CORE_CNT;
  use anydb_spi_type::EngineId;
  use anydb_srv::{
    config::{self, FileCfg},
    error::Error as SrvError,
    role::NodeRole,
    server::{
      pg::{cancel_server_cnt, check_cancel_core_cnt},
      run_topology_until_unpinned,
    },
  };
  use clap_args::clap::Command;
  use hio_chan::mpmc;

  // Cancel slot accounting matches `worker_cnt * (1 + tls) + uds`.
  assert_eq!(cancel_server_cnt(4, false, true, true), 0);
  assert_eq!(cancel_server_cnt(4, true, false, false), 4);
  assert_eq!(cancel_server_cnt(4, true, true, false), 8);
  assert_eq!(cancel_server_cnt(4, true, true, true), 9);
  check_cancel_core_cnt(PID_CORE_CNT).expect("max PID_CORE_CNT listeners must be accepted");
  let cap_err = check_cancel_core_cnt(PID_CORE_CNT + 1)
    .expect_err("exceeding PID_CORE_CNT listeners must fail explicitly");
  let expected_cap = format!(
    "{} listeners exceed the {} pid core field",
    PID_CORE_CNT + 1,
    PID_CORE_CNT
  );
  assert!(
    matches!(&cap_err, SrvError::Server(msg) if msg.as_str() == expected_cap.as_str()),
    "unexpected cancel cap error: {cap_err}"
  );

  // Consecutive `run_topology_until_unpinned` failures on the same thread leave zero stale state.
  for run_idx in 0..2_u32 {
    let matches = config::configure_cmd(Command::new("anydbd"))
      .try_get_matches_from(["anydbd"])
      .expect("default matches");
    let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default cfg");
    cfg.engine.node_id = Some(10 + run_idx);
    cfg.engine.data_dir = None;
    cfg.engine.worker_core_cnt = 2;
    cfg.node.enabled_role_li = vec![NodeRole::Sql];
    cfg.node.kv_peer_li.clear();
    cfg.node.obj_peer_li.clear();
    cfg.node.dns_enabled = Some(false);
    cfg.node.mail_enabled = Some(false);
    if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
      pg.enabled = true;
      pg.plain_listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    }
    let (_stop_tx, stop_rx) = mpmc::null_async();
    let err = run_topology_until_unpinned(cfg, stop_rx)
      .expect_err("query-only SQL without KV backend must fail cleanly");
    assert!(
      matches!(
        &err,
        SrvError::Invalid(msg)
          if msg.as_str()
            == "role-sql requires either local role-kv/data_dir or remote kv_peer_li endpoints"
      ),
      "unexpected missing-KV SQL error: {err}"
    );
  }
}

#[test]
fn rv19_03_real_lease_plane_host_sweeps_disconnect_grace_on_idle_core() {
  use core::{
    future::Future,
    pin::pin,
    task::{Context, Poll, Waker},
  };

  use anydb_mock_kv::spi::MemKvStore;
  use anydb_spi_tenant::{
    AuthSession, CapMask, EngineAuthSpi, EngineLoginReq, LeasePlaneHost, TriggerCtx,
  };
  use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
  use anydb_tenant::TenantPlane;
  use hio_sync::AbortSource;

  struct RealPlaneHost(Rc<TenantPlane<MemKvStore>>);

  impl LeasePlaneHost for RealPlaneHost {
    type Plane = TenantPlane<MemKvStore>;

    fn lease_plane(&self) -> &Self::Plane {
      self.0.as_ref()
    }
  }

  let (driver, _wake) = MockDriver::new(&Default::default()).expect("mock driver");
  driver.advance_clock(Duration::from_secs(1));
  let exec = Executor::with_driver_clock(Rc::clone(&driver));

  let plane = Rc::new(TenantPlane::new(MemKvStore::new()).expect("tenant plane"));
  plane.set_grace_ms(250);
  plane.set_lease_clock_ms(Some(1_000));
  let host = Rc::new(RealPlaneHost(Rc::clone(&plane)));

  let lease = exec.block_on(async {
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let meta = plane
      .create_tenant(
        TenantId::ROOT,
        TenantId::ROOT,
        "grace-host",
        Some("grace-host"),
      )
      .await
      .expect("create tenant");
    let tid = TenantId::new(meta.tenant_id).expect("tid");
    let admin = AuthSession {
      tenant_id: tid,
      principal_id: PrincipalId::new(1).expect("admin"),
      engine_id: EngineId::PG,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    let u = plane
      .create_principal(&admin, "alice", CapMask::ALL)
      .await
      .expect("principal");
    plane
      .bind_credential(&admin, u.principal_id, EngineId::PG, 1, b"pw")
      .await
      .expect("cred");
    let abort_src = AbortSource::new();
    let abort = abort_src.token();
    let lookup = plane
      .resolve_auth(
        &EngineLoginReq {
          engine_id: EngineId::PG,
          principal_name: "alice",
          database_name: "db",
          tenant_hint: Some("grace-host"),
          sni_host: None,
          is_tls: false,
          default_tenant: None,
        },
        None,
        &abort,
      )
      .await
      .expect("resolve");
    plane
      .acquire_conn_lease(&lookup, None, &abort)
      .await
      .expect("acquire")
  });

  let stop = Shutdown::new();
  {
    let _enter = exec.enter();
    spawn_lease_renew_task(Rc::clone(&host), "pg", &stop);
  }

  // Active connection with zero grace parks without any timer.
  let step_idle = exec.poll_step(64).expect("poll idle");
  assert_eq!(step_idle.next_user_deadline_ns, None);
  assert_eq!(host.lease_cnt(), 1);
  assert_eq!(host.pending_grace_cnt(), 0);

  // 30s idle with active connection still arms zero timers.
  driver.advance_clock(Duration::from_secs(30));
  plane.set_lease_clock_ms(Some(31_000));
  let step_30s = exec.poll_step(64).expect("poll 30s");
  assert_eq!(step_30s.next_user_deadline_ns, None);
  assert_eq!(host.lease_cnt(), 1);

  // Release directly without pulsing MockDriver/WakeTap: only `grace_notify` wakes the sweeper.
  {
    let _enter = exec.enter();
    let mut cx = Context::from_waker(Waker::noop());
    let mut rel_fut = pin!(plane.release_conn_lease(lease));
    assert!(matches!(
      rel_fut.as_mut().poll(&mut cx),
      Poll::Ready(Ok(()))
    ));
  }
  assert_eq!(host.pending_grace_cnt(), 1);

  let step_grace = exec.poll_step(64).expect("poll grace armed");
  let grace_deadline = step_grace
    .next_user_deadline_ns
    .expect("real LeasePlaneHost must wake on enqueue and arm grace sweep timer");
  assert!(
    (31_200_000_000..=31_350_000_000).contains(&grace_deadline),
    "unexpected 250ms grace sweep timer deadline: {grace_deadline}"
  );
  assert_eq!(host.pending_grace_cnt(), 1);
  assert_eq!(host.lease_cnt(), 1);

  // Advance past the 250ms grace window: sweeper flushes the slice to 0 and drops its timer.
  driver.advance_clock(Duration::from_millis(250));
  plane.set_lease_clock_ms(Some(31_250));
  let step_drained = exec.poll_step(64).expect("poll drained");
  assert_eq!(host.pending_grace_cnt(), 0);
  assert_eq!(host.lease_cnt(), 0);
  assert_eq!(step_drained.next_user_deadline_ns, None);

  stop.trigger();
  let _ = exec.poll_step(64).expect("poll stop");
}

#[cfg(feature = "role-sql")]
#[test]
fn rv19_03_pg_org_auth_sweeps_disconnect_grace_on_real_runtime() {
  use anydb_base::TimeoutCeiling;
  use anydb_mock_kv::spi::MockKvCluster;
  use anydb_pg_engine::{AnyDbConfig, EngineCtx, PgOrgAuth};
  use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq, LeasePlaneHost};
  use anydb_spi_type::EngineMask;
  use hio::Runtime;
  use hio_sync::AbortSource;

  Runtime::new().expect("rt").block_on(async {
    let cluster = MockKvCluster::new();
    let store = cluster
      .scoped_by_name("rv19_03_pg_org_auth")
      .expect("store");
    let engine =
      Rc::new(EngineCtx::from_backend(store, &AnyDbConfig::default()).expect("engine ctx"));
    engine
      .tenant_plane()
      .bootstrap_root(EngineMask::ALL)
      .await
      .expect("bootstrap");
    engine
      .seed("default", "anydb", "anydb", TimeoutCeiling::default())
      .await
      .expect("seed");
    let auth = Rc::new(PgOrgAuth::new(Rc::clone(&engine), Some("default")));
    auth.lease_plane().set_grace_ms(120);

    let stop = Shutdown::new();
    spawn_lease_renew_task(Rc::clone(&auth), "pg", &stop);
    sleep(Duration::from_millis(20)).await;

    let abort_src = AbortSource::new();
    let abort = abort_src.token();
    let lookup = auth
      .resolve_auth(
        &EngineLoginReq {
          engine_id: anydb_spi_type::EngineId::PG,
          principal_name: "anydb",
          database_name: "anydb",
          tenant_hint: None,
          sni_host: None,
          is_tls: false,
          default_tenant: None,
        },
        None,
        &abort,
      )
      .await
      .expect("resolve");
    let lease = auth
      .acquire_conn_lease(&lookup, None, &abort)
      .await
      .expect("acquire");
    assert_eq!(auth.active_lease_cnt(), 1);

    auth.release_conn_lease(lease).await.expect("release");
    assert_eq!(auth.lease_plane().pending_grace_cnt(), 1);

    // Wait beyond 120ms grace window; the production `PgOrgAuth` bridge sweeps without manual flush.
    for _ in 0..30 {
      if auth.active_lease_cnt() == 0 && auth.lease_plane().pending_grace_cnt() == 0 {
        break;
      }
      sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(auth.lease_plane().pending_grace_cnt(), 0);
    assert_eq!(auth.active_lease_cnt(), 0);

    stop.trigger();
    sleep(Duration::from_millis(10)).await;
  });
}
