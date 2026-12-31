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

#[derive(Default)]
struct CountingLeaseAuth {
  active: Cell<usize>,
  pending_grace: Cell<usize>,
  pending_checks: Cell<usize>,
  flush_cnt: Cell<usize>,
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

  let auth = Rc::new(CountingLeaseAuth {
    active: Cell::new(100),
    ..CountingLeaseAuth::default()
  });
  let stop = Shutdown::new();

  {
    let _enter = exec.enter();
    spawn_lease_renew_task(Rc::clone(&auth), "pg", &stop);
  }

  // Initial poll runs the loop until it parks on WakeTap: zero user timers must be armed.
  assert_eq!(
    exec
      .poll_step(64)
      .expect("poll step1")
      .next_user_deadline_ns,
    None
  );
  assert_eq!(auth.flush_cnt.get(), 0);
  let checks_after_step1 = auth.pending_checks.get();

  // Advancing 30 simulated seconds must trigger zero timer wakes and zero flushes.
  driver.advance_clock(Duration::from_secs(30));
  assert_eq!(
    exec.poll_step(64).expect("poll 30s").next_user_deadline_ns,
    None
  );
  assert_eq!(
    (auth.flush_cnt.get(), auth.pending_checks.get()),
    (0, checks_after_step1)
  );

  // Two disconnected scopes enter grace; a real core park/wake triggers WakeTap immediately.
  auth.pending_grace.set(2);
  exec.block_on(Box::pin(async {
    sleep(Duration::from_millis(1)).await;
    yield_now().await;
  }));
  assert_eq!((auth.flush_cnt.get(), auth.pending_grace.get()), (1, 1));

  // While 1 pending grace scope remains, the 5s GRACE_SWEEP_STEP timer IS armed
  // (hio_exec's 4-level wheel reports the Level-2 4096ms slot cascade boundary `33.768s`..`36.001s`).
  let pending_deadline = exec
    .poll_step(64)
    .expect("poll pending")
    .next_user_deadline_ns
    .expect("pending grace rows must arm the 5s sweep timer");
  assert!(
    (33_000_000_000..=36_100_000_000).contains(&pending_deadline),
    "unexpected 5s sweep timer deadline: {pending_deadline}"
  );

  // Advance 5 seconds so the second grace row flushes and drains pending_grace to 0.
  driver.advance_clock(Duration::from_secs(5));
  assert_eq!(
    exec
      .poll_step(64)
      .expect("poll drained")
      .next_user_deadline_ns,
    None
  );
  assert_eq!((auth.flush_cnt.get(), auth.pending_grace.get()), (2, 0));

  // Another 30 simulated seconds with 100 active connections must stay silent and timerless.
  let checks_after_drain = auth.pending_checks.get();
  driver.advance_clock(Duration::from_secs(30));
  assert_eq!(
    exec
      .poll_step(64)
      .expect("poll after")
      .next_user_deadline_ns,
    None
  );
  assert_eq!(
    (auth.flush_cnt.get(), auth.pending_checks.get()),
    (2, checks_after_drain)
  );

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
mod rv9_01_obj {
  use core::cell::{Cell, RefCell};
  use std::{path::Path, rc::Rc};

  use anydb_mock_obj::MemVolStore;
  use anydb_obj_disk::{DiskCfg, DiskObjStore, SyncPolicy};
  use anydb_spi_obj::{
    ChecksumAlg, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore, PutCond,
    StreamPutInit, UnsupportedPinned, VolKind, VolResult, VolStore,
  };
  use anydb_srv::server::obj_adapter::LocalDiskObj;
  use hio::{JoinHandle, Runtime, spawn_local};
  use hio_exec::timeout;
  use hio_sync::Notify;

  use super::{Duration, rv9_temp_dir};

  #[derive(Clone)]
  struct BlockingVol {
    inner: MemVolStore,
    pause_next_write: Rc<Cell<bool>>,
    entered: Rc<Notify>,
    release: Rc<Notify>,
  }

  impl VolStore for BlockingVol {
    type PinnedFile = UnsupportedPinned;
    async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
      self.inner.read_at(offset, buf).await
    }
    async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
      if self.pause_next_write.replace(false) {
        self.entered.notify_one();
        self.release.notified().await;
      }
      self.inner.write_at(offset, data).await
    }
    async fn flush(&self) -> VolResult<()> {
      self.inner.flush().await
    }
    async fn discard(&self, offset: u64, len: u64) -> VolResult<()> {
      self.inner.discard(offset, len).await
    }
    fn capacity_byte(&self) -> u64 {
      self.inner.capacity_byte()
    }
    async fn refresh_capacity(&self) -> VolResult<u64> {
      self.inner.refresh_capacity().await
    }
    fn align_byte(&self) -> u32 {
      self.inner.align_byte()
    }
    fn vol_kind(&self) -> VolKind {
      self.inner.vol_kind()
    }
  }

  fn key(s: &str) -> ObjKey {
    ObjKey::parse(s).expect("key")
  }

  fn disk_cfg(root: &Path) -> DiskCfg {
    DiskCfg {
      root: root.to_path_buf(),
      block_byte: 4096,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: ChecksumAlg::Crc32c,
    }
  }

  fn spawn_put(
    disk: &Rc<DiskObjStore<BlockingVol>>,
    name: &'static str,
    data: &'static [u8],
  ) -> JoinHandle<ObjResult<ObjMeta>> {
    let d = Rc::clone(disk);
    spawn_local(async move { d.put(&key(name), data, PutCond::if_absent()).await })
  }

  pub(super) fn run() {
    let dir = rv9_temp_dir("rv9-01");
    let vol_dir = rv9_temp_dir("rv9-01-vol");
    Runtime::new().expect("rt").block_on(Box::pin(async {
      // 1. LR1_03: pausing inside `next_chunk()` buffers lock-free without blocking concurrent puts.
      let store = LocalDiskObj::new(DiskObjStore::open(disk_cfg(&dir.0)).await.expect("open"));
      let gate_wake = Rc::new(Notify::new());
      let stream_started = Rc::new(Notify::new());
      let (w_ref, s_ref) = (Rc::clone(&gate_wake), Rc::clone(&stream_started));
      let stream_store = store.clone();
      let stream_task = spawn_local(async move {
        let chunk_idx = RefCell::new(0_u8);
        let init = StreamPutInit {
          key: key("rv9/stream-hold"),
          cond: PutCond::if_absent(),
          chunk_byte: 1024,
          max_inflight: 2,
          checksum_alg: ChecksumAlg::Crc32c,
        };
        stream_store
          .put_stream(init, || {
            let mut idx = chunk_idx.borrow_mut();
            *idx = idx.saturating_add(1);
            let cur = *idx;
            let (w, s) = (Rc::clone(&w_ref), Rc::clone(&s_ref));
            async move {
              if cur == 1 {
                s.notify_one();
                w.notified().await;
                Ok(Some(vec![0x11_u8; 1024]))
              } else {
                Ok(None)
              }
            }
          })
          .await
      });
      timeout(Duration::from_secs(2), stream_started.notified())
        .await
        .expect("put_stream must reach chunk callback");
      let conc = timeout(
        Duration::from_secs(2),
        store.put(
          &key("rv9/concurrent"),
          b"concurrent-ok",
          PutCond::if_absent(),
        ),
      )
      .await
      .expect("concurrent put must not block during next_chunk")
      .expect("concurrent put succeeds");
      assert_eq!(conc.size_byte, 13);
      gate_wake.notify_one();
      assert_eq!(
        stream_task.await.expect("join").expect("stream").size_byte,
        1024
      );
      drop(store);

      // 2. Block `VolStore::write_at` while holding `catalog_gate`, cancel queued `k2`, and verify recovery.
      let vol = BlockingVol {
        inner: MemVolStore::new(640 * 1024, 4096).expect("mem vol"),
        pause_next_write: Rc::new(Cell::new(false)),
        entered: Rc::new(Notify::new()),
        release: Rc::new(Notify::new()),
      };
      let vol_cfg = disk_cfg(&vol_dir.0);
      let vol_disk = Rc::new(
        DiskObjStore::open_with_vol_and_seg(vol_cfg.clone(), vol.clone(), 64 * 1024)
          .await
          .expect("open vol disk"),
      );
      vol.pause_next_write.set(true);
      let holder = spawn_put(&vol_disk, "rv9/holder", b"holder-value");
      timeout(Duration::from_secs(2), vol.entered.notified())
        .await
        .expect("holder write_at must occupy catalog_gate");

      let h1 = spawn_put(&vol_disk, "rv9/k1", b"first-value");
      let d2 = Rc::clone(&vol_disk);
      let h2 = spawn_local(async move {
        let k2 = key("rv9/k2-cancelled");
        timeout(
          Duration::from_millis(2),
          d2.put(&k2, b"never-written", PutCond::if_absent()),
        )
        .await
      });
      let h3 = spawn_put(&vol_disk, "rv9/k3", b"third-value");
      let _timed_out: hio_exec::Elapsed = h2
        .await
        .expect("join cancelled task")
        .expect_err("queued put must time out cleanly");

      vol.release.notify_one();
      for (task, expected) in [
        (holder, b"holder-value".as_slice()),
        (h1, b"first-value".as_slice()),
        (h3, b"third-value".as_slice()),
      ] {
        let meta = task.await.expect("join").expect("put");
        assert_eq!(meta.size_byte, expected.len() as u64);
      }
      let after_meta = vol_disk
        .put(&key("rv9/after"), b"after-cancel", PutCond::if_absent())
        .await
        .expect("after");
      assert_eq!(after_meta.size_byte, 12);

      drop(vol_disk);
      let reopened = DiskObjStore::open_with_vol_and_seg(vol_cfg, vol, 64 * 1024)
        .await
        .expect("reopen");
      for (name, expected) in [
        ("rv9/holder", b"holder-value".as_slice()),
        ("rv9/k1", b"first-value".as_slice()),
        ("rv9/k3", b"third-value".as_slice()),
        ("rv9/after", b"after-cancel".as_slice()),
      ] {
        assert_eq!(reopened.get(&key(name)).await.expect("get").data, expected);
      }
      assert!(
        matches!(
          reopened.get(&key("rv9/k2-cancelled")).await,
          Err(ObjErr::NotFound)
        ),
        "cancelled queued put must not leave a partial write"
      );
    }));
  }
}

#[cfg(feature = "role-obj")]
#[test]
fn rv9_01_local_disk_obj_queued_cancel_and_shielded_stream_exclusion() {
  rv9_01_obj::run();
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

  use anydb_admin_proto::{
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
      .expect("bind")
      .local_addr()
      .expect("addr")
  }

  fn free_peer_block() -> SocketAddr {
    for _ in 0..32 {
      if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
        let base = u0.local_addr().expect("u0").port();
        if base < 65000
          && UdpSocket::bind(("127.0.0.1", base + 1)).is_ok()
          && UdpSocket::bind(("127.0.0.1", base + 2)).is_ok()
        {
          return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
        }
      }
    }
    panic!("failed to reserve 3 consecutive UDP ports");
  }

  fn wait_healthz(admin_addr: SocketAddr, handle: &JoinHandle<SrvResult<()>>) {
    let req = format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n");
    for _ in 0..160 {
      assert!(
        !handle.is_finished(),
        "node thread exited early before /healthz"
      );
      if let Ok(mut s) = TcpStream::connect(admin_addr) {
        let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
        let _ = s.write_all(req.as_bytes());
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

  fn read_uds_frame<T: for<'a> icode::Decode<'a>>(conn: &mut StdUnixStream) -> T {
    let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
    conn.read_exact(&mut hdr).expect("read hdr");
    let mut buf = vec![0u8; decode_uds_frame_len(hdr).expect("decode len")];
    conn.read_exact(&mut buf).expect("read payload");
    decode_uds_payload(&buf).expect("decode payload")
  }

  fn send_uds_init(sock: &Path, handle: &JoinHandle<SrvResult<()>>) {
    let mut conn = (0..160)
      .find_map(|_| {
        assert!(!handle.is_finished(), "storage thread exited early");
        StdUnixStream::connect(sock).ok().or_else(|| {
          std_sleep(Duration::from_millis(25));
          None
        })
      })
      .expect("connect storage admin UDS");
    conn
      .set_read_timeout(Some(Duration::from_secs(3)))
      .expect("uds timeout");
    let _challenge: AdminUdsChallenge = read_uds_frame(&mut conn);
    let frame = encode_uds_frame(&AdminUdsRequest::Init {
      admin_user: String::from("admin"),
      password: String::from("TestPassw0rd!"),
      engine_mask: u64::MAX,
    })
    .expect("encode init");
    conn.write_all(&frame).expect("write init");
    conn.flush().expect("flush init");
    assert!(
      read_uds_frame::<AdminUdsResponse>(&mut conn).ok,
      "UDS Init failed"
    );
  }

  let storage_dir = rv9_temp_dir("rv9-04-st");
  let sql_dir = rv9_temp_dir("rv9-04-sql");

  let peer_base = free_peer_block();
  let obj_addr = SocketAddr::new(peer_base.ip(), peer_base.port() + 1);
  let storage_admin = free_tcp_addr();

  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let base_cfg = |dir: &Path,
                  node_id: u32,
                  worker_core_cnt: usize,
                  listen: SocketAddr,
                  pg_port: Option<SocketAddr>| {
    let mut c = config::build_cfg(&matches, FileCfg::default()).expect("default cfg");
    c.conf_dir = dir.to_path_buf();
    c.engine.shared.node_id = Some(node_id);
    c.engine.shared.worker_core_cnt = worker_core_cnt;
    c.admin_listen = listen;
    c.node.dns_enabled = Some(false);
    c.node.mail_enabled = Some(false);
    if let Some(pg) = c.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
      pg.enabled = pg_port.is_some();
      if let Some(addr) = pg_port {
        pg.plain_listen = addr;
      }
    }
    c
  };
  let mut st_cfg = base_cfg(&storage_dir.0, 1, 1, storage_admin, None);
  st_cfg.engine.shared.data_dir = Some(storage_dir.0.clone());
  let storage_uds = storage_dir.0.join("admin.sock");
  let _ = fs::remove_file(&storage_uds);
  st_cfg.admin_uds = Some(storage_uds.clone());
  st_cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  st_cfg.node.cluster_id = Some(1);
  st_cfg.node.peer_listen = Some(peer_base);
  st_cfg.node.shard_count = Some(2);
  st_cfg.node.init_shard_li = Some(vec![0, 1]);
  let (st_stop_tx, st_stop_rx) = mpmc::null_async();
  let st_handle = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(st_cfg, st_stop_rx))
    .expect("spawn storage");
  send_uds_init(&storage_uds, &st_handle);
  let _ = fs::remove_file(&storage_uds);
  wait_healthz(storage_admin, &st_handle);
  let (pg_addr, sql_admin) = (free_tcp_addr(), free_tcp_addr());
  let mut cfg = base_cfg(&sql_dir.0, 2, 2, sql_admin, Some(pg_addr));
  cfg.engine.shared.data_dir = None;
  cfg.admin_uds = None;
  cfg.node.enabled_role_li = vec![NodeRole::Sql];
  cfg.node.peer_listen = None;
  cfg.node.kv_peer_li = vec![peer_base];
  cfg.node.obj_peer_li = vec![obj_addr];
  let (stop_tx, stop_rx) = mpmc::null_async();
  let handle = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_topology_until_unpinned(cfg, stop_rx))
    .expect("spawn topology");
  wait_healthz(sql_admin, &handle);

  // With admin_uds == None, the seeded default catalog allows immediate PG connection and SQL query.
  Runtime::new().expect("client rt").block_on(Box::pin(async {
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
    .expect("pg client connect");
    let res = client.query("SELECT 42").await.expect("select 42");
    assert_eq!(
      (res.row_cnt(), res.row_li[0][0].as_deref()),
      (1, Some(b"42".as_slice()))
    );
    client.close().await;
  }));

  drop(stop_tx);
  assert!(handle.join().expect("join sql").is_ok());
  drop(st_stop_tx);
  assert!(st_handle.join().expect("join st").is_ok());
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
  let exp = format!(
    "{} listeners exceed the {} pid core field",
    PID_CORE_CNT + 1,
    PID_CORE_CNT
  );
  assert!(matches!(&cap_err, SrvError::Server(msg) if msg.as_str() == exp.as_str()));

  // Consecutive `run_topology_until_unpinned` failures on the same thread leave zero stale state.
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  for run_idx in 0..2_u32 {
    let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default cfg");
    cfg.engine.shared.node_id = Some(10 + run_idx);
    cfg.engine.shared.data_dir = None;
    cfg.engine.shared.worker_core_cnt = 2;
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
      matches!(&err, SrvError::Invalid(msg)
        if msg.as_str() == "role-sql requires either local role-kv/data_dir or remote kv_peer_li endpoints"),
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

  let lease = exec.block_on(Box::pin(async {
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
    let abort = AbortSource::new();
    let req = EngineLoginReq {
      engine_id: EngineId::PG,
      principal_name: "alice",
      database_name: "db",
      tenant_hint: Some("grace-host"),
      sni_host: None,
      is_tls: false,
      default_tenant: None,
    };
    let lookup = plane
      .resolve_auth(&req, None, &abort.token())
      .await
      .expect("resolve");
    plane
      .acquire_conn_lease(&lookup, None, &abort.token())
      .await
      .expect("acquire")
  }));

  let stop = Shutdown::new();
  {
    let _enter = exec.enter();
    spawn_lease_renew_task(Rc::clone(&host), "pg", &stop);
  }
  let step_idle = exec.poll_step(64).expect("poll idle");
  assert_eq!(step_idle.next_user_deadline_ns, None);
  assert_eq!((host.lease_cnt(), host.pending_grace_cnt()), (1, 0));

  driver.advance_clock(Duration::from_secs(30));
  plane.set_lease_clock_ms(Some(31_000));
  assert_eq!(
    exec.poll_step(64).expect("poll 30s").next_user_deadline_ns,
    None
  );
  assert_eq!(host.lease_cnt(), 1);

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

  let grace_deadline = exec
    .poll_step(64)
    .expect("poll grace armed")
    .next_user_deadline_ns
    .expect("real LeasePlaneHost must wake on enqueue and arm grace sweep timer");
  assert!(
    (31_200_000_000..=31_350_000_000).contains(&grace_deadline),
    "unexpected 250ms grace sweep timer deadline: {grace_deadline}"
  );
  assert_eq!((host.pending_grace_cnt(), host.lease_cnt()), (1, 1));

  driver.advance_clock(Duration::from_millis(250));
  plane.set_lease_clock_ms(Some(31_250));
  let step_drained = exec.poll_step(64).expect("poll drained");
  assert_eq!((host.pending_grace_cnt(), host.lease_cnt()), (0, 0));
  assert_eq!(step_drained.next_user_deadline_ns, None);

  stop.trigger();
  let _ = exec.poll_step(64).expect("poll stop");
}

#[cfg(feature = "role-sql")]
#[path = "rv9_app_test/pg_auth_grace.rs"]
mod pg_auth_grace;
