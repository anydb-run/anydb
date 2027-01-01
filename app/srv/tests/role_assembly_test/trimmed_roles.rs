//! Trimmed role assembly tests (`P02`/`P03`).

#[cfg(all(
  any(feature = "role-kv", feature = "role-s3"),
  any(feature = "dns", feature = "mail_send")
))]
#[test]
fn service_engine_hub_registers_s3_alongside_enabled_services() {
  use anydb_spi_type::EngineId;
  use anydb_srv::service::service_engine_hub;

  let hub = service_engine_hub();
  assert!(hub.is_registered(EngineId::S3));
  assert_eq!(
    hub.validate_resource_name(EngineId::S3, "valid-bucket"),
    Ok(())
  );
  assert!(!hub.is_registered(EngineId::PG));
}

#[cfg(all(
  feature = "role-sql",
  not(any(feature = "role-kv", feature = "role-s3"))
))]
#[test]
fn node_engine_hub_excludes_s3_and_rejects_s3_provisioning_without_kv_or_s3_roles() {
  use anydb_mock_kv::MemKvStore;
  use anydb_spi_tenant::{AuthSession, CapMask, TenantErr as SpiTenantErr, TriggerCtx};
  use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
  use anydb_srv::server::engine_hub::node_engine_hub;
  use anydb_tenant::{Error as TenantError, ResourceArgs, TenantPlane};
  use hio::MockRuntime;

  let hub = node_engine_hub();
  assert!(hub.is_registered(EngineId::PG));
  assert!(!hub.is_registered(EngineId::S3));
  assert_eq!(
    hub.credential_mode(EngineId::S3),
    Err(SpiTenantErr::EngineNotRegistered)
  );
  assert_eq!(
    hub.validate_resource_name(EngineId::S3, "trimmed-bucket"),
    Err(SpiTenantErr::EngineNotRegistered)
  );

  MockRuntime::new()
    .expect("mock runtime")
    .block_on(Box::pin(async {
      let plane = TenantPlane::new(MemKvStore::new()).expect("tenant plane");
      plane.bootstrap_root(EngineMask::ALL).await.expect("root");
      let tenant = plane
        .create_tenant(TenantId::ROOT, TenantId::ROOT, "sql-only", Some("sql-only"))
        .await
        .expect("create tenant");
      let caller = AuthSession {
        tenant_id: TenantId::new(tenant.tenant_id).expect("tenant id"),
        principal_id: PrincipalId::new(1).expect("principal id"),
        engine_id: EngineId::PG,
        cap_mask: CapMask::ALL,
        trigger_ctx: TriggerCtx::new(0),
        is_system: false,
      };
      plane
        .provision_resource(
          &hub,
          &ResourceArgs {
            caller: &caller,
            namespace: "pg",
            engine_id: EngineId::PG,
            name: "pg_db",
            config: b"",
            password: None,
          },
        )
        .await
        .expect("provision pg resource");
      assert_eq!(
        plane
          .provision_resource(
            &hub,
            &ResourceArgs {
              caller: &caller,
              namespace: "default",
              engine_id: EngineId::S3,
              name: "trimmed-bucket",
              config: b"{}",
              password: None,
            },
          )
          .await
          .map(|_| ()),
        Err(TenantError::Spi(SpiTenantErr::EngineNotRegistered))
      );
    }));
}

#[cfg(all(
  feature = "role-sql",
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus"
))]
mod pg_storage {
  use core::time::Duration;
  use std::{
    fs,
    io::ErrorKind,
    net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream, UdpSocket},
    panic::resume_unwind,
    path::Path,
    rc::Rc,
    thread::{Builder as ThreadBuilder, JoinHandle, sleep},
  };

  use anydb_cli::{
    cfg::SslMode,
    wire::{ClientCfg, PgClient},
  };
  use anydb_net::Shutdown;
  use anydb_pg_engine::{AnyDbConfig, EngineCtx, SharedEngineCfg};
  use anydb_spi_type::EngineId;
  use anydb_srv::{
    config::DaemonCfg,
    error::Result as SrvResult,
    role::{CompiledRoleMask, NodeRole, validate_node_roles},
    server::{
      kv_adapter::NodeKvBackend, node_kv::boot_node_kv, run_generic_topology_until_unpinned,
      run_topology_until_unpinned,
    },
  };
  use anydb_tenant::TenantPlane;
  use hio::Runtime;
  use hio_chan::mpmc;
  use hio_exec::cold_pin;

  use crate::{
    common::{
      base_cfg, free_addr as fallback_free_addr, http_roundtrip, send_uds_init, unique_dir,
    },
    port_window::{cursor_for, port_free},
  };

  fn alloc_port_block(width: u16) -> SocketAddr {
    let cursor = cursor_for(true);
    let (start, end) = cursor.window();
    let span = u32::from(end - start) + 1;
    for _ in 0..span / u32::from(width) {
      let base = cursor.next_port(width);
      if base <= end.saturating_sub(width - 1) && (0..width).all(|off| port_free(base + off)) {
        return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
      }
    }
    if width == 1 {
      return fallback_free_addr();
    }
    for _ in 0..32 {
      if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
        let base = u0.local_addr().expect("u0").port();
        drop(u0);
        if base > 0 && base < 65_000 && (0..width).all(|off| port_free(base + off)) {
          return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
        }
      }
    }
    panic!("failed to reserve {width} consecutive loopback ports");
  }

  fn free_addr() -> SocketAddr {
    alloc_port_block(1)
  }

  fn free_peer_block() -> SocketAddr {
    alloc_port_block(3)
  }

  fn peer_offset(base: SocketAddr, off: u16) -> SocketAddr {
    SocketAddr::new(base.ip(), base.port() + off)
  }

  fn wait_healthz(addr: SocketAddr, want_prefix: &str, tries: usize) -> bool {
    for _ in 0..tries {
      if let Ok(resp) = http_roundtrip(
        addr,
        &format!("GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"),
      ) && resp.starts_with(want_prefix)
      {
        return true;
      }
      sleep(Duration::from_millis(25));
    }
    false
  }

  fn wait_ready_or_exit(
    admin_addr: SocketAddr,
    tcp_li: &[SocketAddr],
    handle: &JoinHandle<SrvResult<()>>,
  ) -> bool {
    for _ in 0..1200 {
      if handle.is_finished() {
        return false;
      }
      if wait_healthz(admin_addr, "HTTP/1.1 200", 1)
        && tcp_li.iter().all(|addr| TcpStream::connect(*addr).is_ok())
      {
        return true;
      }
      sleep(Duration::from_millis(25));
    }
    false
  }

  fn assert_tcp_refused(addr_li: &[SocketAddr]) {
    for _ in 0..8 {
      for addr in addr_li {
        let err = TcpStream::connect(*addr).expect_err("disabled listener must not bind");
        assert_eq!(err.kind(), ErrorKind::ConnectionRefused);
      }
      sleep(Duration::from_millis(25));
    }
  }

  fn disable_pg(cfg: &mut DaemonCfg) {
    if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
      pg.enabled = false;
    }
  }

  fn pg_client_cfg(port: u16) -> ClientCfg {
    ClientCfg {
      host: String::from("127.0.0.1"),
      port,
      user: String::from("anydb"),
      password: String::from("secret"),
      database: Some(String::from("anydb")),
      org: None,
      keyspace: None,
      application_name: String::from("w28-trimmed-roles"),
      ssl: SslMode::Disable,
    }
  }

  async fn pg_exec(port: u16, sql_li: &[&str]) {
    let mut client = PgClient::connect(&pg_client_cfg(port))
      .await
      .expect("pg connect");
    for sql in sql_li {
      client.execute(sql).await.expect("pg execute");
    }
    client.close().await;
  }

  async fn pg_first_val(port: u16, sql: &str) -> Vec<u8> {
    let mut client = PgClient::connect(&pg_client_cfg(port))
      .await
      .expect("pg query connect");
    let rows = client.query(sql).await.expect("pg query");
    assert_eq!(rows.row_cnt(), 1, "expected one row for {sql}");
    let val = rows.row_li[0][0].clone().expect("non-null value");
    client.close().await;
    val
  }

  fn remote_cli_cfg(
    conf_dir: &Path,
    peer_base: SocketAddr,
    admin_addr: SocketAddr,
    node_id: u32,
  ) -> DaemonCfg {
    let mut cfg = base_cfg();
    cfg.conf_dir = conf_dir.to_path_buf();
    cfg.engine.shared.data_dir = None;
    cfg.engine.shared.worker_core_cnt = 1;
    cfg.engine.shared.node_id = Some(node_id);
    cfg.admin_listen = admin_addr;
    cfg.admin_uds = None;
    cfg.node.enabled_role_li = vec![NodeRole::Sql];
    cfg.node.kv_peer_li = vec![peer_base];
    cfg.node.obj_peer_li = vec![peer_offset(peer_base, 1)];
    cfg.node.consensus_peer_li = vec![(1, peer_offset(peer_base, 2))];
    cfg.node.s3_enabled = false;
    cfg.node.dns_enabled = Some(false);
    cfg.node.mail_enabled = Some(false);
    if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
      pg.enabled = true;
    }
    cfg
  }

  fn query_only_cfg(
    conf_dir: &Path,
    pg_addr: SocketAddr,
    admin_addr: SocketAddr,
    peer_base: SocketAddr,
  ) -> DaemonCfg {
    let mut cfg = remote_cli_cfg(conf_dir, peer_base, admin_addr, 10);
    cfg.node.s3_listen = Some(free_addr());
    if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
      pg.plain_listen = pg_addr;
    }
    cfg
  }

  async fn seed_remote_default_pg(engine: &EngineCtx<NodeKvBackend, TenantPlane<NodeKvBackend>>) {
    use anydb_base::TimeoutCeiling;
    use anydb_pg_proto::ServerSecret;

    let (_org, _db, mut role) = engine
      .seed("default", "anydb", "anydb", TimeoutCeiling::default())
      .await
      .expect("seed default org/db/role");
    role.scram_verifier = Some(
      ServerSecret::from_password(b"secret", b"anydb-salt", 4096)
        .expect("scram verifier")
        .encode()
        .into_bytes(),
    );
    engine.alter_role(&role).await.expect("set scram password");
  }

  // Libtest defaults to a 2 MiB main-thread stack; run heavy engine/client setup on 8 MiB.
  fn run_with_8m_stack<F>(name: &str, f: F)
  where
    F: FnOnce() + Send + 'static,
  {
    let handle = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .name(name.to_owned())
      .spawn(f)
      .expect("spawn 8 MiB test thread");
    if let Err(payload) = handle.join() {
      resume_unwind(payload);
    }
  }

  #[test]
  fn query_only_sql_node_serves_remote_write_read_restart_and_binds_zero_disabled_ports() {
    run_with_8m_stack("w28_query_only_test", || {
      let dir = unique_dir("trim_query_storage");
      let sock_path = dir.join("admin.sock");
      let _ = fs::remove_file(&sock_path);
      let peer_base = free_peer_block();
      let admin_addr = free_addr();
      let mut cfg = base_cfg();
      cfg.conf_dir = dir.clone();
      cfg.admin_listen = admin_addr;
      cfg.admin_uds = Some(sock_path.clone());
      cfg.engine.shared.data_dir = Some(dir.clone());
      cfg.engine.shared.worker_core_cnt = 1;
      cfg.engine.shared.node_id = Some(1);
      cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
      cfg.node.peer_listen = Some(peer_base);
      cfg.node.cluster_id = Some(1);
      cfg.node.shard_count = Some(1);
      cfg.node.init_shard_li = Some(vec![0]);
      cfg.node.s3_enabled = false;
      cfg.node.dns_enabled = Some(false);
      cfg.node.mail_enabled = Some(false);
      disable_pg(&mut cfg);
      let (stop_tx, stop_rx) = mpmc::null_async();
      let handle = ThreadBuilder::new()
        .stack_size(8 * 1024 * 1024)
        .name(String::from("w28_query_storage"))
        .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))
        .expect("spawn backing storage");
      assert!(
        wait_healthz(admin_addr, "HTTP/1.1 503", 240),
        "backing storage must reject before admin UDS init"
      );
      send_uds_init(&sock_path);
      let _ = fs::remove_file(&sock_path);
      let ready = wait_ready_or_exit(admin_addr, &[], &handle);
      if !ready && handle.is_finished() {
        let early = handle.join().expect("backing storage join");
        panic!("backing storage exited before readiness: {early:?}");
      }
      assert!(
        ready,
        "backing storage must become ready after admin UDS init"
      );
      let seed_dir = unique_dir("trim_query_seed");
      {
        let cli_cfg = remote_cli_cfg(&seed_dir, peer_base, free_addr(), 99);
        let roles =
          validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("seed roles");
        Runtime::new()
          .expect("rt seed")
          .block_on(cold_pin(|| async {
            let stop = Shutdown::new();
            let (kv_opt, hs) = boot_node_kv(&cli_cfg, roles, 99, 0, None, &stop)
              .await
              .expect("remote kv for seeding");
            let kv = kv_opt.expect("remote kv backend");
            let plane = Rc::new(TenantPlane::new(kv.clone()).expect("tenant plane"));
            let engine = Rc::new(
              EngineCtx::from_backend_with_plane(
                kv,
                plane,
                &AnyDbConfig {
                  shared: SharedEngineCfg {
                    node_id: Some(99),
                    ..SharedEngineCfg::default()
                  },
                  ..AnyDbConfig::default()
                },
              )
              .expect("engine ctx"),
            );
            cold_pin(|| seed_remote_default_pg(&engine)).await;
            stop.trigger();
            for h in hs {
              let _ = h.await;
            }
          }));
      }
      let _ = fs::remove_dir_all(&seed_dir);
      let qdir = unique_dir("trim_query_conf");
      let pg_addr = free_addr();
      let q_admin = free_addr();
      let q_cfg = query_only_cfg(&qdir, pg_addr, q_admin, peer_base);
      let s3_unused = q_cfg.node.s3_listen.expect("unused s3 listener address");
      let (q_stop, q_rx) = mpmc::null_async();
      let q_handle = ThreadBuilder::new()
        .stack_size(8 * 1024 * 1024)
        .name(String::from("w28_query_only_1"))
        .spawn(move || run_topology_until_unpinned(q_cfg, q_rx))
        .expect("spawn query-only SQL node");
      let ready = wait_ready_or_exit(q_admin, &[], &q_handle);
      if q_handle.is_finished() {
        let early = q_handle.join().expect("query-only join");
        panic!("query-only SQL node exited before readiness: {early:?}");
      }
      assert!(ready, "query-only SQL node must become ready");
      assert!(
        !qdir.join("obj-core-0").exists() && !qdir.join("cache-core-0").exists(),
        "query-only SQL node must open zero local disk stores"
      );
      assert_tcp_refused(&[s3_unused]);
      let rt = Runtime::new().expect("rt sql");
      rt.block_on(cold_pin(|| async {
        pg_exec(
          pg_addr.port(),
          &[
            "CREATE TABLE trimmed_items (id INT PRIMARY KEY, val TEXT)",
            "INSERT INTO trimmed_items VALUES (1, 'persisted')",
          ],
        )
        .await;
        assert_eq!(
          pg_first_val(pg_addr.port(), "SELECT val FROM trimmed_items ORDER BY id").await,
          b"persisted".to_vec()
        );
      }));
      drop(q_stop);
      q_handle
        .join()
        .expect("query-only join")
        .expect("clean query-only shutdown");
      let pg_addr2 = free_addr();
      let q_admin2 = free_addr();
      let q_cfg2 = query_only_cfg(&qdir, pg_addr2, q_admin2, peer_base);
      let s3_unused2 = q_cfg2.node.s3_listen.expect("unused s3 listener address");
      let (q_stop2, q_rx2) = mpmc::null_async();
      let q_handle2 = ThreadBuilder::new()
        .stack_size(8 * 1024 * 1024)
        .name(String::from("w28_query_only_2"))
        .spawn(move || run_topology_until_unpinned(q_cfg2, q_rx2))
        .expect("spawn restarted query-only SQL node");
      let ready2 = wait_ready_or_exit(q_admin2, &[], &q_handle2);
      if q_handle2.is_finished() {
        let early = q_handle2.join().expect("restarted query-only join");
        panic!("restarted query-only SQL node exited before readiness: {early:?}");
      }
      assert!(ready2, "restarted query-only SQL node must become ready");
      assert!(
        !qdir.join("obj-core-0").exists() && !qdir.join("cache-core-0").exists(),
        "restarted query-only SQL node must open zero local disk stores"
      );
      assert_tcp_refused(&[s3_unused2]);
      rt.block_on(cold_pin(|| async {
        assert_eq!(
          pg_first_val(pg_addr2.port(), "SELECT val FROM trimmed_items ORDER BY id").await,
          b"persisted".to_vec()
        );
      }));
      drop(q_stop2);
      q_handle2
        .join()
        .expect("restarted query-only join")
        .expect("clean restarted query-only shutdown");
      drop(stop_tx);
      handle
        .join()
        .expect("backing storage join")
        .expect("clean backing storage shutdown");
      let _ = fs::remove_file(&sock_path);
      let _ = fs::remove_dir_all(&dir);
      let _ = fs::remove_dir_all(&qdir);
    });
  }

  #[cfg(all(feature = "role-s3", feature = "role-compact"))]
  mod colocated {
    use std::{fs, net::SocketAddr, path::Path, rc::Rc, thread::Builder as ThreadBuilder};

    use anydb_net::Shutdown;
    use anydb_pg_engine::{AnyDbConfig, EngineCtx, SharedEngineCfg};
    use anydb_s3_gateway::{CAP_S3_READ, CAP_S3_WRITE, provision_s3_credential};
    use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx};
    use anydb_spi_type::{EngineId, PrincipalId, TenantId};
    use anydb_srv::{
      config::{build_cfg_from_dir_with_mask, configure_cmd},
      role::{CompiledRoleMask, validate_node_roles},
      server::{node_kv::boot_node_kv, run_topology_until_unpinned},
    };
    use anydb_tenant::TenantPlane;
    use clap_args::clap::Command;
    use hio::Runtime;
    use hio_chan::mpmc;
    use hio_exec::cold_pin;

    use super::{
      assert_tcp_refused, free_addr, free_peer_block, pg_exec, pg_first_val, remote_cli_cfg,
      run_with_8m_stack, seed_remote_default_pg, wait_healthz, wait_ready_or_exit,
    };
    use crate::common::{send_uds_init, unique_dir};
    fn write_nt(dir: &Path, name: &str, body: &str) {
      fs::write(dir.join(name), body).expect("write .nt fixture");
    }

    struct ColocatedConf<'a> {
      dir: &'a Path,
      data_dir: &'a Path,
      admin_uds: Option<&'a Path>,
      admin_addr: SocketAddr,
      peer_base: SocketAddr,
      pg_addr: SocketAddr,
      s3_addr: SocketAddr,
    }

    fn write_colocated_conf(conf: ColocatedConf<'_>) {
      let ColocatedConf {
        dir,
        data_dir,
        admin_uds,
        admin_addr,
        peer_base,
        pg_addr,
        s3_addr,
      } = conf;
      let mut node_nt = format!(
        "node_id: 1\nworker_core_cnt: 1\ndata_dir: {}\nadmin_listen: {admin_addr}\npeer_listen: {peer_base}\nconsensus:\n  cluster_id: 1\n  shard_count: 1\n  init_shard_li:\n    - 0\n",
        data_dir.display()
      );
      if let Some(sock) = admin_uds {
        node_nt.push_str(&format!("admin_uds: {}\n", sock.display()));
      }
      write_nt(dir, "node.nt", &node_nt);
      write_nt(dir, "obj.nt", "enabled: true\n");
      write_nt(dir, "pg.nt", &format!("plain_listen: {pg_addr}\n"));
      write_nt(
        dir,
        "s3.nt",
        &format!("listen: {s3_addr}\nvirtual_host_domain_li:\n  - s3.local.test\n"),
      );
      write_nt(
        dir,
        "compact.nt",
        &format!(
          "work_dir: {}\npoll_ms: 250\nheartbeat_ms: 1000\nlease_timeout_ms: 5000\ngc_grace_ms: 30000\nmax_job_cnt: 4\nbottommost_level: 5\n",
          dir.join("compact-work").display()
        ),
      );
      #[cfg(feature = "role-cron")]
      write_nt(dir, "cron.nt", "tick_ms: 500\nmax_concurrent: 16\n");
    }

    fn seed_remote_pg_and_s3(conf_dir: &Path, peer_base: SocketAddr) -> (String, Vec<u8>) {
      let cli_cfg = remote_cli_cfg(conf_dir, peer_base, free_addr(), 99);
      let roles =
        validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("seed roles");
      Runtime::new()
        .expect("rt seed")
        .block_on(cold_pin(|| async {
          let stop = Shutdown::new();
          let (kv_opt, hs) = boot_node_kv(&cli_cfg, roles, 99, 0, None, &stop)
            .await
            .expect("remote kv for seeding");
          let kv = kv_opt.expect("remote kv backend");
          let plane = Rc::new(TenantPlane::new(kv.clone()).expect("tenant plane"));
          let engine = Rc::new(
            EngineCtx::from_backend_with_plane(
              kv,
              Rc::clone(&plane),
              &AnyDbConfig {
                shared: SharedEngineCfg {
                  node_id: Some(99),
                  ..SharedEngineCfg::default()
                },
                ..AnyDbConfig::default()
              },
            )
            .expect("engine ctx"),
          );
          cold_pin(|| seed_remote_default_pg(&engine)).await;
          let meta = plane
            .create_tenant(TenantId::ROOT, TenantId::ROOT, "w28", Some("w28"))
            .await
            .expect("create s3 tenant");
          let tid = TenantId::new(meta.tenant_id).expect("tenant id");
          let admin = AuthSession {
            tenant_id: tid,
            principal_id: PrincipalId::new(1).expect("principal id"),
            engine_id: EngineId::S3,
            cap_mask: CapMask::ALL,
            trigger_ctx: TriggerCtx::new(0),
            is_system: false,
          };
          let principal = plane
            .create_principal(
              &admin,
              "w28-rw",
              CapMask::from_raw(CAP_S3_READ | CAP_S3_WRITE),
            )
            .await
            .expect("s3 principal");
          let secret: &[u8] = b"w28-s3-secret";
          let (ak, _) = provision_s3_credential(&*plane, &admin, principal.principal_id, secret)
            .await
            .expect("s3 credential");
          stop.trigger();
          for h in hs {
            let _ = h.await;
          }
          (ak, secret.to_vec())
        }))
    }

    #[test]
    fn colocated_multi_file_all_roles_boot_gates_read_write_and_reopens() {
      run_with_8m_stack("w28_colocated_test", || {
        use crate::s3_gateway::s3_sigv4_call;

        let dir = unique_dir("trim_colocated");
        let data_dir = dir.join("data");
        fs::create_dir_all(&data_dir).expect("create colocated data dir");
        let sock_path = dir.join("admin.sock");
        let _ = fs::remove_file(&sock_path);
        let peer_base = free_peer_block();
        let (admin_addr, pg_addr, s3_addr) = (free_addr(), free_addr(), free_addr());
        write_colocated_conf(ColocatedConf {
          dir: &dir,
          data_dir: &data_dir,
          admin_uds: Some(&sock_path),
          admin_addr,
          peer_base,
          pg_addr,
          s3_addr,
        });
        let matches = configure_cmd(Command::new("anydbd"))
          .try_get_matches_from(["anydbd"])
          .expect("default matches");
        let cfg = build_cfg_from_dir_with_mask(&matches, &dir, CompiledRoleMask::current())
          .expect("build colocated multi-file daemon cfg");
        assert_eq!(cfg.admin_uds.as_deref(), Some(sock_path.as_path()));
        let (stop_tx, stop_rx) = mpmc::null_async();
        let handle = ThreadBuilder::new()
          .stack_size(8 * 1024 * 1024)
          .name(String::from("w28_colocated"))
          .spawn(move || run_topology_until_unpinned(cfg, stop_rx))
          .expect("spawn colocated node");
        assert!(
          wait_healthz(admin_addr, "HTTP/1.1 503", 240),
          "colocated node must reject before admin UDS init"
        );
        assert_tcp_refused(&[pg_addr, s3_addr]);
        send_uds_init(&sock_path);
        let ready = wait_ready_or_exit(admin_addr, &[pg_addr, s3_addr], &handle);
        if handle.is_finished() {
          let early = handle.join().expect("colocated join");
          panic!("colocated node exited before readiness: {early:?}");
        }
        assert!(ready, "colocated node did not become ready after UDS init");
        let (ak, sk) = seed_remote_pg_and_s3(&dir, peer_base);
        let rt = Runtime::new().expect("rt sql");
        rt.block_on(cold_pin(|| async {
          pg_exec(
            pg_addr.port(),
            &[
              "CREATE TABLE colocated_items (id INT PRIMARY KEY, val TEXT)",
              "INSERT INTO colocated_items VALUES (1, 'colocated')",
            ],
          )
          .await;
          assert_eq!(
            pg_first_val(
              pg_addr.port(),
              "SELECT val FROM colocated_items ORDER BY id"
            )
            .await,
            b"colocated".to_vec()
          );
        }));
        assert_eq!(
          s3_sigv4_call(s3_addr, "PUT", "/colocated-bucket", &ak, &sk, b"").0,
          200
        );
        assert_eq!(
          s3_sigv4_call(
            s3_addr,
            "PUT",
            "/colocated-bucket/obj.txt",
            &ak,
            &sk,
            b"colocated-object"
          )
          .0,
          200
        );
        assert_eq!(
          s3_sigv4_call(s3_addr, "GET", "/colocated-bucket/obj.txt", &ak, &sk, b""),
          (200, String::from("colocated-object"))
        );
        drop(stop_tx);
        handle
          .join()
          .expect("colocated join")
          .expect("clean colocated shutdown");
        let _ = fs::remove_file(&sock_path);
        let (admin_addr2, pg_addr2, s3_addr2) = (free_addr(), free_addr(), free_addr());
        write_colocated_conf(ColocatedConf {
          dir: &dir,
          data_dir: &data_dir,
          admin_uds: None,
          admin_addr: admin_addr2,
          peer_base: free_peer_block(),
          pg_addr: pg_addr2,
          s3_addr: s3_addr2,
        });
        let cfg2 = build_cfg_from_dir_with_mask(&matches, &dir, CompiledRoleMask::current())
          .expect("build colocated reopen daemon cfg");
        assert!(cfg2.admin_uds.is_none());
        let (stop_tx2, stop_rx2) = mpmc::null_async();
        let handle2 = ThreadBuilder::new()
          .stack_size(8 * 1024 * 1024)
          .name(String::from("w28_colocated_reopen"))
          .spawn(move || run_topology_until_unpinned(cfg2, stop_rx2))
          .expect("spawn reopened colocated node");
        let ready2 = wait_ready_or_exit(admin_addr2, &[pg_addr2, s3_addr2], &handle2);
        if handle2.is_finished() {
          let early = handle2.join().expect("reopened colocated join");
          panic!("reopened colocated node exited before readiness: {early:?}");
        }
        assert!(ready2, "reopened colocated node did not become ready");
        rt.block_on(cold_pin(|| async {
          assert_eq!(
            pg_first_val(
              pg_addr2.port(),
              "SELECT val FROM colocated_items ORDER BY id"
            )
            .await,
            b"colocated".to_vec()
          );
        }));
        assert_eq!(
          s3_sigv4_call(s3_addr2, "GET", "/colocated-bucket/obj.txt", &ak, &sk, b""),
          (200, String::from("colocated-object"))
        );
        drop(stop_tx2);
        handle2
          .join()
          .expect("reopened colocated join")
          .expect("clean reopened colocated shutdown");
        let _ = fs::remove_file(&sock_path);
        let _ = fs::remove_dir_all(&dir);
      });
    }
  }
}
