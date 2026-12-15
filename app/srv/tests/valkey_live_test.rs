//! Valkey daemon wiring: TLS gating, `6379` defaults and quota validation.
//!
//! The live end-to-end path needs a real PD/TiKV cluster, so the suite verifies
//! every check that runs before the first gRPC connection is opened and refuses
//! a listener that would otherwise leak a runtime or a background task.

use anydb_base::EngineKind;
use anydb_net::TlsMode;
use anydb_srv::config::{self, FileCfg, ValkeyFileCfg};
use clap_args::clap::{ArgMatches, Command, Error as ClapError};

/// Parses the daemon grammar with the requested extra arguments.
fn matches(extra: &[&str]) -> Result<ArgMatches, ClapError> {
  let mut arg_li = vec![
    "anydbd",
    "--pg-enabled",
    "false",
    "--mariadb-enabled",
    "false",
    "--oracle-enabled",
    "false",
    "--valkey-enabled",
    "true",
    "--admin-listen",
    "127.0.0.1:0",
    "--worker-core-cnt",
    "1",
  ];
  arg_li.extend_from_slice(extra);
  config::configure_cmd(Command::new("anydbd")).try_get_matches_from(arg_li)
}

#[test]
fn tls_require_without_material_is_rejected_before_start() {
  let matches = matches(&["--tls-mode", "require"]).expect("daemon grammar");
  let err = config::build_cfg(&matches, FileCfg::default())
    .expect_err("TLS require without certificate material must be refused");
  assert!(err.to_string().contains("tls_cert"), "{err}");
}

#[test]
fn valkey_defaults_bind_6379_and_the_store_quota() {
  let matches = matches(&[]).expect("daemon grammar");
  let cfg = config::build_cfg(&matches, FileCfg::default()).expect("daemon configuration");
  let listener = cfg
    .engine_cfg(EngineKind::Valkey)
    .expect("the valkey listener is enabled");
  assert_eq!(listener.plain_listen.port(), 6379);
  assert_eq!(EngineKind::Valkey.default_port(), 6379);
  assert_eq!(cfg.valkey.inline_value_max_byte, 1_024);
  assert_eq!(cfg.valkey.gc_batch_size, 256);
  assert_eq!(cfg.engine.tls_mode, TlsMode::Disabled);
}

#[test]
fn zero_gc_batch_is_rejected() {
  let matches = matches(&[]).expect("daemon grammar");
  let file = FileCfg {
    valkey: Some(ValkeyFileCfg {
      gc_batch_size: Some(0),
      ..ValkeyFileCfg::default()
    }),
    ..FileCfg::default()
  };
  let err = config::build_cfg(&matches, file)
    .expect_err("a zero GC batch must never resolve a daemon configuration");
  assert!(err.to_string().contains("gc_batch_size"), "{err}");
}

#[test]
fn zero_inline_bound_is_rejected() {
  let matches = matches(&[]).expect("daemon grammar");
  let file = FileCfg {
    valkey: Some(ValkeyFileCfg {
      inline_value_max_byte: Some(0),
      ..ValkeyFileCfg::default()
    }),
    ..FileCfg::default()
  };
  let err = config::build_cfg(&matches, file)
    .expect_err("a zero inline bound must never resolve a daemon configuration");
  assert!(err.to_string().contains("inline_value_max_byte"), "{err}");
}

/// Billing-ring assembly of the daemon Valkey listener.
#[cfg(all(feature = "valkey", feature = "pg"))]
mod billing {
  use std::{
    rc::Rc,
    time::{Duration, Instant},
  };

  use anydb_base::{
    AuthCredential, EngineKind, KeyspaceId, RoleId, RoleScope, TenantId, TimeoutCeiling, Tso,
  };
  use anydb_engine_spi::{HandshakeOutcome, ProtocolServerSpi, RunOutcome};
  use anydb_kv::KeyspaceCodec;
  use anydb_kv_mock::{MockCluster, MockTiKvClient};
  use anydb_net::{ListenerCfg, NetListener, Shutdown};
  use anydb_srv::{
    admin::{MetricsSnapshot, route_with_usage},
    config,
    server::{ModuleScope, usage::open_module_usage_ring, valkey_server},
  };
  use anydb_tenant::{
    EnabledEngineSet, EngineAllocation, TenantMeta, TenantRole, TenantSnapshot, TiKvTenantStore,
  };
  use anydb_usage::channel_pair;
  use anydb_valkey_server::{ActiveSessionTable, ValkeyAuth, ValkeyAuthPlane, ValkeyBackend};
  use hio::{
    Runtime,
    buf::{AsyncWriteRent, WriteRentExt},
    current_net_core, join,
    sync::AbortSource,
    tcp::TcpStream,
    time::sleep,
  };

  /// Builds one auth plane with a loginable deployment default tenant.
  fn seeded_auth(
    cluster: &MockCluster,
    keyspace_id: KeyspaceId,
  ) -> Rc<ValkeyAuthPlane<MockTiKvClient>> {
    let store = TiKvTenantStore::new(MockTiKvClient::new(
      cluster.clone(),
      KeyspaceCodec::new(keyspace_id, "valkey"),
    ));
    let auth = ValkeyAuth::with_tikv_node(8, store, 1, 0)
      .expect("valkey auth plane")
      .with_default_tenant("anydb");
    let tenant_id = TenantId::new(1);
    let mut enabled = EnabledEngineSet::NONE;
    enabled.insert(EngineKind::Valkey);
    auth
      .install_snapshot(TenantSnapshot {
        meta: TenantMeta {
          tenant_id,
          name: "anydb".into(),
          timeout_ceiling: TimeoutCeiling::default(),
          max_conn: 0,
          require_tls: false,
          enabled_engine_set: enabled,
        },
        commit_ts: Tso::ZERO,
        allocation_li: vec![EngineAllocation::new(tenant_id, EngineKind::Valkey, 1, 0)],
        role_li: vec![TenantRole {
          user_id: None,
          tenant_id,
          engine: EngineKind::Valkey,
          role_id: RoleId::new(1),
          pg_oid: 10,
          name: "default".into(),
          scope: RoleScope::TenantAdmin,
          allowed_db_id: None,
          can_create_db: false,
          can_create_role: false,
          can_replicate: false,
          credential: AuthCredential::None,
          bypass_rls: false,
          can_login: true,
          timeout_ceiling: TimeoutCeiling::default(),
          conn_limit: -1,
          valid_until_us: None,
        }],
        acl_li: Vec::new(),
        binding_li: Vec::new(),
      })
      .expect("tenant snapshot");
    Rc::new(auth)
  }

  #[test]
  fn assembled_listener_reports_a_billing_slice() {
    let cluster = MockCluster::new();
    let raw_id = cluster.add_keyspace("valkey").id.unwrap_or(1).max(1);
    let keyspace_id = KeyspaceId::new(raw_id.min(0x00FF_FFFF)).expect("keyspace id");
    let auth = seeded_auth(&cluster, keyspace_id);
    let backend = Rc::new(ValkeyBackend::from_parts_with_pd(
      MockTiKvClient::new(cluster.clone(), KeyspaceCodec::new(keyspace_id, "valkey")),
      keyspace_id,
      "valkey",
      1_024,
      cluster.clone(),
    ));
    let (usage, receiver) = channel_pair(8);
    let mut collector = receiver.into_collector(1, 0);
    let control = MockTiKvClient::new(cluster.clone(), KeyspaceCodec::new(keyspace_id, "valkey"));
    let server = valkey_server(
      auth,
      backend,
      control,
      Rc::new(ActiveSessionTable::new()),
      usage,
      1,
    );
    let runtime = Runtime::new().expect("hio runtime");
    runtime.block_on(async move {
      let listener =
        NetListener::bind_tcp(current_net_core(), "127.0.0.1:0", ListenerCfg::default())
          .expect("bind listener");
      let addr = listener.tcp_addr().expect("listener address");
      let (client, raw) = join(
        TcpStream::connect(current_net_core(), addr),
        listener.accept_raw(),
      )
      .await;
      let mut client = client.expect("dial listener");
      let raw = raw.expect("accept transport");
      let abort = AbortSource::new();
      let conn = match server
        .handshake(raw, abort.token())
        .await
        .expect("valkey handshake")
      {
        HandshakeOutcome::Conn(conn) => conn,
        HandshakeOutcome::Cancel => panic!("the listener accepted a cancel frame"),
      };
      let (write, _) = client.write_all(b"PING\r\n".to_vec()).await;
      write.expect("write ping");
      client.flush().await.expect("flush ping");
      drop(client);
      let outcome = server.run_active(conn, abort.token(), Duration::ZERO).await;
      assert!(
        matches!(outcome, RunOutcome::Idle(_)),
        "a clean session must park after one command"
      );
      assert_eq!(
        collector.drain(),
        1,
        "the assembled server must hand one billing slice to its usage ring"
      );
    });
  }

  /// The standalone topology installs its billing ring on the module scope, so
  /// the admin endpoint mounted with that rollup observes real Valkey metering.
  #[test]
  fn standalone_admin_renders_valkey_usage() {
    let matches = super::matches(&[]).expect("daemon grammar");
    let cfg =
      config::build_cfg(&matches, config::FileCfg::default()).expect("daemon configuration");
    let cluster = MockCluster::new();
    let raw_id = cluster.add_keyspace("valkey").id.unwrap_or(1).max(1);
    let keyspace_id = KeyspaceId::new(raw_id.min(0x00FF_FFFF)).expect("keyspace id");
    let auth = seeded_auth(&cluster, keyspace_id);
    let backend = Rc::new(ValkeyBackend::from_parts_with_pd(
      MockTiKvClient::new(cluster.clone(), KeyspaceCodec::new(keyspace_id, "valkey")),
      keyspace_id,
      "valkey",
      1_024,
      cluster.clone(),
    ));
    let runtime = Runtime::new().expect("hio runtime");
    runtime.block_on(async move {
      let stop = Shutdown::new();
      let scope = ModuleScope::new();
      let (usage, rollup) = open_module_usage_ring(&cfg, &scope, &stop);
      let control = MockTiKvClient::new(cluster.clone(), KeyspaceCodec::new(keyspace_id, "valkey"));
      let server = valkey_server(
        auth,
        backend,
        control,
        Rc::new(ActiveSessionTable::new()),
        usage,
        1,
      );
      let listener =
        NetListener::bind_tcp(current_net_core(), "127.0.0.1:0", ListenerCfg::default())
          .expect("bind listener");
      let addr = listener.tcp_addr().expect("listener address");
      let (client, raw) = join(
        TcpStream::connect(current_net_core(), addr),
        listener.accept_raw(),
      )
      .await;
      let mut client = client.expect("dial listener");
      let raw = raw.expect("accept transport");
      let abort = AbortSource::new();
      let conn = match server
        .handshake(raw, abort.token())
        .await
        .expect("valkey handshake")
      {
        HandshakeOutcome::Conn(conn) => conn,
        HandshakeOutcome::Cancel => panic!("the listener accepted a cancel frame"),
      };
      let (write, _) = client.write_all(b"PING\r\n".to_vec()).await;
      write.expect("write ping");
      client.flush().await.expect("flush ping");
      drop(client);
      let outcome = server.run_active(conn, abort.token(), Duration::ZERO).await;
      assert!(
        matches!(outcome, RunOutcome::Idle(_)),
        "a clean session must park after one command"
      );
      // The forwarding task drains the ring asynchronously, so poll the live
      // rollup the admin endpoint would render.
      let deadline = Instant::now() + Duration::from_secs(2);
      while !rollup
        .borrow()
        .render_prometheus()
        .contains("engine=\"valkey\"")
      {
        assert!(
          Instant::now() < deadline,
          "the standalone admin endpoint never observed Valkey usage"
        );
        sleep(Duration::from_millis(1)).await;
      }
      let metrics = route_with_usage(
        "/metrics",
        &MetricsSnapshot::default(),
        true,
        Some(&rollup.borrow()),
      );
      assert_eq!(metrics.status, 200);
      assert!(
        metrics.body.contains("engine=\"valkey\""),
        "standalone /metrics must expose Valkey metering: {}",
        metrics.body
      );
      stop.trigger();
    });
  }
}
