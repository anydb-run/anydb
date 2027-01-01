//! Configuration, fail-closed, hot-reload guard, and mixed mTLS transport tests for `anydb_compact`.

use core::{cell::Cell, time::Duration};
#[cfg(feature = "quic-mtls")]
use std::net::UdpSocket;
#[cfg(feature = "quic-mtls")]
use std::rc::Rc;
use std::{
  env,
  error::Error,
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_compact::{
  CompactCfg, ConfigErr, TopoRefreshCfg, WorkerErr, connect_and_probe_obj, connect_bulk_endpoints,
  load_conf_dir, parse_conf_pair, spawn_topo_refresh_task,
};
use anydb_mock_obj::MemObjStore;
#[cfg(feature = "quic-mtls")]
use anydb_obj_server::ObjRpcHandler;
use anydb_obj_server::ObjRpcServer;
#[cfg(feature = "quic-mtls")]
use anydb_runtime_meta::ResolvedPeerMtlsCfg;
use anydb_spi_obj::{ListPageReq, ObjStore};
#[cfg(feature = "quic-mtls")]
use anydb_spi_obj::{ObjKey, PutCond};
use anydb_spi_type::{
  NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet, PlaneMask as SpiPlaneMask,
};
use hio::{
  PlatDriver, Runtime, current_driver, current_net_core,
  proc::{ProcSpawnDriver, SpawnOpt, StdioMode},
  spawn_local,
  time::sleep,
  watch::{ProcExitStatus, wait_proc_exit},
};
#[cfg(feature = "quic-mtls")]
use hio_quic::{EndpointCfg, QuicEndpointSet, ServerCfg};
#[cfg(feature = "quic-mtls")]
use hio_quic_plain::PlainEndpointSet;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
#[cfg(feature = "quic-mtls")]
use hio_rpc::{NetClass, PeerRpcSetServer};

type TestResult = Result<(), Box<dyn Error>>;

const COMPACT_NT: &str = "\
enabled: true
work_dir: /tmp/anydb-compact-mtls-staging
poll_ms: 100
heartbeat_ms: 500
lease_timeout_ms: 1500
gc_grace_ms: 60000
max_job_cnt: 2
bottommost_level: 6
";

thread_local! {
  static SEQ: Cell<u64> = const { Cell::new(1) };
}

fn temp_dir(tag: &str) -> Result<PathBuf, Box<dyn Error>> {
  let n = SEQ.with(|c| {
    let v = c.get();
    c.set(v + 1);
    v
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-compact-mtls-{tag}-{}-{n}-{nonce}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

#[cfg(feature = "quic-mtls")]
fn fixture_cert_path(rel: &str) -> PathBuf {
  PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(rel)
}

#[cfg(feature = "quic-mtls")]
fn free_consecutive_udp_pair() -> Result<(SocketAddr, SocketAddr), Box<dyn Error>> {
  for _ in 0..48 {
    let u0 = UdpSocket::bind("127.0.0.1:0")?;
    let base = u0.local_addr()?.port();
    if base < 65_000
      && let Ok(u1) = UdpSocket::bind(("127.0.0.1", base + 1))
    {
      drop((u0, u1));
      return Ok((
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base + 1),
      ));
    }
  }
  Err("failed to allocate consecutive UDP pair".into())
}

fn plain_server_ep(route: u8) -> Result<PlainEndpoint<PlatDriver>, Box<dyn Error>> {
  Ok(PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    PlainCfg::new(DcidRoute::new(0, route)).with_mode(PlainMode::Crc32c),
  )?)
}

fn bulk_ep(
  addr: SocketAddr,
  net_class: SpiNetClass,
  nic: u8,
) -> Result<NodeEndpoint, Box<dyn Error>> {
  Ok(NodeEndpoint::new(
    addr,
    net_class,
    SpiPlaneMask::BULK,
    nic,
    100,
  )?)
}

#[test]
fn peer_mtls_config_triplet_validation_and_feature_gate() -> TestResult {
  let base_node = "\
node_id: compact-mtls-cfg
peer_listen: 127.0.0.1:19101
consensus:
  seed_li:
    - 127.0.0.1:19001
";
  let no_tls = parse_conf_pair(Path::new("/etc/anydb"), base_node, COMPACT_NT)?;
  assert_eq!(no_tls.peer_mtls, None);

  let partial_tls = format!(
    "{base_node}tls:\n  peer_ca_cert: /etc/anydb/ca.pem\n  peer_cert: /etc/anydb/cert.pem\n"
  );
  assert!(matches!(
    parse_conf_pair(Path::new("/etc/anydb"), &partial_tls, COMPACT_NT),
    Err(ConfigErr::Invalid(_))
  ));

  let blank_tls = format!(
    "{base_node}tls:\n  peer_ca_cert: /etc/anydb/ca.pem\n  peer_cert: /etc/anydb/cert.pem\n  peer_key:\n    >\n    >\n"
  );
  assert!(matches!(
    parse_conf_pair(Path::new("/etc/anydb"), &blank_tls, COMPACT_NT),
    Err(ConfigErr::Invalid(_))
  ));

  let full_tls = format!(
    "{base_node}tls:\n  peer_ca_cert: /etc/anydb/ca.pem\n  peer_cert: /etc/anydb/cert.pem\n  peer_key: /etc/anydb/key.pem\n"
  );
  let res = parse_conf_pair(Path::new("/etc/anydb"), &full_tls, COMPACT_NT);
  #[cfg(feature = "quic-mtls")]
  {
    let cfg = res?;
    assert_eq!(
      cfg.peer_mtls,
      Some(ResolvedPeerMtlsCfg {
        peer_ca_cert: PathBuf::from("/etc/anydb/ca.pem"),
        peer_cert: PathBuf::from("/etc/anydb/cert.pem"),
        peer_key: PathBuf::from("/etc/anydb/key.pem"),
      })
    );
  }
  #[cfg(not(feature = "quic-mtls"))]
  {
    assert!(matches!(res, Err(ConfigErr::Invalid(_))));
  }
  Ok(())
}

#[test]
fn public_endpoint_without_credentials_fails_closed() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // Public class assigned on a loopback base port (+1 offset for Obj) without peer_mtls.
    let pub_node_nt = "\
node_id: compact-fail-closed
peer_listen: 127.0.0.1:0
advertise_endpoint_li:
  - addr: 127.0.0.1:19100
    net_class: public
obj_peer_li:
  - 127.0.0.1:19101
consensus:
  seed_li:
    - 127.0.0.1:19102
";
    #[cfg(feature = "quic-mtls")]
    let cfg = {
      let cfg = parse_conf_pair(Path::new("/tmp"), pub_node_nt, COMPACT_NT)?;
      let Err(WorkerErr::ObjUnreachable(msg)) = connect_and_probe_obj(&cfg).await else {
        return Err("dialing Public endpoint without mTLS credentials must fail closed".into());
      };
      assert!(
        msg.contains("mTLS") || msg.contains("quic-mtls"),
        "unexpected fail-closed message: {msg}"
      );
      cfg
    };
    #[cfg(not(feature = "quic-mtls"))]
    let cfg = {
      assert!(matches!(
        parse_conf_pair(Path::new("/tmp"), pub_node_nt, COMPACT_NT),
        Err(ConfigErr::Invalid(msg)) if msg.contains("quic-mtls")
      ));
      let priv_node_nt = "\
node_id: compact-fail-closed
peer_listen: 127.0.0.1:0
obj_peer_li:
  - 127.0.0.1:19101
consensus:
  seed_li:
    - 127.0.0.1:19102
";
      parse_conf_pair(Path::new("/tmp"), priv_node_nt, COMPACT_NT)?
    };

    let pub_set = NodeEndpointSet::new(vec![bulk_ep(
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 19101),
      SpiNetClass::Public,
      0,
    )?])?;
    let Err(WorkerErr::ObjUnreachable(ep_msg)) = connect_bulk_endpoints(&cfg, &pub_set).await
    else {
      return Err("connect_bulk_endpoints with Public path and no mTLS must fail closed".into());
    };
    assert!(
      ep_msg.contains("mTLS") || ep_msg.contains("quic-mtls"),
      "unexpected bulk fail-closed message: {ep_msg}"
    );
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn poll_conf_dir_rejects_mtls_and_advertise_endpoint_live_reloads() -> TestResult {
  let dir = temp_dir("reload-guard")?;
  let rt = Runtime::new()?;
  let res = rt.block_on(Box::pin(async {
    let ep = plain_server_ep(41)?;
    let server_addr = ep.local_addr()?;
    let srv_task = spawn_local(async move {
      let _ = ObjRpcServer::new(ep, MemObjStore::new()).serve().await;
    });

    let initial_node = format!(
      "\
node_id: compact-reload-guard
peer_listen: 127.0.0.1:0
obj_peer_li:
  - {server_addr}
advertise_endpoint_li:
  - addr: {server_addr}
    net_class: private
consensus:
  seed_li:
    - {server_addr}
"
    );
    fs::write(dir.join("node.nt"), &initial_node)?;
    fs::write(dir.join("compact.nt"), COMPACT_NT)?;
    let cfg: CompactCfg = load_conf_dir(&dir)?;

    let handle = connect_and_probe_obj(&cfg).await?;
    let refresh_cfg = TopoRefreshCfg {
      poll_interval: Duration::from_millis(30),
      backoff_base_us: 10_000,
      backoff_cap_us: 50_000,
    };
    let refresh = spawn_topo_refresh_task(&handle, &cfg, None, refresh_cfg);

    // 1. Mutate advertise_endpoint_li on disk -> rejected live reload.
    let changed_adv = initial_node.replace(
      "    net_class: private\n",
      "    net_class: private\n    weight: 250\n",
    );
    fs::write(dir.join("node.nt"), &changed_adv)?;
    for _ in 0..40 {
      if refresh.rejected_count() >= 1 {
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    let rej_after_adv = refresh.rejected_count();
    assert!(
      rej_after_adv >= 1,
      "changing advertise_endpoint_li must be rejected without SIGHUP"
    );

    // 2. Introduce NetClass::Public target when client_mtls is unloaded -> rejected live reload.
    let added_public = format!(
      "\
node_id: compact-reload-guard
peer_listen: 127.0.0.1:0
obj_peer_li:
  - 8.8.8.8:19101
advertise_endpoint_li:
  - addr: {server_addr}
    net_class: private
consensus:
  seed_li:
    - {server_addr}
"
    );
    fs::write(dir.join("node.nt"), &added_public)?;
    for _ in 0..40 {
      if refresh.rejected_count() > rej_after_adv {
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    assert!(
      refresh.rejected_count() > rej_after_adv,
      "adding NetClass::Public target without loaded client_mtls must be rejected"
    );

    let listed = handle
      .store()
      .list_page(&ListPageReq::prefix("", 4))
      .await?;
    assert!(listed.item_li.is_empty());

    refresh.stop().await;
    srv_task.abort();
    Ok::<(), Box<dyn Error>>(())
  }));
  let _ = fs::remove_dir_all(&dir);
  res
}

#[cfg(feature = "quic-mtls")]
#[test]
fn mixed_mtls_obj_client_and_offset_public_resolution() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let ca_pem = fixture_cert_path("../../hio/core/test/fixture/certs/localhost.pem");
    let cert_pem = fixture_cert_path("../../hio/core/test/fixture/certs/localhost.pem");
    let key_pem = fixture_cert_path("../../hio/core/test/fixture/certs/key.pem");
    let wrong_ca_pem = fixture_cert_path("../cli/tests/data/tls_other_ca_cert.pem");

    let (base_pub, obj_pub) = free_consecutive_udp_pair()?;
    let store = MemObjStore::new();
    let core = current_net_core();
    let plain_set = PlainEndpointSet::bind_all(
      core.clone(),
      &[SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)],
      PlainCfg::new(DcidRoute::new(0, 51)).with_mode(PlainMode::Crc32c),
    )?;
    let srv_cfg = ServerCfg::mtls_from_pem_files(
      EndpointCfg::default().with_identity(DcidRoute::new(0, 52)),
      &ca_pem,
      &cert_pem,
      &key_pem,
      &[b"anydb-peer-rpc"],
    )?;
    let mtls_set = QuicEndpointSet::bind_all(core, &[obj_pub], srv_cfg)?;
    let peer_srv = Rc::new(PeerRpcSetServer::new(Some(plain_set), Some(mtls_set)));
    let priv_addr = peer_srv.plain_addr_li()?[0];
    let srv_ref = Rc::clone(&peer_srv);
    let srv_task = spawn_local(async move {
      let _ = srv_ref.serve(ObjRpcHandler::new(store)).await;
    });

    // 1. obj_peer_li uses `obj_pub` (base_pub + 1) while advertise_endpoint_li declares `base_pub` as Public.
    let node_nt_offset = format!(
      "\
node_id: compact-mtls-offset
peer_listen: 127.0.0.1:0
advertise_endpoint_li:
  - addr: {base_pub}
    net_class: public
obj_peer_li:
  - {obj_pub}
tls:
  peer_ca_cert: {}
  peer_cert: {}
  peer_key: {}
consensus:
  seed_li:
    - {obj_pub}
",
      ca_pem.display(),
      cert_pem.display(),
      key_pem.display()
    );
    let cfg_offset = parse_conf_pair(Path::new("/tmp"), &node_nt_offset, COMPACT_NT)?;
    let handle_pub = connect_and_probe_obj(&cfg_offset).await?;
    let key1 = ObjKey::parse("compact-mtls/k1")?;
    handle_pub
      .store()
      .put(&key1, b"mtls-payload-1", PutCond::if_absent())
      .await?;
    let got1 = handle_pub.store().get(&key1).await?;
    assert_eq!(got1.data, b"mtls-payload-1");

    // 2. Mixed Private (Plain) + Public (mTLS) multi-path pool.
    let mixed_set = NodeEndpointSet::new(vec![
      bulk_ep(priv_addr, SpiNetClass::Private, 0)?,
      bulk_ep(obj_pub, SpiNetClass::Public, 1)?,
    ])?;
    let handle_mixed = connect_bulk_endpoints(&cfg_offset, &mixed_set).await?;
    assert_eq!(handle_mixed.bulk_path_count(), 2);
    let views = handle_mixed.bulk_slot_views();
    assert!(views.iter().any(|v| v.meta.net_class == NetClass::Private));
    assert!(views.iter().any(|v| v.meta.net_class == NetClass::Public));
    let key2 = ObjKey::parse("compact-mtls/k2")?;
    handle_mixed
      .store()
      .put(&key2, b"mixed-payload-2", PutCond::if_absent())
      .await?;
    assert_eq!(
      handle_mixed.store().get(&key2).await?.data,
      b"mixed-payload-2"
    );

    // 3. Untrusted CA must fail closed on mTLS handshake.
    let bad_node_nt = node_nt_offset.replace(
      &format!("peer_ca_cert: {}", ca_pem.display()),
      &format!("peer_ca_cert: {}", wrong_ca_pem.display()),
    );
    let bad_cfg = parse_conf_pair(Path::new("/tmp"), &bad_node_nt, COMPACT_NT)?;
    assert!(
      matches!(
        connect_and_probe_obj(&bad_cfg).await,
        Err(WorkerErr::ObjUnreachable(_))
      ),
      "untrusted peer CA must fail mTLS handshake"
    );

    // 4. Changing peer_mtls in conf_dir must be rejected without SIGHUP.
    let dir = temp_dir("peer-mtls-reload")?;
    fs::write(dir.join("node.nt"), &node_nt_offset)?;
    fs::write(dir.join("compact.nt"), COMPACT_NT)?;
    let loaded_mtls = load_conf_dir(&dir)?;
    let refresh = spawn_topo_refresh_task(
      &handle_pub,
      &loaded_mtls,
      None,
      TopoRefreshCfg {
        poll_interval: Duration::from_millis(30),
        backoff_base_us: 10_000,
        backoff_cap_us: 50_000,
      },
    );
    fs::write(dir.join("node.nt"), &bad_node_nt)?;
    for _ in 0..40 {
      if refresh.rejected_count() >= 1 {
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    assert!(
      refresh.rejected_count() >= 1,
      "changing peer_mtls on disk must be rejected without SIGHUP"
    );
    refresh.stop().await;
    let _ = fs::remove_dir_all(&dir);

    peer_srv.shutdown().await;
    srv_task.abort();
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[cfg(unix)]
#[test]
fn compactd_check_exits_nonzero_when_stdout_fails_on_dev_full() -> TestResult {
  use hio_trait::PathView;

  if !Path::new("/dev/full").exists() {
    return Ok(());
  }
  let dir = temp_dir("devfull")?;
  fs::write(
    dir.join("node.nt"),
    "node_id: compact-full\npeer_listen: 127.0.0.1:19101\nconsensus:\n  seed_li:\n    - 127.0.0.1:19001\n",
  )?;
  fs::write(dir.join("compact.nt"), COMPACT_NT)?;
  let dir_str = dir.display().to_string();
  let bin = env!("CARGO_BIN_EXE_anydb-compactd");

  let rt = Runtime::new()?;
  let exit = rt.block_on(Box::pin(async {
    let args = [
      PathView::new(b"-c"),
      PathView::new(br#""$1" --conf-dir "$2" --check >/dev/full"#),
      PathView::new(b"sh"),
      PathView::from(Path::new(bin)),
      PathView::new(dir_str.as_bytes()),
    ];
    let opt = SpawnOpt::new()
      .with_arg_li(&args)
      .with_stdin(StdioMode::Null)
      .with_stdout(StdioMode::Null)
      .with_stderr(StdioMode::Null);
    let child = current_driver().proc_spawn(PathView::new(b"/bin/sh"), &opt, &[])?;
    wait_proc_exit(child.pid).await
  }))?;
  let _ = fs::remove_dir_all(&dir);
  assert!(
    matches!(exit, ProcExitStatus::Exited(1)),
    "--check to /dev/full must exit 1, got {exit:?}"
  );
  Ok(())
}
