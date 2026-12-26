use core::{cell::Cell, time::Duration};
use std::{
  env, fs,
  io::{Read, Result as IoResult, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  path::{Path, PathBuf},
  process,
  thread::sleep as std_sleep,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_server::PeerObjClient;
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, ResolvedRoles, validate_node_roles},
  server::{
    node_obj::{EcPoolLayout, decode_ec_pool_layout},
    obj_adapter::LocalDiskObj,
  },
};
use clap_args::clap::Command;
use hio::{PlatDriver, current_net_core};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::RpcClient;

thread_local! {
  static EC_TEST_SEQ: Cell<u64> = const { Cell::new(0) };
}

pub(super) fn unique_dir(tag: &str) -> PathBuf {
  let seq = EC_TEST_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-ec-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

pub(super) fn base_obj_cfg(dir: &Path) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.data_dir = Some(dir.to_path_buf());
  cfg.engine.worker_core_cnt = 1;
  cfg.engine.node_id = Some(1);
  cfg.admin_listen = free_tcp_addr();
  cfg.node.enabled_role_li = vec![NodeRole::Obj];
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

pub(super) fn free_tcp_addr() -> SocketAddr {
  let l = TcpListener::bind("127.0.0.1:0").expect("bind tcp");
  l.local_addr().expect("tcp addr")
}

pub(super) fn free_peer_block() -> SocketAddr {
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
  panic!("failed to allocate 3 consecutive UDP ports")
}

pub(super) fn obj_addr(peer_base: SocketAddr) -> SocketAddr {
  SocketAddr::new(peer_base.ip(), peer_base.port() + 1)
}

fn http_req(addr: SocketAddr, req: &str) -> IoResult<String> {
  let mut s = TcpStream::connect(addr)?;
  s.set_read_timeout(Some(Duration::from_secs(2)))?;
  s.write_all(req.as_bytes())?;
  let mut buf = String::new();
  s.read_to_string(&mut buf)?;
  Ok(buf)
}

pub(super) fn is_healthz_ready(addr: SocketAddr) -> bool {
  let req = format!("GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
  http_req(addr, &req).is_ok_and(|r| r.starts_with("HTTP/1.1 200"))
}

pub(super) fn make_3node_ec_cfgs(
  dirs: [&Path; 3],
  peers: [SocketAddr; 3],
  admins: [SocketAddr; 3],
  ec_k: u8,
  ec_m: u8,
) -> Vec<DaemonCfg> {
  let obj_peers: Vec<SocketAddr> = peers.iter().map(|&p| obj_addr(p)).collect();
  (0..3)
    .map(|i| {
      let mut cfg = base_obj_cfg(dirs[i]);
      cfg.engine.node_id = Some((i + 1) as u32);
      cfg.admin_listen = admins[i];
      cfg.node.peer_listen = Some(peers[i]);
      cfg.node.obj_peer_li = obj_peers.clone();
      cfg.node.nvme_li = vec![
        NvmeDeviceCfg {
          path: dirs[i].join("d0"),
          io_budget_cost: 2048,
          ec_k,
          ec_m,
        },
        NvmeDeviceCfg {
          path: dirs[i].join("d1"),
          io_budget_cost: 2048,
          ec_k,
          ec_m,
        },
      ];
      fs::create_dir_all(&cfg.node.nvme_li[0].path).expect("d0");
      fs::create_dir_all(&cfg.node.nvme_li[1].path).expect("d1");
      cfg
    })
    .collect()
}

pub(super) fn wait_all_ready(admins: &[SocketAddr]) -> bool {
  for _ in 0..240 {
    if admins.iter().all(|&a| is_healthz_ready(a)) {
      return true;
    }
    std_sleep(Duration::from_millis(25));
  }
  false
}

pub(super) async fn connect_pool_cli(
  ep: &PlainEndpoint<PlatDriver>,
  peer_base: SocketAddr,
) -> PeerObjClient<PlatDriver> {
  let conn = ep.connect(obj_addr(peer_base)).await.expect("connect peer");
  PeerObjClient::remote_pool(RpcClient::new(conn), Duration::from_secs(3))
}

pub(super) fn bind_client_ep(core_id: u8) -> PlainEndpoint<PlatDriver> {
  PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    PlainCfg::new(DcidRoute::new(0, core_id)),
  )
  .expect("ep")
}

pub(super) fn read_replicated_layout(dirs: [&Path; 3]) -> EcPoolLayout {
  let runtime = hio::Runtime::new().expect("rt layout");
  runtime.block_on(async {
    let raw_key = ObjKey::parse("sys/node/pool_layout").expect("lk");
    let meta_key = ObjKey::parse("m/sys/node/pool_layout").expect("mk");
    let mut replicas = Vec::with_capacity(3);
    let mut meta_present = 0_usize;
    for (idx, dir) in dirs.iter().enumerate() {
      let disk = DiskObjStore::open(DiskCfg::new(dir.join("d0").join("obj-core-0")))
        .await
        .expect("open disk");
      assert!(
        matches!(disk.get(&raw_key).await, Err(ObjErr::NotFound)),
        "multi-host node {idx} must not write un-replicated raw sys/node/pool_layout"
      );
      match disk.get(&meta_key).await {
        Ok(obj) => {
          assert!(
            !obj.data.is_empty(),
            "node {idx} replicated pool_layout must be non-empty"
          );
          meta_present += 1;
        }
        Err(ObjErr::NotFound) => {}
        Err(err) => panic!("node {idx} unexpected disk read error for pool_layout: {err}"),
      }
      replicas.push(ReplicaNode::new(format!("n{idx}"), LocalDiskObj::new(disk)));
    }
    assert!(
      meta_present >= 2,
      "replicated pool_layout must exist on quorum (>=2) drives, got {meta_present}"
    );
    let wal = WalRepStore::with_writer_id(replicas, 1).expect("wal");
    let data = wal.get(&raw_key).await.expect("get replicated layout").data;
    decode_ec_pool_layout(&data).expect("decode replicated PECL layout")
  })
}

pub(super) fn make_local_ec_cfg(
  dir: &Path,
  peer: SocketAddr,
  ec_k: u8,
  ec_m: u8,
) -> (DaemonCfg, ResolvedRoles) {
  let mut cfg = base_obj_cfg(dir);
  cfg.node.peer_listen = Some(peer);
  cfg.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: dir.join("d0"),
      io_budget_cost: 2048,
      ec_k,
      ec_m,
    },
    NvmeDeviceCfg {
      path: dir.join("d1"),
      io_budget_cost: 2048,
      ec_k,
      ec_m,
    },
  ];
  for d in &cfg.node.nvme_li {
    fs::create_dir_all(&d.path).expect("create drive dir");
  }
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  (cfg, roles)
}
