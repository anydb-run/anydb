//! Shared fixtures and mock `SVC_TOPO` server helpers for `G11` `node_obj` hot-refresh tests.

use core::{cell::Cell, time::Duration};
use std::{
  env,
  error::Error,
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_spi_type::EngineId;
use anydb_srv::config::{DaemonCfg, FileCfg, build_cfg, configure_cmd};
#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
use anydb_srv::role::ResolvedRoles;
use clap_args::clap::{ArgMatches, Command};
use hio::{PlatDriver, current_net_core};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};

pub(super) const TIMEOUT: Duration = Duration::from_secs(5);

pub(super) type TestRes = Result<(), Box<dyn Error>>;

thread_local! {
  static DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

pub(super) struct TempDir(PathBuf);

impl TempDir {
  pub(super) fn new(tag: &str) -> Result<Self, Box<dyn Error>> {
    let seq = DIR_SEQ.with(|c| {
      let next = c.get() + 1;
      c.set(next);
      next
    });
    let nonce = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let path = env::temp_dir().join(format!(
      "anydb-g11-node-obj-{tag}-{}-{seq}-{nonce}",
      process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path)?;
    Ok(Self(path))
  }

  pub(super) fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

pub(super) fn parse_matches(args: &[&str]) -> Result<ArgMatches, Box<dyn Error>> {
  Ok(configure_cmd(Command::new("anydbd")).try_get_matches_from(args)?)
}

pub(super) fn free_tcp_addr() -> Result<SocketAddr, Box<dyn Error>> {
  let listener = TcpListener::bind("127.0.0.1:0")?;
  Ok(listener.local_addr()?)
}

pub(super) fn free_peer_block(ip: IpAddr) -> Result<SocketAddr, Box<dyn Error>> {
  for _ in 0..64 {
    if let Ok(u0) = UdpSocket::bind(SocketAddr::new(ip, 0)) {
      let base = u0.local_addr()?.port();
      if base < 65_000
        && let Ok(u1) = UdpSocket::bind(SocketAddr::new(ip, base + 1))
        && let Ok(u2) = UdpSocket::bind(SocketAddr::new(ip, base + 2))
      {
        drop((u0, u1, u2));
        return Ok(SocketAddr::new(ip, base));
      }
    }
  }
  Err("failed to allocate 3 consecutive UDP ports".into())
}

pub(super) fn v4_loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

pub(super) fn server_ep(
  addr: SocketAddr,
  route: u8,
) -> Result<PlainEndpoint<PlatDriver>, Box<dyn Error>> {
  Ok(PlainEndpoint::bind(
    current_net_core(),
    addr,
    PlainCfg::new(DcidRoute::new(0, route)).with_mode(PlainMode::Crc32c),
  )?)
}

pub(super) fn base_cfg() -> Result<DaemonCfg, Box<dyn Error>> {
  let matches = parse_matches(&["anydbd"])?;
  let mut cfg = build_cfg(&matches, FileCfg::default())?;
  cfg.admin_listen = free_tcp_addr()?;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  Ok(cfg)
}

#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
pub(super) fn remote_obj_cfg(
  dir: &Path,
  obj_peer_li: Vec<SocketAddr>,
  consensus_peer_li: Vec<(u32, SocketAddr)>,
) -> Result<(DaemonCfg, ResolvedRoles), Box<dyn Error>> {
  let mut cfg = base_cfg()?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = None;
  cfg.engine.shared.node_id = Some(9);
  cfg.node.obj_peer_li = obj_peer_li;
  cfg.node.consensus_peer_li = consensus_peer_li;
  Ok((cfg, ResolvedRoles::default()))
}

#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
pub(super) mod topo {
  use core::{cell::RefCell, time::Duration};
  use std::{
    error::Error,
    net::{IpAddr, Ipv6Addr, SocketAddr, UdpSocket},
    rc::Rc,
  };

  use anydb_cluster_topo::TopoSnapshot;
  use anydb_net::Shutdown;
  use anydb_spi_cluster::{MemberInfo, MemberState, NodeRoleMask};
  use anydb_spi_type::{
    DeadlineMs, Locality, NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet, NodeId,
    PlaneMask as SpiPlaneMask, TopoVer,
  };
  use anydb_srv::server::{
    ListenerHandle,
    node_topo::{
      M_TOPO_SNAPSHOT, M_TOPO_WAIT_UPDATE, NodeTopoCoord, SVC_TOPO, WireSnapReq, WireSyncResp,
    },
  };
  use hio::{PlatDriver, spawn_local};
  use hio_quic_plain::PlainStream;
  use hio_rpc::{
    CallCtx, MsgKind, RpcFrame, RpcHandler, RpcResult, RpcServer, decode_msg, encode_msg, send_err,
    write_frame,
  };
  use memento_hash::{NodeId as RingNodeId, NodeRing, NodeRingSnapshot};

  use super::{server_ep, v4_loopback};

  pub(in super::super) fn ipv6_loopback_available() -> bool {
    UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).is_ok()
  }

  pub(in super::super) fn v6_loopback() -> SocketAddr {
    SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0)
  }

  pub(in super::super) fn bulk_ep(
    addr: SocketAddr,
    nic_group: u8,
    weight: u16,
  ) -> Result<NodeEndpoint, Box<dyn Error>> {
    Ok(NodeEndpoint::new(
      addr,
      SpiNetClass::Private,
      SpiPlaneMask::BULK,
      nic_group,
      weight,
    )?)
  }

  pub(in super::super) fn member_with_state(
    id: u64,
    ver: u64,
    state: MemberState,
    endpoint_li: NodeEndpointSet,
  ) -> MemberInfo {
    MemberInfo {
      id: NodeId::new(id),
      incarnation: 1,
      locality: Locality::default(),
      endpoint_li,
      state,
      roles: NodeRoleMask::DATA,
      ready_roles: if state == MemberState::Active {
        NodeRoleMask::DATA
      } else {
        NodeRoleMask::EMPTY
      },
      ver: TopoVer(ver),
      last_seen_ms: DeadlineMs(1),
    }
  }

  pub(in super::super) fn member_with(
    id: u64,
    ver: u64,
    endpoint_li: NodeEndpointSet,
  ) -> MemberInfo {
    member_with_state(id, ver, MemberState::Active, endpoint_li)
  }

  /// Builds the ring snapshot that `TopoView::install_snapshot` requires for the
  /// active `DATA`-ready members of a synthetic snapshot.
  fn ring_for(member_li: &[MemberInfo]) -> Option<NodeRingSnapshot> {
    let mut id_li: Vec<RingNodeId> = member_li
      .iter()
      .filter(|m| m.is_role_routable(NodeRoleMask::DATA))
      .map(|m| RingNodeId(m.id.0))
      .collect();
    if id_li.is_empty() {
      return None;
    }
    id_li.sort_unstable();
    NodeRing::new(&id_li).ok().map(|ring| ring.snapshot())
  }

  pub(in super::super) fn snap_with(ver: u64, member_li: Vec<MemberInfo>) -> TopoSnapshot {
    let ring = ring_for(&member_li);
    TopoSnapshot {
      ver: TopoVer(ver),
      tombstone_gc_ver: TopoVer(0),
      ring,
      member_li,
      shard_override_li: Vec::new(),
      shard_tombstone_li: Vec::new(),
      prefix_override_li: Vec::new(),
      prefix_tombstone_li: Vec::new(),
      shard_max_epoch_li: Vec::new(),
    }
  }

  /// Request counters recorded by the mock `SVC_TOPO` server.
  #[derive(Default)]
  pub(in super::super) struct MockTopoStats {
    pub(in super::super) wait_reqs: u64,
  }

  #[derive(Clone)]
  struct MockTopoHandler {
    coord: NodeTopoCoord,
    stats: Rc<RefCell<MockTopoStats>>,
  }

  impl RpcHandler<PlatDriver> for MockTopoHandler {
    async fn handle(
      &self,
      _ctx: CallCtx,
      first: RpcFrame,
      mut stream: PlainStream<PlatDriver>,
    ) -> RpcResult<()> {
      if first.service_id != SVC_TOPO {
        return send_err(
          &mut stream,
          first.service_id,
          first.method_id,
          404,
          "unknown svc",
        )
        .await;
      }
      match first.method_id {
        M_TOPO_SNAPSHOT => {
          let Ok(req) = decode_msg::<WireSnapReq>(&first.payload) else {
            return send_err(&mut stream, SVC_TOPO, M_TOPO_SNAPSHOT, 400, "bad req").await;
          };
          let resp = match self.coord.build_snapshot().await {
            Ok((ver, shard_count, snap)) => {
              if req.min_ver > 0 && ver <= req.min_ver {
                WireSyncResp::Unchanged { ver, shard_count }
              } else {
                WireSyncResp::Snapshot {
                  ver,
                  shard_count,
                  snap: snap.to_wire(),
                }
              }
            }
            Err(err) => WireSyncResp::Err {
              message: err.to_string(),
            },
          };
          write_frame(
            &mut stream,
            &RpcFrame::new(
              MsgKind::RespOk,
              SVC_TOPO,
              M_TOPO_SNAPSHOT,
              encode_msg(&resp)?,
            ),
            true,
          )
          .await
        }
        M_TOPO_WAIT_UPDATE => {
          self.stats.borrow_mut().wait_reqs += 1;
          let Ok(req) = decode_msg::<WireSnapReq>(&first.payload) else {
            return send_err(&mut stream, SVC_TOPO, M_TOPO_WAIT_UPDATE, 400, "bad req").await;
          };
          let wait_dur = Duration::from_millis(req.wait_ms.clamp(10, 10_000));
          self.coord.wait_for_update(req.min_ver, wait_dur).await;
          let resp = match self.coord.build_snapshot().await {
            Ok((ver, shard_count, snap)) => {
              if ver <= req.min_ver {
                WireSyncResp::Unchanged { ver, shard_count }
              } else {
                WireSyncResp::Snapshot {
                  ver,
                  shard_count,
                  snap: snap.to_wire(),
                }
              }
            }
            Err(err) => WireSyncResp::Err {
              message: err.to_string(),
            },
          };
          write_frame(
            &mut stream,
            &RpcFrame::new(
              MsgKind::RespOk,
              SVC_TOPO,
              M_TOPO_WAIT_UPDATE,
              encode_msg(&resp)?,
            ),
            true,
          )
          .await
        }
        _ => {
          send_err(
            &mut stream,
            SVC_TOPO,
            first.method_id,
            404,
            "unknown method",
          )
          .await
        }
      }
    }
  }

  pub(in super::super) async fn spawn_mock_topo_server(
    coord: NodeTopoCoord,
    route: u8,
    stop: &Shutdown,
  ) -> Result<(SocketAddr, ListenerHandle, Rc<RefCell<MockTopoStats>>), Box<dyn Error>> {
    let ep = server_ep(v4_loopback(), route)?;
    let addr = ep.local_addr()?;
    let srv = RpcServer::new(ep);
    let handler = MockTopoHandler {
      coord,
      stats: Rc::new(RefCell::new(MockTopoStats::default())),
    };
    let stats = Rc::clone(&handler.stats);
    let task_stop = stop.clone();
    let handle = spawn_local(async move {
      let _ = hio::select(task_stop.wait(), srv.serve(handler)).await;
      Ok(())
    });
    Ok((addr, handle, stats))
  }
}
