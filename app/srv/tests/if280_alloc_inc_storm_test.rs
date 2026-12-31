//! Regression test for IF280: `M_TOPO_ALLOC_INC` must survive witness handoff pressure.

#![cfg(feature = "role-kv")]

#[path = "g11_topo_sync_control_plane_test/support/common.rs"]
mod support;

use core::{cell::RefCell, time::Duration};
use std::{error::Error, rc::Rc, time::Instant};

use anydb_cluster_topo::{to_wire_endpoint_li, to_wire_locality};
use anydb_net::Shutdown;
use anydb_obj_server::{ObjRpcServer, PeerObjClient};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{Locality, NodeEndpointSet, NodeId, PlaneMask};
use anydb_srv::server::{
  node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
  node_topo::{
    M_TOPO_ALLOC_INC, M_TOPO_SHARD_OP, NodeTopoCoord, SVC_TOPO, WireAllocIncReq, WireAllocIncResp,
    WireShardOpReq, WireSyncResp,
  },
  obj_adapter::NodeObjStore,
};
use hio::{
  Runtime, spawn_local,
  time::{sleep, timeout},
};
use hio_rpc::RpcClient;
use support::{
  IdentMemObj, LeaseState, TIMEOUT, TempDir, TestRes, base_kv_cfg, bulk_peer, ep, free_peer_block,
  server_ep, spawn_witness_mock, v4_loopback,
};

#[test]
fn alloc_inc_completes_under_handoff_pressure() -> TestRes {
  let dir = TempDir::new("alloc-storm")?;
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let witness_coord = NodeTopoCoord::new(4);
    let witness_actor = witness_coord.spawn_actor(&stop)?;
    let leases = Rc::new(RefCell::new(LeaseState::default()));
    let (w_addr, w_stats, w_h) = spawn_witness_mock(
      witness_coord.clone(),
      4,
      Rc::clone(&leases),
      v4_loopback(),
      50,
      &stop,
    )
    .await?;
    // The witness stays busy longer than the legacy three second client budget.
    w_stats.borrow_mut().alloc_delay_ms = 3_200;
    let _ = witness_coord
      .allocate_incarnation(
        NodeId(10),
        (
          Locality::default(),
          NodeEndpointSet::new([ep(w_addr, PlaneMask::CONTROL, 0, 100)?])?,
        ),
        NodeRoleMask::WITNESS,
        NodeRoleMask::WITNESS,
        true,
      )
      .await?;

    // Keep shard-operation RPCs flowing so the witness stays under handoff pressure.
    let flood_stop = stop.clone();
    let flood_h = spawn_local(async move {
      let cli_ep = server_ep(v4_loopback(), 51)?;
      let conn = cli_ep.connect(w_addr).await?;
      let rpc = RpcClient::new(conn);
      while !flood_stop.hit() {
        let _: Result<WireSyncResp, _> = rpc
          .unary(
            SVC_TOPO,
            M_TOPO_SHARD_OP,
            &WireShardOpReq {
              shard_id: 0,
              owner: 10,
              epoch: 1,
              remove: false,
            },
            Some(Duration::from_secs(2)),
          )
          .await;
        sleep(Duration::from_millis(5)).await;
      }
      Ok::<(), Box<dyn Error>>(())
    });

    // Competing allocation requests must also complete under the same pressure.
    let alloc_ep_li = NodeEndpointSet::new([ep(w_addr, PlaneMask::CONTROL, 0, 100)?])?;
    let mut alloc_h_li = Vec::new();
    for (route, contender) in [(60_u8, 20_u64), (61_u8, 21_u64)] {
      let req = WireAllocIncReq {
        id: contender,
        locality: to_wire_locality(Locality::default()),
        endpoint_li: to_wire_endpoint_li(&alloc_ep_li),
        roles: NodeRoleMask::DATA.raw(),
        ready_roles: NodeRoleMask::EMPTY.raw(),
        active: false,
        now_ms: 1,
      };
      let h = spawn_local(async move {
        let cli_ep = server_ep(v4_loopback(), route)?;
        let conn = cli_ep.connect(w_addr).await?;
        let rpc = RpcClient::new(conn);
        let resp: WireAllocIncResp = rpc
          .unary(
            SVC_TOPO,
            M_TOPO_ALLOC_INC,
            &req,
            Some(Duration::from_secs(15)),
          )
          .await?;
        if !resp.ok || resp.incarnation == 0 {
          return Err(format!("competitor {contender} alloc_inc failed: {}", resp.err).into());
        }
        Ok::<(), Box<dyn Error>>(())
      });
      alloc_h_li.push(h);
    }

    let obj_ep = server_ep(v4_loopback(), 52)?;
    let obj_addr = obj_ep.local_addr()?;
    let obj_srv = ObjRpcServer::new(obj_ep, IdentMemObj::new([9_u8; 16]));
    let obj_stop = stop.clone();
    let obj_h = spawn_local(async move {
      let _ = hio::select(obj_stop.wait(), obj_srv.serve()).await;
    });
    let cli_obj_ep = server_ep(v4_loopback(), 53)?;
    let obj_conn = cli_obj_ep.connect(obj_addr).await?;
    let obj_client: PeerObjClient<_> = bulk_peer(RpcClient::new(obj_conn), 0, TIMEOUT);

    let kv_peer_base = free_peer_block(v4_loopback().ip())?;
    let (cfg, roles) = base_kv_cfg(dir.path(), 1, kv_peer_base, vec![(10, w_addr)], obj_addr)?;
    let mesh = KvNodeMesh::new(1, 4);
    if let Some(data_dir) = cfg.engine.shared.data_dir.as_deref() {
      let _ = mesh.plan_cache_budget_for_dir(data_dir);
    }
    let start = Instant::now();
    let (_kv_backend, kv_handles) = boot_node_kv_with_mesh(
      &cfg,
      roles,
      NodeKvBootOpts {
        node_id: 1,
        core_idx: 0,
        obj: Some(NodeObjStore::Remote(Rc::new(obj_client))),
        mesh: Some(mesh),
      },
      &stop,
    )
    .await?;
    for h in alloc_h_li {
      match timeout(Duration::from_secs(20), h).await {
        Ok(Ok(inner)) => inner?,
        _ => return Err("competing alloc_inc did not finish".into()),
      }
    }
    let elapsed = start.elapsed();
    assert!(
      elapsed >= Duration::from_millis(3_000),
      "witness delay must be exercised: {elapsed:?}"
    );
    assert!(
      w_stats.borrow().shard_op_hits > 0 && w_stats.borrow().topo_hits > 0,
      "handoff pressure probes must reach the witness (poll_hits={}, hb_hits={})",
      w_stats.borrow().poll_hits,
      w_stats.borrow().hb_hits
    );
    assert!(
      w_stats.borrow().redirect_reqs.is_empty(),
      "alloc_inc must not be redirected during handoff pressure"
    );

    stop.trigger();
    for h in kv_handles {
      let _ = timeout(TIMEOUT, h).await;
    }
    let _ = timeout(TIMEOUT, obj_h).await;
    let _ = timeout(TIMEOUT, flood_h).await;
    let _ = timeout(TIMEOUT, w_h).await;
    let _ = timeout(TIMEOUT, witness_actor).await;
    Ok::<(), Box<dyn Error>>(())
  }))
}
