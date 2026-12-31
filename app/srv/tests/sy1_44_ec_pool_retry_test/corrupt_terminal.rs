//! Submodule for terminal corruption abort coverage of SY1_44 `ec_pool` cold reopen.

use super::*;

#[derive(Clone)]
enum CorruptTestReplica {
  Local(LocalDiskObj),
  Peer(FaultObjStore),
}

impl ObjStore for CorruptTestReplica {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    match self {
      Self::Local(store) => store.put(key, data, cond).await,
      Self::Peer(store) => store.put(key, data, cond).await,
    }
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    match self {
      Self::Local(store) => store.get(key).await,
      Self::Peer(store) => store.get(key).await,
    }
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    match self {
      Self::Local(store) => store.range_read(key, range).await,
      Self::Peer(store) => store.range_read(key, range).await,
    }
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    match self {
      Self::Local(store) => store.head(key).await,
      Self::Peer(store) => store.head(key).await,
    }
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    match self {
      Self::Local(store) => store.delete(key, cond).await,
      Self::Peer(store) => store.delete(key, cond).await,
    }
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    match self {
      Self::Local(store) => store.list_page(req).await,
      Self::Peer(store) => store.list_page(req).await,
    }
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    match self {
      Self::Local(store) => store.read_page(req).await,
      Self::Peer(store) => store.read_page(req).await,
    }
  }

  async fn prefix_empty(&self, prefix: &str, start_after: Option<&ListCursor>) -> ObjResult<bool> {
    match self {
      Self::Local(store) => store.prefix_empty(prefix, start_after).await,
      Self::Peer(store) => store.prefix_empty(prefix, start_after).await,
    }
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    match self {
      Self::Local(store) => store.fence_epoch(scope, epoch).await,
      Self::Peer(store) => store.fence_epoch(scope, epoch).await,
    }
  }
}

#[test]
fn sy1_44_ec_pool_corrupt_terminal_error_aborts_immediately() -> TestRes {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let harness = PeerClusterHarness::setup("open-corrupt-fatal", None, None)?;

    // 1. Cleanly initialize the 3-host EC pool and shut down node 0.
    let first_stop = Shutdown::new();
    let (obj_opt, handle_li) = boot_node_obj(&harness.cfg, harness.roles, 0, &first_stop).await?;
    assert!(obj_opt.is_some());
    drop(obj_opt);
    first_stop.trigger();
    for h in handle_li {
      let _ = h.await;
    }

    // 2. Commit corrupt topology bytes under `sys/pool/topo/head` across the replica group,
    //    then corrupt the local slot record so `WalRepStore::get` must query both peers.
    let disk_dir = harness.cfg.node.nvme_li[0].path.join("obj-core-0");
    let disk = DiskObjStore::open_dir(DiskCfg::new(disk_dir)).await?;
    let local_disk = LocalDiskObj::new(disk);
    let wal = WalRepStore::with_writer_id(
      vec![
        ReplicaNode::new("n0", CorruptTestReplica::Local(local_disk.clone())),
        ReplicaNode::new("n1", CorruptTestReplica::Peer(harness.peer1.clone())),
        ReplicaNode::new("n2", CorruptTestReplica::Peer(harness.peer2.clone())),
      ],
      99,
    )?;
    let topo_key = ObjKey::parse(TOPO_HEAD_KEY)?;
    wal
      .put(&topo_key, b"corrupt-topo", PutCond::overwrite())
      .await?;
    let m_topo_key = ObjKey::parse(M_TOPO_HEAD_KEY)?;
    local_disk
      .put(&m_topo_key, b"bad-slot", PutCond::overwrite())
      .await?;
    drop(wal);
    drop(local_disk);

    // 3. Count `m/sys/pool/topo/head` reads during cold reopen: ObjErr::Corrupt must fail on round 1.
    let probe_plan = FaultPlan {
      op: FaultOp::Get,
      key: M_TOPO_HEAD_KEY,
      skip_first: 0,
      fail_limit: 0,
      kind: FaultKind::QuorumUnavailable,
      stop_after_hit: None,
    };
    harness.peer1.reset_plan(Some(probe_plan.clone()));
    harness.peer2.reset_plan(Some(probe_plan));

    let reopen_stop = Shutdown::new();
    let err = match boot_node_obj(&harness.cfg, harness.roles, 0, &reopen_stop).await {
      Ok((obj_opt, reopen_handle_li)) => {
        drop(obj_opt);
        reopen_stop.trigger();
        for h in reopen_handle_li {
          let _ = h.await;
        }
        harness.shutdown().await;
        return Err("corrupt topology header must fail cold reopen".into());
      }
      Err(err) => err.to_string(),
    };
    assert!(
      err.contains("PoolCluster open failed") && err.contains("corrupt object data"),
      "unexpected corrupt topology error: {err}"
    );
    assert_eq!((harness.peer1.hit_cnt(), harness.peer2.hit_cnt()), (1, 1));

    harness.shutdown().await;
    Ok(())
  }))
}
