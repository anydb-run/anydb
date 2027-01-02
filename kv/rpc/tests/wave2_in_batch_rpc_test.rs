//! Tests for `M_TXN_MULTI_BATCH_GET` wire validation, same-owner packing, and partial fallback.

#[path = "support/net.rs"]
mod net;
#[path = "support/wave2_in_batch.rs"]
mod support;

use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{error::Error, net::SocketAddr, rc::Rc};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, ERR_INTERNAL, ERR_SNAPSHOT_TOO_OLD, KV_WIRE_VERSION, KvRpcClient, KvRpcErr,
  KvRpcServer, MAX_BATCH_GET_KEYS, SVC_KV, decode_err,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{COLOCATION_KEY_TAG, DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{RpcClient, RpcErr};
use hlc_clock::{HlcClock, HlcTs};
use net::loopback;
use support::{
  ShardFault, SharedWallClock, SpyNodeStore, WireMultiBatchGetReq, WireMultiBatchGetResp,
  WireShardBatchGet,
};

const M_TXN_MULTI_BATCH_GET: u32 = 28;
const LATEST: HlcTs = HlcTs::new(u64::MAX, u32::MAX);

struct ClusterRig {
  now: Rc<Cell<u64>>,
  clock: Rc<HlcClock<SharedWallClock>>,
  store1: SpyNodeStore,
  store2: SpyNodeStore,
  store3: SpyNodeStore,
  client: Rc<KvRpcClient<PlatDriver, SpyNodeStore>>,
  addr2: SocketAddr,
  tasks: Vec<JoinHandle<()>>,
}

impl Drop for ClusterRig {
  fn drop(&mut self) {
    for task in self.tasks.drain(..) {
      task.abort();
    }
  }
}

fn bind_ep(id: u8) -> Result<PlainEndpoint<PlatDriver>, Box<dyn Error>> {
  Ok(PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, id)).with_mode(PlainMode::Crc32c),
  )?)
}

fn build_topo(shard_owners: &[(u64, NodeId, Epoch)]) -> Result<TopoView, Box<dyn Error>> {
  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2), NodeId(3)] {
    topo.join_member(
      id,
      1,
      single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL)?,
      NodeRoleMask::DATA,
      DeadlineMs(id.0),
    )?;
    topo.activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))?;
  }
  for &(sid, owner, epoch) in shard_owners {
    let ver = topo.ver();
    topo.set_shard_override_at_ver(
      ShardId(sid),
      OwnerOverride {
        owner,
        epoch,
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      ver,
    )?;
  }
  Ok(topo)
}

async fn setup_rig(
  shard_owners: &[(u64, NodeId, Epoch)],
  with_refresh: bool,
) -> Result<ClusterRig, Box<dyn Error>> {
  let now = Rc::new(Cell::new(10_000));
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let store1 = SpyNodeStore::default();
  let store2 = SpyNodeStore::default();
  let store3 = SpyNodeStore::default();

  let ep2 = bind_ep(2)?;
  let addr2 = ep2.local_addr()?;
  let srv2 = KvRpcServer::new(ep2, store2.clone());
  let task2 = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  let ep3 = bind_ep(3)?;
  let addr3 = ep3.local_addr()?;
  let srv3 = KvRpcServer::new(ep3, store3.clone());
  let task3 = spawn_local(async move {
    let _ = srv3.serve().await;
  });

  let topo = build_topo(shard_owners)?;
  let shard_cnt = u32::try_from(shard_owners.len())?;
  let router = ClusterRouter::new(NodeId(1), shard_cnt, topo)?;
  let mut client = KvRpcClient::new(router, store1.clone(), Duration::from_secs(2), 2);
  if with_refresh {
    client = client.with_topo_refresh_queue();
  }
  let client = Rc::new(client);

  let cli_ep2 = bind_ep(11)?;
  let cli_ep3 = bind_ep(12)?;
  client.add_peer(NodeId(2), RpcClient::new(cli_ep2.connect(addr2).await?));
  client.add_peer(NodeId(3), RpcClient::new(cli_ep3.connect(addr3).await?));

  Ok(ClusterRig {
    now,
    clock,
    store1,
    store2,
    store3,
    client,
    addr2,
    tasks: vec![task2, task3],
  })
}

impl ClusterRig {
  fn coord(&self) -> ClusterTxnCoord<PlatDriver, SpyNodeStore, SharedWallClock> {
    ClusterTxnCoord::new(
      Rc::clone(&self.client),
      Rc::clone(&self.clock),
      Rc::clone(&self.now),
    )
  }
}

async fn setup_3shard_rig(with_refresh: bool) -> Result<ClusterRig, Box<dyn Error>> {
  setup_rig(
    &[
      (0, NodeId(1), Epoch(1)),
      (1, NodeId(2), Epoch(1)),
      (2, NodeId(2), Epoch(1)),
    ],
    with_refresh,
  )
  .await
}

fn find_shard_keys(
  client: &KvRpcClient<PlatDriver, SpyNodeStore>,
  shard: ShardId,
  prefix: &str,
  count: usize,
  now_ms: u64,
) -> Result<Vec<Vec<u8>>, Box<dyn Error>> {
  // Keys starting with `COLOCATION_KEY_TAG` (`b's'`) require `b's' || u8(len) || shard || rest`
  // framing, so plain text prefixes starting with `b's'` always fail colocation routing.
  if prefix.as_bytes().first() == Some(&COLOCATION_KEY_TAG) {
    return Err("prefix starting with b's' is reserved for COLOCATION_KEY_TAG".into());
  }
  let mut out = Vec::with_capacity(count);
  let mut seq = 0_usize;
  let max_attempts = count.saturating_mul(64).max(10_000);
  while out.len() < count {
    if seq >= max_attempts {
      return Err(format!("exhausted {max_attempts} attempts finding keys for {shard:?}").into());
    }
    let key = format!("{prefix}-{seq:05}").into_bytes();
    seq += 1;
    if client.route_key(&key, now_ms)?.shard == shard {
      out.push(key);
    }
  }
  Ok(out)
}

#[hio::test]
async fn wave2_multi_batch_server_validates_wire_bounds_dup_and_shard_err()
-> Result<(), Box<dyn Error>> {
  let rig = setup_3shard_rig(false).await?;
  rig.store2.seed(ShardId(1), b"k1", b"v1");
  rig
    .store2
    .set_fault(ShardId(2), ShardFault::OneShotErr(KvRpcErr::SnapshotTooOld));

  let raw_cli = RpcClient::new(bind_ep(21)?.connect(rig.addr2).await?);
  let call_multi = |wire_ver, shard_li| {
    let req = WireMultiBatchGetReq {
      wire_ver,
      read_ms: 100,
      read_log: 0,
      shard_li,
    };
    let cli = &raw_cli;
    async move {
      cli
        .unary::<_, WireMultiBatchGetResp>(SVC_KV, M_TXN_MULTI_BATCH_GET, &req, None)
        .await
    }
  };
  let mk_sub = |shard_id, key_li| WireShardBatchGet {
    shard_id,
    epoch: Some(1),
    key_li,
  };

  let assert_err = |wire_ver, shard_li, expected: KvRpcErr| {
    let cli = &raw_cli;
    async move {
      let req = WireMultiBatchGetReq {
        wire_ver,
        read_ms: 100,
        read_log: 0,
        shard_li,
      };
      match cli
        .unary::<_, WireMultiBatchGetResp>(SVC_KV, M_TXN_MULTI_BATCH_GET, &req, None)
        .await
        .expect_err("expected rpc status error")
      {
        RpcErr::Status { code, msg } => {
          assert_eq!(code, ERR_INTERNAL);
          assert_eq!(decode_err(code, &msg), expected);
        }
        other => panic!("unexpected rpc error: {other:?}"),
      }
    }
  };

  // 1. Wire version mismatch rejected.
  assert_err(
    KV_WIRE_VERSION + 1,
    vec![],
    KvRpcErr::Internal(
      format!(
        "unsupported kv wire version {}, expected {KV_WIRE_VERSION}",
        KV_WIRE_VERSION + 1
      )
      .into(),
    ),
  )
  .await;

  // 2. Total keys > MAX_BATCH_GET_KEYS rejected.
  assert_err(
    KV_WIRE_VERSION,
    vec![
      mk_sub(1, vec![b"a".to_vec(); 2049]),
      mk_sub(2, vec![b"b".to_vec(); 2048]),
    ],
    KvRpcErr::Internal(
      format!("batch_get key count 4097 exceeds limit {MAX_BATCH_GET_KEYS}").into(),
    ),
  )
  .await;

  // 3. Duplicate shard_id rejected.
  assert_err(
    KV_WIRE_VERSION,
    vec![
      mk_sub(1, vec![b"k1".to_vec()]),
      mk_sub(1, vec![b"k2".to_vec()]),
    ],
    KvRpcErr::Internal("duplicate shard_id 1 in multi_batch_get".into()),
  )
  .await;

  // 4. Single-shard SnapshotTooOld stays isolated inside shard_li[1] without failing shard_li[0].
  let resp = call_multi(
    KV_WIRE_VERSION,
    vec![
      mk_sub(1, vec![b"k1".to_vec()]),
      mk_sub(2, vec![b"k2".to_vec()]),
    ],
  )
  .await?;
  assert_eq!(resp.shard_li.len(), 2);
  assert_eq!(resp.shard_li[0].err_code, 0);
  assert_eq!(resp.shard_li[0].item_li.len(), 1);
  assert_eq!(resp.shard_li[0].item_li[0].val, b"v1");
  assert_eq!(resp.shard_li[1].err_code, ERR_SNAPSHOT_TOO_OLD);
  assert_eq!(
    decode_err(resp.shard_li[1].err_code, &resp.shard_li[1].err_msg),
    KvRpcErr::SnapshotTooOld
  );
  Ok(())
}

#[hio::test]
async fn wave2_multi_shard_same_owner_packs_pins_ts_and_chunks() -> Result<(), Box<dyn Error>> {
  let rig = setup_rig(
    &[
      (0, NodeId(1), Epoch(1)),
      (1, NodeId(2), Epoch(1)),
      (2, NodeId(2), Epoch(1)),
      (3, NodeId(2), Epoch(1)),
    ],
    false,
  )
  .await?;
  let coord = rig.coord();
  let now_ms = rig.now.get();
  let k0 = find_shard_keys(&rig.client, ShardId(0), "k0", 1, now_ms)?[0].clone();
  let k1 = find_shard_keys(&rig.client, ShardId(1), "k1", 1, now_ms)?[0].clone();
  let k2 = find_shard_keys(&rig.client, ShardId(2), "k2", 1, now_ms)?[0].clone();
  let k3 = find_shard_keys(&rig.client, ShardId(3), "k3", 1, now_ms)?[0].clone();
  rig.store1.seed(ShardId(0), &k0, b"v0");
  rig.store2.seed(ShardId(1), &k1, b"v1");
  rig.store2.seed(ShardId(2), &k2, b"v2");
  rig.store2.seed(ShardId(3), &k3, b"v3");

  // 1. 3 remote shards on NodeId(2) + 1 local shard on NodeId(1) + duplicate key:
  //    1 local hit + 1 packed M_TXN_MULTI_BATCH_GET RPC, with pinned concrete read_ts.
  let rpc_before = rig.client.remote_rpc_cnt();
  let local_before = rig.client.local_hit_cnt();
  let got = coord
    .batch_get_at(&[&k0, &k1, &k2, &k1, &k3], LATEST, None)
    .await?;
  assert_eq!(
    got,
    vec![
      Some(b"v0".to_vec()),
      Some(b"v1".to_vec()),
      Some(b"v2".to_vec()),
      Some(b"v1".to_vec()),
      Some(b"v3".to_vec()),
    ]
  );
  assert_eq!(rig.client.local_hit_cnt(), local_before + 1);
  assert_eq!(rig.client.remote_rpc_cnt(), rpc_before + 1);
  for sid in [1_u64, 2, 3] {
    let calls = rig.store2.calls_for(ShardId(sid));
    assert_eq!(calls.len(), 1);
    assert_ne!(calls[0].ts, (u64::MAX, u32::MAX));
  }

  // 2. Single remote shard keeps M_TXN_BATCH_GET at LATEST.
  rig.store2.reset_calls();
  let rpc_before = rig.client.remote_rpc_cnt();
  let single = coord.batch_get_at(&[&k1], LATEST, None).await?;
  assert_eq!(single, vec![Some(b"v1".to_vec())]);
  assert_eq!(rig.client.remote_rpc_cnt(), rpc_before + 1);
  assert_eq!(rig.store2.calls_for(ShardId(1))[0].ts, (u64::MAX, u32::MAX));

  // 3. > MAX_BATCH_GET_KEYS across two shards on same owner chunks into 2 RPCs.
  rig.store2.reset_calls();
  let s1_bulk = find_shard_keys(&rig.client, ShardId(1), "b1", 2500, now_ms)?;
  let s2_bulk = find_shard_keys(&rig.client, ShardId(2), "b2", 2500, now_ms)?;
  rig.store2.seed(ShardId(1), &s1_bulk[2499], b"tail1");
  rig.store2.seed(ShardId(2), &s2_bulk[2499], b"tail2");
  let mut refs: Vec<&[u8]> = Vec::with_capacity(5000);
  refs.extend(s1_bulk.iter().map(Vec::as_slice));
  refs.extend(s2_bulk.iter().map(Vec::as_slice));
  let rpc_before = rig.client.remote_rpc_cnt();
  let bulk_got = coord.batch_get_at(&refs, LATEST, None).await?;
  assert_eq!(bulk_got.len(), 5000);
  assert_eq!(bulk_got[2499], Some(b"tail1".to_vec()));
  assert_eq!(bulk_got[4999], Some(b"tail2".to_vec()));
  assert_eq!(rig.client.remote_rpc_cnt(), rpc_before + 2);
  Ok(())
}

#[hio::test]
async fn wave2_partial_stale_epoch_falls_back_only_affected_shard() -> Result<(), Box<dyn Error>> {
  let rig = setup_3shard_rig(false).await?;
  let coord = rig.coord();
  let now_ms = rig.now.get();
  let k1 = find_shard_keys(&rig.client, ShardId(1), "p1", 1, now_ms)?[0].clone();
  let k2 = find_shard_keys(&rig.client, ShardId(2), "p2", 1, now_ms)?[0].clone();
  rig.store2.seed(ShardId(1), &k1, b"v1");
  rig.store3.seed(ShardId(2), &k2, b"v2-new");
  rig.store2.set_fault(
    ShardId(2),
    ShardFault::StickyErr(KvRpcErr::StaleEpoch {
      shard: ShardId(2),
      expected: Epoch(2),
      hint_owner: Some(NodeId(3)),
    }),
  );
  let got = coord.batch_get_at(&[&k1, &k2], LATEST, None).await?;
  assert_eq!(got, vec![Some(b"v1".to_vec()), Some(b"v2-new".to_vec())]);
  // Shard 1 succeeded inside M_TXN_MULTI_BATCH_GET and was never re-fetched.
  assert_eq!(rig.store2.calls_for(ShardId(1)).len(), 1);
  assert_eq!(rig.store3.calls_for(ShardId(1)).len(), 0);
  assert_eq!(rig.store3.calls_for(ShardId(2)).len(), 1);
  Ok(())
}

#[hio::test]
async fn wave2_partial_not_held_invalidates_and_falls_back_only_affected_shard()
-> Result<(), Box<dyn Error>> {
  let rig = setup_3shard_rig(true).await?;
  let coord = rig.coord();
  let now_ms = rig.now.get();
  let k1 = find_shard_keys(&rig.client, ShardId(1), "nh1", 1, now_ms)?[0].clone();
  let k2 = find_shard_keys(&rig.client, ShardId(2), "nh2", 1, now_ms)?[0].clone();
  rig.store2.seed(ShardId(1), &k1, b"v1");
  rig.store3.seed(ShardId(2), &k2, b"v2-moved");
  rig.store2.set_fault(
    ShardId(2),
    ShardFault::StickyErr(KvRpcErr::NotHeld(ShardId(2))),
  );

  let moved_topo = build_topo(&[
    (0, NodeId(1), Epoch(1)),
    (1, NodeId(2), Epoch(1)),
    (2, NodeId(3), Epoch(2)),
  ])?;
  let cli_refresh = Rc::clone(&rig.client);
  let seen_shards = Rc::new(RefCell::new(Vec::new()));
  let seen_ref = Rc::clone(&seen_shards);
  let _refresh_task = spawn_local(async move {
    while let Some((req_id, shard)) = cli_refresh.next_topo_refresh().await {
      seen_ref.borrow_mut().push(shard);
      cli_refresh.finish_topo_refresh_snapshot(req_id, Some(moved_topo.snapshot()));
    }
  });

  let got = coord.batch_get_at(&[&k1, &k2], LATEST, None).await?;
  assert_eq!(got, vec![Some(b"v1".to_vec()), Some(b"v2-moved".to_vec())]);
  assert!(!seen_shards.borrow().contains(&ShardId(1)));
  assert!(seen_shards.borrow().contains(&ShardId(2)));
  assert_eq!(rig.store2.calls_for(ShardId(1)).len(), 1);
  assert_eq!(rig.store3.calls_for(ShardId(2)).len(), 1);
  rig.client.close_topo_refresh();
  Ok(())
}

#[hio::test]
async fn wave2_partial_lock_resolves_only_pending_keys_and_snapshot_too_old_bubbles()
-> Result<(), Box<dyn Error>> {
  let rig = setup_3shard_rig(false).await?;
  let coord = rig.coord();
  let now_ms = rig.now.get();
  let k1 = find_shard_keys(&rig.client, ShardId(1), "l1", 1, now_ms)?[0].clone();
  let s2_keys = find_shard_keys(&rig.client, ShardId(2), "l2", 2, now_ms)?;
  let (k2_lock, k2_ok) = (&s2_keys[0], &s2_keys[1]);
  rig.store2.seed(ShardId(1), &k1, b"v1");
  rig.store2.seed(ShardId(2), k2_lock, b"v2-unlocked");
  rig.store2.seed(ShardId(2), k2_ok, b"v2-ok");
  rig.store2.set_fault(
    ShardId(2),
    ShardFault::LockFirstKey {
      txn_id: 77,
      primary_key: k1.clone(),
    },
  );

  let got = coord
    .batch_get_at(&[&k1, k2_lock, k2_ok], LATEST, None)
    .await?;
  assert_eq!(
    got,
    vec![
      Some(b"v1".to_vec()),
      Some(b"v2-unlocked".to_vec()),
      Some(b"v2-ok".to_vec()),
    ]
  );
  // Shard 1 was queried once; shard 2 retried only k2_lock after unlocking.
  assert_eq!(rig.store2.calls_for(ShardId(1)).len(), 1);
  let s2_calls = rig.store2.calls_for(ShardId(2));
  assert_eq!(s2_calls.len(), 2);
  assert_eq!(s2_calls[1].keys, vec![k2_lock.clone()]);

  // KeyLocked on shard 2 backs off and retries only shard 2.
  rig.store2.reset_calls();
  rig
    .store2
    .set_fault(ShardId(2), ShardFault::OneShotErr(KvRpcErr::KeyLocked));
  let got2 = coord.batch_get_at(&[&k1, k2_ok], LATEST, None).await?;
  assert_eq!(got2, vec![Some(b"v1".to_vec()), Some(b"v2-ok".to_vec())]);
  assert_eq!(rig.store2.calls_for(ShardId(1)).len(), 1);
  assert_eq!(rig.store2.calls_for(ShardId(2)).len(), 2);

  // SnapshotTooOld on shard 2 surfaces immediately without retrying shard 1.
  rig.store2.reset_calls();
  rig
    .store2
    .set_fault(ShardId(2), ShardFault::OneShotErr(KvRpcErr::SnapshotTooOld));
  let err = coord.batch_get_at(&[&k1, k2_ok], LATEST, None).await;
  assert_eq!(err, Err(KvRpcErr::SnapshotTooOld));
  assert_eq!(rig.store2.calls_for(ShardId(1)).len(), 1);
  Ok(())
}

#[hio::test]
async fn wave2_whole_packet_transport_failure_invalidates_owner_and_falls_back()
-> Result<(), Box<dyn Error>> {
  let rig = setup_3shard_rig(true).await?;
  let coord = rig.coord();
  let now_ms = rig.now.get();
  let k1 = find_shard_keys(&rig.client, ShardId(1), "w1", 1, now_ms)?[0].clone();
  let k2 = find_shard_keys(&rig.client, ShardId(2), "w2", 1, now_ms)?[0].clone();
  rig.store3.seed(ShardId(1), &k1, b"v1-failover");
  rig.store3.seed(ShardId(2), &k2, b"v2-failover");

  // Drop NodeId(2) peer pool so M_TXN_MULTI_BATCH_GET fails at transport layer.
  let _ = rig.client.remove_peer(NodeId(2));
  let new_topo = build_topo(&[
    (0, NodeId(1), Epoch(1)),
    (1, NodeId(3), Epoch(2)),
    (2, NodeId(3), Epoch(2)),
  ])?;
  let cli_refresh = Rc::clone(&rig.client);
  let seen_shards = Rc::new(RefCell::new(Vec::new()));
  let seen_ref = Rc::clone(&seen_shards);
  let _refresh_task = spawn_local(async move {
    while let Some((req_id, shard)) = cli_refresh.next_topo_refresh().await {
      seen_ref.borrow_mut().push(shard);
      cli_refresh.finish_topo_refresh_snapshot(req_id, Some(new_topo.snapshot()));
    }
  });

  let got = coord.batch_get_at(&[&k1, &k2], LATEST, None).await?;
  assert_eq!(
    got,
    vec![Some(b"v1-failover".to_vec()), Some(b"v2-failover".to_vec())]
  );
  assert!(seen_shards.borrow().contains(&ShardId(1)));
  assert!(seen_shards.borrow().contains(&ShardId(2)));
  assert_eq!(rig.store3.calls_for(ShardId(1)).len(), 1);
  assert_eq!(rig.store3.calls_for(ShardId(2)).len(), 1);
  Ok(())
}
