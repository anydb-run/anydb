use core::cell::Cell;
use std::{collections::BTreeSet, rc::Rc, time::Duration};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView};
use anydb_kv_rpc::KvRpcClient;
use anydb_spi_kv::{KvErr, KvStore, KvTxn, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use anydb_srv::server::kv_adapter::{NodeKvBackend, NodeKvTxn, NodeLocalKv, RemoteKvStore};
use hio::{PlatDriver, spawn_local, time::sleep};
use hio_rpc::RpcClient;
use hlc_clock::HlcTs;

use super::support::{RemoteCluster, SHARD_CNT, all_fences};

type TestClient = Rc<KvRpcClient<PlatDriver, NodeLocalKv>>;

struct TestCtx {
  cluster: RemoteCluster,
  backend: NodeKvBackend,
  client: TestClient,
  fences: Vec<ShardFence>,
}

async fn start_ctx(tag: &str, client_node: NodeId) -> TestCtx {
  let cluster = RemoteCluster::start(tag).await;
  let router = ClusterRouter::new(client_node, SHARD_CNT, cluster.topo.borrow().clone()).unwrap();
  let client = Rc::new(KvRpcClient::new(
    router,
    NodeLocalKv::default(),
    Duration::from_secs(5),
    3,
  ));
  for n in &cluster.nodes {
    let conn = cluster.cli_ep.connect(n.addr).await.unwrap();
    client.add_peer(n.id, RpcClient::new(conn));
  }
  let backend = NodeKvBackend::remote(RemoteKvStore::new(Rc::clone(&client)).unwrap());
  let fences = all_fences(&backend);
  TestCtx {
    cluster,
    backend,
    client,
    fences,
  }
}

fn bare_backend() -> (NodeKvBackend, TestClient) {
  let router = ClusterRouter::new(NodeId(1), SHARD_CNT, TopoView::default()).unwrap();
  let client = Rc::new(KvRpcClient::new(
    router,
    NodeLocalKv::default(),
    Duration::from_secs(2),
    2,
  ));
  let backend = NodeKvBackend::remote(RemoteKvStore::new(Rc::clone(&client)).unwrap());
  (backend, client)
}

fn put_item(key: &[u8], val: &[u8]) -> WriteItem {
  WriteItem {
    key: key.to_vec(),
    op: WriteOp::Put(val.to_vec()),
    cond: WriteCond::None,
  }
}

async fn seed_one(ctx: &TestCtx, key: &[u8], val: &[u8]) -> HlcTs {
  let fence = ctx.backend.shard_fence(key).unwrap();
  ctx
    .backend
    .write_batch(&[fence], &[put_item(key, val)], None)
    .await
    .unwrap()
}

async fn seed_pairs(ctx: &TestCtx, key_li: &[Vec<u8>], val_li: &[Vec<u8>]) -> HlcTs {
  let item_li: Vec<WriteItem> = key_li
    .iter()
    .zip(val_li)
    .map(|(k, v)| put_item(k, v))
    .collect();
  ctx
    .backend
    .write_batch(&ctx.fences, &item_li, None)
    .await
    .unwrap()
}

async fn assert_backend_batch_rpc(
  ctx: &TestCtx,
  key_li: &[&[u8]],
  read_ts: Option<HlcTs>,
  expected_rpc: u64,
) -> Vec<Option<Vec<u8>>> {
  let before = ctx.client.remote_rpc_cnt();
  let res = ctx.backend.batch_get(key_li, read_ts, None).await.unwrap();
  assert_eq!(ctx.client.remote_rpc_cnt() - before, expected_rpc);
  res
}

fn to_ref_li(key_li: &[Vec<u8>]) -> Vec<&[u8]> {
  key_li.iter().map(Vec::as_slice).collect()
}

fn unique_shard_cnt(backend: &NodeKvBackend, key_li: &[&[u8]]) -> u64 {
  let shards: BTreeSet<ShardId> = key_li
    .iter()
    .filter_map(|k| backend.shard_fence(k).ok().map(|f| f.shard))
    .collect();
  u64::try_from(shards.len()).unwrap_or(u64::MAX)
}

fn sample_key_li(backend: &NodeKvBackend, prefix: &str, per_shard: usize) -> Vec<Vec<u8>> {
  let mut out = Vec::with_capacity(per_shard * SHARD_CNT as usize);
  for sid in 0..u64::from(SHARD_CNT) {
    let mut found = 0_usize;
    let mut seq = 0_u32;
    while found < per_shard {
      let key = format!("{prefix}:{sid}:{seq}").into_bytes();
      if backend.shard_fence(&key).unwrap().shard == ShardId(sid) {
        out.push(key);
        found += 1;
      }
      seq += 1;
      assert!(seq < 10_000, "no key found for shard {sid}");
    }
  }
  out
}

fn assert_distinct_buf(val_li: &[Option<Vec<u8>>]) {
  let ptr_li: Vec<usize> = val_li
    .iter()
    .filter_map(|v| v.as_ref().map(|b| b.as_ptr().addr()))
    .collect();
  for (i, &a) in ptr_li.iter().enumerate() {
    for &b in &ptr_li[i + 1..] {
      assert_ne!(a, b, "returned buffers must be independently owned");
    }
  }
}

fn verify_independent_mutation(res: &mut [Option<Vec<u8>>], base: &[u8]) {
  for (i, slot) in res.iter_mut().enumerate() {
    slot.as_mut().unwrap().push(b'0' + u8::try_from(i).unwrap());
  }
  for (i, slot) in res.iter().enumerate() {
    let mut want = base.to_vec();
    want.push(b'0' + u8::try_from(i).unwrap());
    assert_eq!(slot.as_deref(), Some(want.as_slice()));
  }
}

fn assert_unavailable_contains(err: KvErr, needle: &str) {
  match err {
    KvErr::Unavailable(msg) => {
      assert!(
        msg.contains(needle),
        "unexpected unavailable message: {msg}"
      );
    }
    other => panic!("expected Unavailable containing {needle}, got {other:?}"),
  }
}

async fn backend_batch_retry(
  backend: &NodeKvBackend,
  key_li: &[&[u8]],
  read_ts: Option<HlcTs>,
) -> Vec<Option<Vec<u8>>> {
  let mut attempts = 0_u32;
  loop {
    match backend.batch_get(key_li, read_ts, None).await {
      Ok(vals) => return vals,
      Err(KvErr::KeyLocked) => {
        attempts += 1;
        assert!(
          attempts < 200,
          "batch_get still KeyLocked after 200 attempts"
        );
        sleep(Duration::from_millis(2)).await;
      }
      Err(err) => panic!("batch_get failed: {err:?}"),
    }
  }
}

async fn txn_batch_retry(txn: &NodeKvTxn, key_li: &[&[u8]]) -> Vec<Option<Vec<u8>>> {
  let mut attempts = 0_u32;
  loop {
    match txn.batch_get(key_li, None).await {
      Ok(vals) => return vals,
      Err(KvErr::KeyLocked) => {
        attempts += 1;
        assert!(
          attempts < 200,
          "txn batch_get still KeyLocked after 200 attempts"
        );
        sleep(Duration::from_millis(2)).await;
      }
      Err(err) => panic!("txn batch_get failed: {err:?}"),
    }
  }
}

fn assert_sync_snapshot(
  observed: &[Option<Vec<u8>>],
  base_li: &[Vec<u8>],
  start: usize,
  end: usize,
) {
  let val_li: Vec<&[u8]> = (start..end)
    .map(|idx| observed[idx].as_deref().expect("key must be present"))
    .collect();
  let all_base = val_li
    .iter()
    .enumerate()
    .all(|(off, v)| *v == base_li[start + off].as_slice());
  let token = val_li[0];
  let all_sync = token.starts_with(b"sync:") && val_li.iter().all(|v| *v == token);
  assert!(
    all_base || all_sync,
    "snapshot mixed values across atomic multi-key commit: {val_li:?}"
  );
}

#[hio::test]
async fn batch_get_empty_deadline_single_and_local_paths() {
  let ctx = start_ctx("bg-a", NodeId(1)).await;
  let k_present = b"a:present".to_vec();
  let k_missing = b"a:missing".to_vec();
  let k_local_put = b"a:local-put".to_vec();
  let k_local_del = b"a:local-del".to_vec();
  let seed_ts = seed_one(&ctx, &k_present, b"present-val").await;
  let expired = Some(DeadlineMs::new(0));

  let before = ctx.client.remote_rpc_cnt();
  assert!(
    ctx
      .backend
      .batch_get(&[], None, None)
      .await
      .unwrap()
      .is_empty()
  );
  assert!(
    ctx
      .backend
      .batch_get(&[], Some(seed_ts), None)
      .await
      .unwrap()
      .is_empty()
  );
  assert_eq!(
    ctx
      .backend
      .batch_get(&[k_present.as_slice()], None, expired)
      .await
      .unwrap_err(),
    KvErr::LockTimeout
  );
  assert_eq!(
    ctx
      .backend
      .batch_get(&[k_present.as_slice()], Some(seed_ts), expired)
      .await
      .unwrap_err(),
    KvErr::LockTimeout
  );
  assert_eq!(ctx.client.remote_rpc_cnt(), before);

  // Single-shard unpinned reads (`read_ts = None`) take the unleased 1-RPC `LATEST` fast path.
  assert_eq!(
    assert_backend_batch_rpc(&ctx, &[k_present.as_slice()], None, 1).await,
    vec![Some(b"present-val".to_vec())]
  );
  assert_eq!(
    assert_backend_batch_rpc(&ctx, &[k_missing.as_slice()], None, 1).await,
    vec![None]
  );

  // Pinned reads (`read_ts = Some(seed_ts)`) take the 3-RPC leased path (register + batch_get + release).
  assert_eq!(
    assert_backend_batch_rpc(&ctx, &[k_present.as_slice()], Some(seed_ts), 3).await,
    vec![Some(b"present-val".to_vec())]
  );
  assert_eq!(
    assert_backend_batch_rpc(&ctx, &[k_missing.as_slice()], Some(seed_ts), 3).await,
    vec![None]
  );

  let tx = ctx.backend.begin(None).await.unwrap();
  let before = ctx.client.remote_rpc_cnt();
  assert!(tx.batch_get(&[], None).await.unwrap().is_empty());
  assert_eq!(
    tx.batch_get(&[k_present.as_slice()], expired)
      .await
      .unwrap_err(),
    KvErr::LockTimeout
  );
  assert_eq!(ctx.client.remote_rpc_cnt(), before);
  let before = ctx.client.remote_rpc_cnt();
  assert_eq!(
    tx.batch_get(&[k_present.as_slice()], None).await.unwrap(),
    vec![Some(b"present-val".to_vec())]
  );
  assert_eq!(ctx.client.remote_rpc_cnt() - before, 2);
  let f_miss = ctx.backend.shard_fence(&k_missing);
  let f_pres = ctx.backend.shard_fence(&k_present);
  assert!(f_miss.is_ok() && f_pres.is_ok());
  let same_shard = f_miss.ok().map(|f| f.shard) == f_pres.ok().map(|f| f.shard);
  let before = ctx.client.remote_rpc_cnt();
  assert_eq!(
    tx.batch_get(&[k_missing.as_slice()], None).await.unwrap(),
    vec![None]
  );
  assert_eq!(
    ctx.client.remote_rpc_cnt() - before,
    if same_shard { 1 } else { 2 }
  );
  tx.rollback().await.unwrap();

  let mut tx_local = ctx.backend.begin(None).await.unwrap();
  tx_local.put(k_local_put.clone(), b"lp".to_vec()).unwrap();
  tx_local.delete(k_local_del.clone()).unwrap();
  let before = ctx.client.remote_rpc_cnt();
  assert_eq!(
    tx_local
      .batch_get(&[k_local_put.as_slice()], None)
      .await
      .unwrap(),
    vec![Some(b"lp".to_vec())]
  );
  assert_eq!(
    tx_local
      .batch_get(&[k_local_del.as_slice()], None)
      .await
      .unwrap(),
    vec![None]
  );
  assert_eq!(ctx.client.remote_rpc_cnt(), before);
  tx_local.rollback().await.unwrap();
}

#[hio::test]
async fn batch_get_unique_multi_shard_order_buffers_and_rpc_count() {
  let ctx = start_ctx("bg-b", NodeId(1)).await;
  let key_li = sample_key_li(&ctx.backend, "uniq", 3);
  assert_eq!(key_li.len(), 24);
  let mut seen_shard = vec![false; SHARD_CNT as usize];
  for key in &key_li {
    let shard = ctx.backend.shard_fence(key).unwrap().shard;
    seen_shard[usize::try_from(shard.0).unwrap()] = true;
  }
  assert!(seen_shard.iter().all(|&v| v));
  let val_li: Vec<Vec<u8>> = (0..key_li.len())
    .map(|i| format!("uniq:{i:03}").into_bytes())
    .collect();
  let seed_ts = seed_pairs(&ctx, &key_li, &val_li).await;
  let ref_li = to_ref_li(&key_li);
  let expected: Vec<Option<Vec<u8>>> = val_li.iter().map(|v| Some(v.clone())).collect();

  let shard_cnt = u64::from(SHARD_CNT);
  let mut res = assert_backend_batch_rpc(&ctx, &ref_li, None, shard_cnt * 3).await;
  assert_eq!(res, expected);
  assert_distinct_buf(&res);
  res[0].as_mut().unwrap().push(b'X');
  assert_eq!(res[1].as_deref(), Some(val_li[1].as_slice()));
  let mut want0 = val_li[0].clone();
  want0.push(b'X');
  assert_eq!(res[0].as_deref(), Some(want0.as_slice()));

  let res_leased = assert_backend_batch_rpc(&ctx, &ref_li, Some(seed_ts), shard_cnt * 3).await;
  assert_eq!(res_leased, expected);
  assert_distinct_buf(&res_leased);

  let tx = ctx.backend.begin(None).await.unwrap();
  let before = ctx.client.remote_rpc_cnt();
  let res_tx = tx.batch_get(&ref_li, None).await.unwrap();
  assert_eq!(ctx.client.remote_rpc_cnt() - before, shard_cnt * 2);
  assert_eq!(res_tx, expected);
  assert_distinct_buf(&res_tx);
  let before = ctx.client.remote_rpc_cnt();
  assert_eq!(tx.batch_get(&ref_li, None).await, Ok(expected));
  assert_eq!(ctx.client.remote_rpc_cnt() - before, shard_cnt);
  tx.rollback().await.unwrap();
}

#[hio::test]
async fn batch_get_all_duplicate_single_rpc_and_distinct_buffers() {
  let ctx = start_ctx("bg-c", NodeId(1)).await;
  let key = b"dup:key".to_vec();
  let seed_ts = seed_one(&ctx, &key, b"dup-val").await;
  let key_ref_li = [
    key.as_slice(),
    key.as_slice(),
    key.as_slice(),
    key.as_slice(),
  ];
  let want_base = b"dup-val".to_vec();

  let mut res = assert_backend_batch_rpc(&ctx, &key_ref_li, None, 1).await;
  assert_eq!(res, vec![Some(want_base.clone()); 4]);
  assert_distinct_buf(&res);
  verify_independent_mutation(&mut res, &want_base);

  let mut res_leased = assert_backend_batch_rpc(&ctx, &key_ref_li, Some(seed_ts), 3).await;
  assert_eq!(res_leased, vec![Some(want_base.clone()); 4]);
  assert_distinct_buf(&res_leased);
  verify_independent_mutation(&mut res_leased, &want_base);

  let tx = ctx.backend.begin(None).await.unwrap();
  let before = ctx.client.remote_rpc_cnt();
  let mut res_tx = tx.batch_get(&key_ref_li, None).await.unwrap();
  assert_eq!(ctx.client.remote_rpc_cnt() - before, 2);
  assert_eq!(res_tx, vec![Some(want_base.clone()); 4]);
  assert_distinct_buf(&res_tx);
  verify_independent_mutation(&mut res_tx, &want_base);
  tx.rollback().await.unwrap();
}

#[hio::test]
async fn batch_get_mixed_present_missing_duplicates() {
  let ctx = start_ctx("bg-d", NodeId(1)).await;
  let k1 = b"mix:k1".to_vec();
  let k2 = b"mix:k2".to_vec();
  let miss1 = b"mix:miss1".to_vec();
  let miss2 = b"mix:miss2".to_vec();
  seed_one(&ctx, &k1, b"v1").await;
  let seed_ts = seed_one(&ctx, &k2, b"v2").await;
  let key_ref_li = [
    k1.as_slice(),
    miss1.as_slice(),
    k2.as_slice(),
    miss1.as_slice(),
    k1.as_slice(),
    miss2.as_slice(),
    k2.as_slice(),
  ];
  let expected = vec![
    Some(b"v1".to_vec()),
    None,
    Some(b"v2".to_vec()),
    None,
    Some(b"v1".to_vec()),
    None,
    Some(b"v2".to_vec()),
  ];

  let mix_shards = unique_shard_cnt(&ctx.backend, &key_ref_li);
  let mix_latest_rpc = if mix_shards <= 1 { 1 } else { mix_shards * 3 };
  let res = assert_backend_batch_rpc(&ctx, &key_ref_li, None, mix_latest_rpc).await;
  assert_eq!(res, expected);
  assert_distinct_buf(&res);

  let res_leased = assert_backend_batch_rpc(&ctx, &key_ref_li, Some(seed_ts), mix_shards * 3).await;
  assert_eq!(res_leased, expected);
  assert_distinct_buf(&res_leased);

  let tx = ctx.backend.begin(None).await.unwrap();
  let before = ctx.client.remote_rpc_cnt();
  let res_tx = tx.batch_get(&key_ref_li, None).await.unwrap();
  assert_eq!(ctx.client.remote_rpc_cnt() - before, mix_shards * 2);
  assert_eq!(res_tx, expected);
  assert_distinct_buf(&res_tx);
  tx.rollback().await.unwrap();
}

#[hio::test]
async fn txn_batch_get_local_write_overlay_and_all_local_zero_rpc() {
  let ctx = start_ctx("bg-e", NodeId(1)).await;
  let k_ov = b"ov:remote".to_vec();
  let k_del = b"ov:del".to_vec();
  let k_new = b"ov:new".to_vec();
  let k_lmiss = b"ov:local-missing".to_vec();
  let k_r1 = b"ov:r1".to_vec();
  let k_r2 = b"ov:r2".to_vec();
  let k_rmiss = b"ov:remote-missing".to_vec();
  seed_one(&ctx, &k_ov, b"remote-ov").await;
  seed_one(&ctx, &k_del, b"remote-del").await;
  seed_one(&ctx, &k_r1, b"remote-r1").await;
  seed_one(&ctx, &k_r2, b"remote-r2").await;

  let mut tx = ctx.backend.begin(None).await.unwrap();
  tx.put(k_ov.clone(), b"local-ov".to_vec()).unwrap();
  tx.put(k_new.clone(), b"local-new".to_vec()).unwrap();
  tx.delete(k_del.clone()).unwrap();
  tx.delete(k_lmiss.clone()).unwrap();

  let all_local_ref_li = [
    k_ov.as_slice(),
    k_ov.as_slice(),
    k_new.as_slice(),
    k_del.as_slice(),
    k_lmiss.as_slice(),
  ];
  let before = ctx.client.remote_rpc_cnt();
  let res_local = tx.batch_get(&all_local_ref_li, None).await.unwrap();
  assert_eq!(ctx.client.remote_rpc_cnt(), before);
  assert_eq!(
    res_local,
    vec![
      Some(b"local-ov".to_vec()),
      Some(b"local-ov".to_vec()),
      Some(b"local-new".to_vec()),
      None,
      None
    ]
  );

  let mixed_ref_li = [
    k_ov.as_slice(),
    k_r1.as_slice(),
    k_new.as_slice(),
    k_r1.as_slice(),
    k_del.as_slice(),
    k_rmiss.as_slice(),
    k_ov.as_slice(),
    k_r2.as_slice(),
  ];
  let remote_shards = unique_shard_cnt(
    &ctx.backend,
    &[k_r1.as_slice(), k_rmiss.as_slice(), k_r2.as_slice()],
  );
  let before = ctx.client.remote_rpc_cnt();
  let res_mixed = tx.batch_get(&mixed_ref_li, None).await.unwrap();
  assert_eq!(ctx.client.remote_rpc_cnt() - before, remote_shards * 2);
  assert_eq!(
    res_mixed,
    vec![
      Some(b"local-ov".to_vec()),
      Some(b"remote-r1".to_vec()),
      Some(b"local-new".to_vec()),
      Some(b"remote-r1".to_vec()),
      None,
      None,
      Some(b"local-ov".to_vec()),
      Some(b"remote-r2".to_vec())
    ]
  );
  tx.rollback().await.unwrap();
}

#[hio::test]
async fn batch_get_128_unique_expanded_256_snapshot_consistency() {
  let ctx = start_ctx("bg-f", NodeId(1)).await;
  let unique_cnt = 128_usize;
  let mut unique_key_li = Vec::with_capacity(unique_cnt);
  let mut base_val_li = Vec::with_capacity(unique_cnt);
  for idx in 0..unique_cnt {
    unique_key_li.push(format!("big:{idx:04}").into_bytes());
    base_val_li.push(format!("base:{idx:04}").into_bytes());
  }
  let item_li: Vec<WriteItem> = unique_key_li
    .iter()
    .zip(&base_val_li)
    .map(|(k, v)| put_item(k, v))
    .collect();
  let ts0 = ctx
    .backend
    .write_batch(&ctx.fences, &item_li, None)
    .await
    .unwrap();

  let mut slot_key_idx = Vec::with_capacity(256);
  slot_key_idx.extend(0..128_usize);
  slot_key_idx.extend(64..128_usize);
  slot_key_idx.extend(96..128_usize);
  slot_key_idx.extend(96..128_usize);
  assert_eq!(slot_key_idx.len(), 256);
  let key_ref_li: Vec<&[u8]> = slot_key_idx
    .iter()
    .map(|&idx| unique_key_li[idx].as_slice())
    .collect();
  let expected_base: Vec<Option<Vec<u8>>> = slot_key_idx
    .iter()
    .map(|&idx| Some(base_val_li[idx].clone()))
    .collect();

  let batch_shards = unique_shard_cnt(&ctx.backend, &key_ref_li);
  assert!(batch_shards > 1);
  let res = assert_backend_batch_rpc(&ctx, &key_ref_li, None, batch_shards * 3).await;
  assert_eq!(res, expected_base);
  assert_distinct_buf(&res);

  let res_leased = assert_backend_batch_rpc(&ctx, &key_ref_li, Some(ts0), batch_shards * 3).await;
  assert_eq!(res_leased, expected_base);
  assert_distinct_buf(&res_leased);

  let tx = ctx.backend.begin(None).await.unwrap();
  let before = ctx.client.remote_rpc_cnt();
  let res_tx = tx.batch_get(&key_ref_li, None).await.unwrap();
  assert_eq!(ctx.client.remote_rpc_cnt() - before, batch_shards * 2);
  assert_eq!(res_tx, expected_base);
  assert_distinct_buf(&res_tx);
  tx.rollback().await.unwrap();

  // Updates committed after ts0 stay invisible to Some(ts0) and an earlier txn snapshot.
  let tx_pin = ctx.backend.begin(None).await.unwrap();
  let upd_item_li: Vec<WriteItem> = unique_key_li[..8]
    .iter()
    .enumerate()
    .map(|(i, k)| {
      let val = format!("upd:{i:04}").into_bytes();
      put_item(k, &val)
    })
    .collect();
  ctx
    .backend
    .write_batch(&ctx.fences, &upd_item_li, None)
    .await
    .unwrap();
  let res_hist = assert_backend_batch_rpc(&ctx, &key_ref_li, Some(ts0), batch_shards * 3).await;
  assert_eq!(res_hist, expected_base);
  let res_tx_pin = tx_pin.batch_get(&key_ref_li, None).await.unwrap();
  assert_eq!(res_tx_pin, expected_base);
  tx_pin.rollback().await.unwrap();

  let done = Rc::new(Cell::new(false));
  let done_w = Rc::clone(&done);
  let writer_backend = ctx.backend.clone();
  let writer_fence_li = ctx.fences.clone();
  let writer_key_li = unique_key_li[16..24].to_vec();
  let writer = spawn_local(async move {
    let mut seq = 1_u32;
    while !done_w.get() {
      let token = format!("sync:{seq:03}").into_bytes();
      let item_li: Vec<WriteItem> = writer_key_li.iter().map(|k| put_item(k, &token)).collect();
      let _ = writer_backend
        .write_batch(&writer_fence_li, &item_li, None)
        .await;
      seq = seq.wrapping_add(1);
    }
  });

  for _ in 0..20 {
    let res_now = backend_batch_retry(&ctx.backend, &key_ref_li, None).await;
    assert_sync_snapshot(&res_now, &base_val_li, 16, 24);
    let tx_now = ctx.backend.begin(None).await.unwrap();
    let res_tx_now = txn_batch_retry(&tx_now, &key_ref_li).await;
    assert_sync_snapshot(&res_tx_now, &base_val_li, 16, 24);
    tx_now.rollback().await.unwrap();
  }
  done.set(true);
  writer.await.unwrap();
}

#[hio::test]
async fn batch_get_routing_failure_bare_topology() {
  let (backend, client) = bare_backend();
  let single: [&[u8]; 1] = [b"bare:single"];
  let multi: [&[u8]; 3] = [b"bare:a", b"bare:b", b"bare:c"];
  for keys in [&single[..], &multi[..]] {
    let err = backend.batch_get(keys, None, None).await.unwrap_err();
    assert_unavailable_contains(err, "no active node");
  }
  assert_eq!(client.remote_rpc_cnt(), 0);

  let tx = backend.begin(None).await.unwrap();
  for keys in [&single[..], &multi[..]] {
    let err = tx.batch_get(keys, None).await.unwrap_err();
    assert_unavailable_contains(err, "no active node");
  }
  assert_eq!(client.remote_rpc_cnt(), 0);
  tx.rollback().await.unwrap();
}

#[hio::test]
async fn batch_get_routing_failure_prefix_override_positions() {
  let ctx = start_ctx("bg-g", NodeId(1)).await;
  let good_key_li = sample_key_li(&ctx.backend, "rf", 3);
  assert_eq!(good_key_li.len(), 24);
  let good_val_li: Vec<Vec<u8>> = (0..good_key_li.len())
    .map(|i| format!("rf:{i:03}").into_bytes())
    .collect();
  seed_pairs(&ctx, &good_key_li, &good_val_li).await;

  let bad_key = b"bad:route:key".to_vec();
  let bad_prefix = b"bad:route:".to_vec();
  let delta = {
    let mut topo = ctx.cluster.topo.borrow_mut();
    let ver = topo.ver();
    topo
      .set_prefix_override_at_ver(
        bad_prefix,
        ShardId(0),
        OwnerOverride {
          owner: NodeId(99),
          epoch: Epoch(2),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        ver,
      )
      .unwrap()
  };
  assert!(ctx.client.apply_delta(&delta).unwrap());

  let err = ctx
    .backend
    .batch_get(&[bad_key.as_slice()], None, None)
    .await
    .unwrap_err();
  assert_unavailable_contains(err, "not routable");

  for pos in [0_usize, 12, 24] {
    let mut batch_key_li = good_key_li.clone();
    batch_key_li.insert(pos, bad_key.clone());
    let ref_li = to_ref_li(&batch_key_li);
    let err = ctx
      .backend
      .batch_get(&ref_li, None, None)
      .await
      .unwrap_err();
    assert_unavailable_contains(err, "not routable");

    let tx = ctx.backend.begin(None).await.unwrap();
    let err = tx.batch_get(&ref_li, None).await.unwrap_err();
    assert_unavailable_contains(err, "not routable");
    tx.rollback().await.unwrap();

    let mut tx_shadow = ctx.backend.begin(None).await.unwrap();
    tx_shadow.put(bad_key.clone(), b"shadow".to_vec()).unwrap();
    let good_shards = unique_shard_cnt(&ctx.backend, &to_ref_li(&good_key_li));
    let before = ctx.client.remote_rpc_cnt();
    let res = tx_shadow.batch_get(&ref_li, None).await.unwrap();
    assert_eq!(ctx.client.remote_rpc_cnt() - before, good_shards * 2);
    let mut expected: Vec<Option<Vec<u8>>> = good_val_li.iter().map(|v| Some(v.clone())).collect();
    expected.insert(pos, Some(b"shadow".to_vec()));
    assert_eq!(res, expected);
    let before = ctx.client.remote_rpc_cnt();
    let single = tx_shadow
      .batch_get(&[bad_key.as_slice()], None)
      .await
      .unwrap();
    assert_eq!(single, vec![Some(b"shadow".to_vec())]);
    assert_eq!(ctx.client.remote_rpc_cnt(), before);
    tx_shadow.rollback().await.unwrap();
  }
}
