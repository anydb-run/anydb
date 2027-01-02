//! Production-driven regression tests for bounded EC GC scheduling (`IF262`).

use core::{cell::Cell, time::Duration};
use std::{error::Error, fs, net::SocketAddr, rc::Rc, time::Instant};

use anydb_net::Shutdown;
use anydb_obj_pool::DEFAULT_HOT_CHUNK_BYTE;
use anydb_obj_server::PeerObjClient;
use anydb_spi_obj::{
  CodecKind, ListPageReq, ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond, StreamPutInit,
};
use anydb_srv::server::{ListenerHandle, node::boot_node_obj, obj_adapter::NodeObjStore};
use hio::{PlatDriver, Runtime, time::sleep};
use hio_rpc::RpcClient;

use crate::common::{
  NodePorts, bind_client_ep, bulk_peer, make_local_ec_cfg_with_ports, obj_addr, unique_dir,
};

type TestResult = Result<(), Box<dyn Error>>;

fn raw_absent() -> PutCond {
  PutCond::if_absent().with_codec(CodecKind::Raw)
}

async fn drive_shard_cnt(drv: &PeerObjClient<PlatDriver>, frag: &str) -> usize {
  let mut cursor = None;
  let mut total = 0_usize;
  loop {
    let page = drv
      .list_page(&ListPageReq {
        prefix: "p".into(),
        start_after: cursor,
        limit: 256,
      })
      .await
      .expect("list drive shards");
    total += page
      .item_li
      .iter()
      .filter(|m| m.key.as_str().contains(frag))
      .count();
    if !page.truncated {
      return total;
    }
    let Some(next) = page.next_cursor else {
      return total;
    };
    cursor = Some(next);
  }
}

async fn drive_pair(peer: SocketAddr) -> (PeerObjClient<PlatDriver>, PeerObjClient<PlatDriver>) {
  let ep = bind_client_ep(12);
  let rpc = RpcClient::new(ep.connect(obj_addr(peer)).await.expect("connect obj rpc"));
  let timeout = Duration::from_secs(3);
  let d0 = bulk_peer(rpc.clone(), 0, timeout);
  let d1 = bulk_peer(rpc, 1, timeout);
  (d0, d1)
}

async fn put_aborted_stream(store: &NodeObjStore, key: &ObjKey) {
  let mut init = StreamPutInit::new(key.clone(), raw_absent());
  init.chunk_byte = DEFAULT_HOT_CHUNK_BYTE;
  // Exceed the 4-chunk stream pipeline window so at least chunk 0 reaches the
  // data drives before the trailing chunk yields `ObjErr::Cancelled`.
  let remaining = Rc::new(Cell::new(5_usize));
  let remaining_ref = Rc::clone(&remaining);
  let res = store
    .put_stream(init, || {
      let remaining_ref = Rc::clone(&remaining_ref);
      let left = remaining_ref.get();
      if left > 0 {
        remaining_ref.set(left - 1);
      }
      async move {
        if left > 0 {
          Ok(Some(vec![0x6B_u8; DEFAULT_HOT_CHUNK_BYTE]))
        } else {
          Err(ObjErr::Cancelled)
        }
      }
    })
    .await;
  assert!(
    matches!(res, Err(ObjErr::Cancelled)),
    "aborted stream input failure must surface cancelled, got {res:?}"
  );
}

async fn wait_until_orphans_gone(
  d0: &PeerObjClient<PlatDriver>,
  d1: &PeerObjClient<PlatDriver>,
  frag: &str,
) -> TestResult {
  let deadline = Instant::now() + Duration::from_secs(30);
  loop {
    let left = drive_shard_cnt(d0, frag).await + drive_shard_cnt(d1, frag).await;
    if left == 0 {
      return Ok(());
    }
    assert!(
      Instant::now() < deadline,
      "production GC loop did not reclaim orphan shards for `{frag}` within 30s, left={left}"
    );
    sleep(Duration::from_millis(50)).await;
  }
}

async fn join_handles(handles: Vec<ListenerHandle>) -> TestResult {
  for handle in handles {
    handle
      .await
      .map_err(|err| format!("background task join failed: {err}"))??;
  }
  Ok(())
}

#[test]
fn if262_prod_boot_gc_reclaims_orphans_and_keeps_live_shards() -> TestResult {
  let dir = unique_dir("if262_prod_boot");
  let mut ports = NodePorts::alloc(false);
  let peer = ports.peer;
  let (cfg, roles) = make_local_ec_cfg_with_ports(&dir, &ports, 1, 1);
  let handoff = ports.take_handoff();

  let res = Runtime::new()?.block_on(Box::pin(async move {
    let stop = Shutdown::new();
    handoff.release();
    let (obj_opt, handles) = boot_node_obj(&cfg, roles, 0, &stop).await?;
    let obj = obj_opt.ok_or("expected local EC pool store")?;
    let NodeObjStore::Pool(pool, _) = &obj else {
      return Err("expected NodeObjStore::Pool for EC boot".into());
    };
    assert!(
      !pool.has_gc_cursor(),
      "fresh production pool must start with an idle GC cursor"
    );

    let live_key = ObjKey::parse("if262-prod/live")?;
    let live_data = vec![0x5A_u8; 20 * 1024];
    obj.put(&live_key, &live_data, raw_absent()).await?;

    let orphan_key = ObjKey::parse("if262-prod/aborted-stream")?;
    put_aborted_stream(&obj, &orphan_key).await;

    let (d0, d1) = drive_pair(peer).await;
    let live_d0_before = drive_shard_cnt(&d0, live_key.as_str()).await;
    let live_d1_before = drive_shard_cnt(&d1, live_key.as_str()).await;
    assert!(
      live_d0_before > 0 && live_d1_before > 0,
      "live EC object must write shards across both drives"
    );
    let orphan_before = drive_shard_cnt(&d0, orphan_key.as_str()).await
      + drive_shard_cnt(&d1, orphan_key.as_str()).await;
    assert!(
      orphan_before > 0,
      "aborted stream must leave orphan shards before production GC runs"
    );

    // The production scheduler must reclaim the orphan without any test-driven GC call.
    wait_until_orphans_gone(&d0, &d1, orphan_key.as_str()).await?;

    assert_eq!(
      drive_shard_cnt(&d0, live_key.as_str()).await,
      live_d0_before,
      "production GC must not delete live shards on drive 0"
    );
    assert_eq!(
      drive_shard_cnt(&d1, live_key.as_str()).await,
      live_d1_before,
      "production GC must not delete live shards on drive 1"
    );
    assert_eq!(obj.get(&live_key).await?.data, live_data);

    stop.trigger();
    join_handles(handles).await?;
    Ok(())
  }));
  let _ = fs::remove_dir_all(&dir);
  res
}

#[test]
fn if262_prod_reopen_gc_resumes_and_stops_cleanly() -> TestResult {
  let dir = unique_dir("if262_prod_reopen");
  let mut ports = NodePorts::alloc(false);
  let peer = ports.peer;
  let (cfg, roles) = make_local_ec_cfg_with_ports(&dir, &ports, 1, 1);
  let orphan_key = ObjKey::parse("if262-prod/reopen-orphan")?;

  let first_handoff = ports.take_handoff();
  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    first_handoff.release();
    let (obj_opt, handles) = boot_node_obj(&cfg, roles, 0, &stop).await?;
    let obj = obj_opt.ok_or("expected local EC pool store")?;
    put_aborted_stream(&obj, &orphan_key).await;
    stop.trigger();
    join_handles(handles).await?;
    Ok::<(), Box<dyn Error>>(())
  }))?;

  ports.rebind_handoff();
  let second_handoff = ports.take_handoff();
  let res = Runtime::new()?.block_on(Box::pin(async move {
    let stop = Shutdown::new();
    second_handoff.release();
    let (obj_opt, handles) = boot_node_obj(&cfg, roles, 0, &stop).await?;
    let obj = obj_opt.ok_or("expected reopened EC pool store")?;
    let (d0, d1) = drive_pair(peer).await;

    // The aborted stream intent persisted across the restart and the reopened pool
    // must drain it through the production scheduler.
    let orphan_before = drive_shard_cnt(&d0, orphan_key.as_str()).await
      + drive_shard_cnt(&d1, orphan_key.as_str()).await;
    assert!(
      orphan_before > 0,
      "reopened pool must still see orphan shards from the aborted stream"
    );
    wait_until_orphans_gone(&d0, &d1, orphan_key.as_str()).await?;
    assert!(matches!(obj.head(&orphan_key).await, Err(ObjErr::NotFound)));

    stop.trigger();
    join_handles(handles).await?;
    Ok(())
  }));
  let _ = fs::remove_dir_all(&dir);
  res
}
