use core::{cell::Cell, error::Error, time::Duration};
use std::{fs, rc::Rc};

use anydb_mock_obj::conformance::{
  verify_obj_store, verify_obj_stream_store, verify_small_obj_limit,
};
use anydb_net::Shutdown;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_pool::DEFAULT_HOT_CHUNK_BYTE;
use anydb_obj_server::PeerObjClient;
use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, DeleteCond, ListPageReq, ObjErr, ObjKey, ObjResult, ObjStore,
  ObjStreamStore, PutCond, StreamGetReq, StreamPutInit,
};
use anydb_srv::server::{
  node::boot_node_obj,
  obj_adapter::{LocalDiskObj, NodeObjStore},
};
use hio::{PlatDriver, Runtime};
use hio_rpc::RpcClient;

use crate::common::{
  NodePorts, bind_client_ep, bulk_peer, connect_pool_cli, make_local_ec_cfg_with_ports, obj_addr,
  unique_dir,
};

type TestResult = Result<(), Box<dyn Error>>;

#[test]
fn if198_local_disk_and_ec_pool_match_obj_and_stream_conformance() -> TestResult {
  let disk_dir = unique_dir("if198_disk");
  let pool_dir = unique_dir("if198_pool");
  let remote_pool_dir = unique_dir("if198_rpool");
  let mut pool_ports = NodePorts::alloc(false);
  let (pool_cfg, roles) = make_local_ec_cfg_with_ports(&pool_dir, &pool_ports, 1, 1);
  let mut remote_ports = NodePorts::alloc(false);
  let remote_peer_base = remote_ports.peer;
  let (remote_pool_cfg, remote_roles) =
    make_local_ec_cfg_with_ports(&remote_pool_dir, &remote_ports, 1, 1);
  // Both pools boot inline, so each handoff is released right before its own boot while
  // the other pool keeps its ports bound throughout the conformance runs.
  let pool_handoff = pool_ports.take_handoff();
  let remote_handoff = remote_ports.take_handoff();

  Runtime::new()?.block_on(Box::pin(async {
    let disk = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(disk_dir.clone())).await?);
    verify_obj_store(&disk).await.map_err(String::from)?;
    verify_small_obj_limit(&disk).await.map_err(String::from)?;
    verify_obj_stream_store(&disk).await.map_err(String::from)?;

    let stop = Shutdown::new();
    pool_handoff.release();
    let (obj_opt, handles) = boot_node_obj(&pool_cfg, roles, 0, &stop).await?;
    let pool_store = obj_opt.ok_or("Pool NodeObjStore")?;
    verify_obj_store(&pool_store).await.map_err(String::from)?;
    verify_obj_stream_store(&pool_store)
      .await
      .map_err(String::from)?;
    stop.trigger();
    for h in handles {
      let _ = h.await;
    }

    let r_stop = Shutdown::new();
    remote_handoff.release();
    let (_r_obj_opt, r_handles) = boot_node_obj(&remote_pool_cfg, remote_roles, 0, &r_stop).await?;
    let ep = bind_client_ep(14);
    let remote_pool = connect_pool_cli(&ep, remote_peer_base).await;
    verify_obj_store(&remote_pool).await.map_err(String::from)?;
    verify_small_obj_limit(&remote_pool)
      .await
      .map_err(String::from)?;
    verify_obj_stream_store(&remote_pool)
      .await
      .map_err(String::from)?;
    r_stop.trigger();
    for h in r_handles {
      let _ = h.await;
    }
    Ok::<(), Box<dyn Error>>(())
  }))?;

  for d in [disk_dir, pool_dir, remote_pool_dir] {
    let _ = fs::remove_dir_all(&d);
  }
  Ok(())
}

async fn list_drive_shards(drv: &PeerObjClient<PlatDriver>, frag: &str) -> ObjResult<Vec<ObjKey>> {
  let mut out = Vec::new();
  let mut cursor = None;
  loop {
    let page = drv
      .list_page(&ListPageReq {
        prefix: "p".into(),
        start_after: cursor,
        limit: 128,
      })
      .await?;
    for m in page.item_li {
      if m.key.as_str().contains(frag) {
        out.push(m.key);
      }
    }
    if !page.truncated || page.next_cursor.is_none() {
      return Ok(out);
    }
    cursor = page.next_cursor;
  }
}

async fn wait_drive_shards(
  drv: &PeerObjClient<PlatDriver>,
  frag: &str,
  min_cnt: usize,
) -> ObjResult<usize> {
  for _ in 0..400 {
    let cnt = list_drive_shards(drv, frag).await?.len();
    if cnt >= min_cnt {
      return Ok(cnt);
    }
    hio_exec::sleep(Duration::from_millis(5)).await;
  }
  Ok(list_drive_shards(drv, frag).await?.len())
}

async fn check_adapter_streaming_backpressure<S: ObjStore + ObjStreamStore>(
  store: &S,
  d0: &PeerObjClient<PlatDriver>,
  d1: &PeerObjClient<PlatDriver>,
  tag: &str,
) -> TestResult {
  let step_byte = 128 * 1024_usize;
  let total_len = DEFAULT_HOT_CHUNK_BYTE * 2 + 16 * 1024;
  let payload: Vec<u8> = (0..total_len).map(|i| ((i * 13 + 7) % 251) as u8).collect();
  let key = ObjKey::parse(&format!("zq1_02/{tag}-early"))?;

  let cursor = Rc::new(Cell::new(0_usize));
  let saw_early = Rc::new(Cell::new(false));
  let mut init = StreamPutInit::new(key.clone(), PutCond::if_absent().with_codec(CodecKind::Raw));
  init.chunk_byte = step_byte;
  init.max_inflight = 2;
  init.checksum_alg = ChecksumAlg::Crc32c;

  let c_ref = Rc::clone(&cursor);
  let early_ref = Rc::clone(&saw_early);
  let meta = store
    .put_stream(init, || {
      let cur = c_ref.get();
      let early_ref = Rc::clone(&early_ref);
      let piece = if cur >= payload.len() {
        None
      } else {
        let end = (cur + step_byte).min(payload.len());
        c_ref.set(end);
        Some(payload[cur..end].to_vec())
      };
      let key = key.clone();
      async move {
        if cur == DEFAULT_HOT_CHUNK_BYTE * 2 {
          let landed = wait_drive_shards(d0, key.as_str(), 1).await?;
          assert!(
            landed >= 1,
            "{tag}: expected >= 1 flushed chunk before final piece, got {landed}"
          );
          assert!(
            matches!(store.head(&key).await, Err(ObjErr::NotFound)),
            "{tag}: uncommitted stream must not be visible before EOF"
          );
          early_ref.set(true);
        }
        Ok(piece)
      }
    })
    .await?;
  assert!(saw_early.get());
  assert_eq!(meta.size_byte, total_len as u64);

  // Read back full payload and verify byte equality.
  let mut got_bytes = Vec::with_capacity(total_len);
  let mut get_req = StreamGetReq::new(key.clone());
  get_req.chunk_byte = step_byte;
  get_req.max_inflight = 2;
  let read_len = store
    .get_stream(get_req, |chunk| {
      got_bytes.extend_from_slice(&chunk);
      async { Ok(()) }
    })
    .await?;
  assert_eq!(read_len, total_len as u64);
  assert_eq!(got_bytes, payload);

  // Cancel after chunk 0 flushed: catalog stays NotFound.
  let cancel_key = ObjKey::parse(&format!("zq1_02/{tag}-cancel"))?;
  let mut cancel_init = StreamPutInit::new(
    cancel_key.clone(),
    PutCond::if_absent().with_codec(CodecKind::Raw),
  );
  cancel_init.chunk_byte = step_byte;
  cancel_init.max_inflight = 2;
  let cancel_cur = Rc::new(Cell::new(0_usize));
  let cc_ref = Rc::clone(&cancel_cur);
  let cancel_res = store
    .put_stream(cancel_init, || {
      let cur = cc_ref.get();
      cc_ref.set(cur + step_byte);
      let cancel_key = cancel_key.clone();
      async move {
        if cur == DEFAULT_HOT_CHUNK_BYTE {
          let landed = wait_drive_shards(d0, cancel_key.as_str(), 1).await?;
          assert_eq!(landed, 1, "{tag}: chunk 0 must land before cancel");
          return Err(ObjErr::Cancelled);
        }
        Ok(Some(vec![0xAB_u8; step_byte]))
      }
    })
    .await;
  assert!(matches!(cancel_res, Err(ObjErr::Cancelled)));
  assert!(matches!(
    store.head(&cancel_key).await,
    Err(ObjErr::NotFound)
  ));

  // Deleting chunk 2 (`chunk_idx = 2` -> compact `"c1/"`) shards on both drives proves chunk-0
  // cancel never prefetches chunk 2.
  let frag_c2 = format!("c1/{}/", key.as_str());
  let mut deleted_c2 = 0_usize;
  for drv in [d0, d1] {
    for sk in list_drive_shards(drv, &frag_c2).await? {
      assert!(drv.delete(&sk, DeleteCond::any()).await?);
      deleted_c2 += 1;
    }
  }
  assert!(
    deleted_c2 > 0,
    "{tag}: expected chunk 2 shards ({frag_c2}) before chunk-0 cancel"
  );
  let mut cancel_get = StreamGetReq::new(key);
  cancel_get.chunk_byte = DEFAULT_HOT_CHUNK_BYTE / 2;
  cancel_get.max_inflight = 2;
  let seen = Rc::new(Cell::new(0_usize));
  let seen_ref = Rc::clone(&seen);
  let stop_res = store
    .get_stream(cancel_get, |chunk| {
      assert_eq!(chunk.len(), DEFAULT_HOT_CHUNK_BYTE / 2);
      seen_ref.set(seen_ref.get() + 1);
      async { Err(ObjErr::Cancelled) }
    })
    .await;
  assert!(
    matches!(stop_res, Err(ObjErr::Cancelled)),
    "{tag}: chunk-0 cancel must return Cancelled without reading deleted chunk 2, got {stop_res:?}"
  );
  assert_eq!(seen.get(), 1);

  // Slow consumer: pause on the first delivered chunk and drop the tail chunk shards while the
  // callback is still running. A bounded streaming adapter reads the tail only after the callback
  // returns, so the read must fail instead of succeeding from a fully prefetched payload.
  let slow_key = ObjKey::parse(&format!("zq1_02/{tag}-slow-get"))?;
  let slow_len = DEFAULT_HOT_CHUNK_BYTE * 8;
  let slow_payload: Vec<u8> = (0..slow_len).map(|i| ((i * 29 + 11) % 251) as u8).collect();
  store
    .put(
      &slow_key,
      &slow_payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await?;
  // Tail chunk is chunk 7 (`chunk_idx = 7` -> compact `"c6/"`).
  let frag_tail = format!("c6/{}/", slow_key.as_str());
  let tail_d0 = list_drive_shards(d0, &frag_tail).await?;
  let tail_d1 = list_drive_shards(d1, &frag_tail).await?;
  assert!(
    !tail_d0.is_empty() || !tail_d1.is_empty(),
    "{tag}: expected tail chunk shards before slow-consumer read"
  );
  let slow_seen = Rc::new(Cell::new(0_usize));
  let slow_delivered = Rc::new(Cell::new(0_usize));
  let slow_seen_ref = Rc::clone(&slow_seen);
  let slow_delivered_ref = Rc::clone(&slow_delivered);
  let mut slow_req = StreamGetReq::new(slow_key);
  slow_req.chunk_byte = DEFAULT_HOT_CHUNK_BYTE;
  slow_req.max_inflight = 1;
  let slow_res = store
    .get_stream(slow_req, |chunk| {
      let idx = slow_seen_ref.get();
      slow_seen_ref.set(idx + 1);
      slow_delivered_ref.set(slow_delivered_ref.get() + chunk.len());
      let delete_tail = idx == 0;
      let tail_d0_ref = &tail_d0;
      let tail_d1_ref = &tail_d1;
      async move {
        if delete_tail {
          // Give any speculative prefetch a chance to run before the tail disappears.
          hio_exec::sleep(Duration::from_millis(10)).await;
          for sk in tail_d0_ref {
            d0.delete(sk, DeleteCond::any()).await?;
          }
          for sk in tail_d1_ref {
            d1.delete(sk, DeleteCond::any()).await?;
          }
        }
        Ok(())
      }
    })
    .await;
  assert!(
    slow_res.is_err(),
    "{tag}: slow consumer must not prefetch the whole object before the first callback, got {slow_res:?}"
  );
  assert!(
    slow_delivered.get() >= DEFAULT_HOT_CHUNK_BYTE && slow_delivered.get() < slow_len,
    "{tag}: slow consumer received {} of {slow_len} bytes before missing tail",
    slow_delivered.get()
  );
  Ok(())
}

async fn check_overwrite_pin_and_corrupt_checksum<S: ObjStore + ObjStreamStore>(
  store: &S,
  d0: &PeerObjClient<PlatDriver>,
  tag: &str,
) -> TestResult {
  let total_len = DEFAULT_HOT_CHUNK_BYTE * 2 + 16 * 1024;
  let v1 = vec![0x11_u8; total_len];
  let v2 = vec![0x22_u8; DEFAULT_HOT_CHUNK_BYTE * 2 + 8 * 1024];
  let ov_key = ObjKey::parse(&format!("zq1_02/{tag}-overwrite-pin"))?;
  store
    .put(
      &ov_key,
      &v1,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await?;

  let mut got_v1 = Vec::with_capacity(v1.len());
  let overwrote = Rc::new(Cell::new(false));
  let mut ov_req = StreamGetReq::new(ov_key.clone());
  ov_req.chunk_byte = DEFAULT_HOT_CHUNK_BYTE / 2;
  ov_req.max_inflight = 2;
  let ov_key_ref = &ov_key;
  let v2_ref = &v2;
  let overwrote_ref = Rc::clone(&overwrote);
  let read_len = store
    .get_stream(ov_req, |chunk| {
      got_v1.extend_from_slice(&chunk);
      let did_overwrite = overwrote_ref.replace(true);
      async move {
        if !did_overwrite {
          store
            .put(
              ov_key_ref,
              v2_ref,
              PutCond::overwrite().with_codec(CodecKind::Raw),
            )
            .await?;
        }
        Ok(())
      }
    })
    .await?;
  assert!(overwrote.get());
  assert_eq!(read_len, v1.len() as u64);
  assert_eq!(got_v1, v1, "{tag}: pinned stream must not tear");
  assert_eq!(
    store.get(&ov_key).await?.data,
    v2,
    "{tag}: subsequent get must see overwritten version"
  );

  // Corrupt only the persisted end-of-object checksum in the catalog entry so every chunk
  // streams cleanly before end-of-object verification aborts delivery with `ObjErr::Corrupt`.
  let payload: Vec<u8> = (0..total_len).map(|i| ((i * 17 + 9) % 251) as u8).collect();
  let bad_key = ObjKey::parse(&format!("zq1_02/{tag}-corrupt-eof"))?;
  let meta = store
    .put(
      &bad_key,
      &payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await?;
  const OBJ_HEAD_LEN: usize = 73;
  let expected_crc = meta.checksum.value;
  let cat_key = ObjKey::parse(&format!("sys/pool/obj/{}", bad_key.as_str()))?;
  let mut raw = d0.get(&cat_key).await?.data;
  let body_len = raw
    .len()
    .checked_sub(4)
    .ok_or_else(|| format!("{tag}: catalog entry missing frame trailer"))?;
  assert!(
    body_len > OBJ_HEAD_LEN,
    "{tag}: unexpected catalog entry size {}",
    raw.len()
  );
  // `checksum_val` sits in the `icode` body after the 73-byte `RawObjHead` (`head_crc32c` stays valid).
  let crc_bytes = expected_crc.to_le_bytes();
  let rel_off = raw[OBJ_HEAD_LEN..body_len]
    .windows(4)
    .position(|w| w == crc_bytes)
    .ok_or_else(|| format!("{tag}: expected object checksum in catalog body"))?;
  let crc_off = OBJ_HEAD_LEN + rel_off;
  raw[crc_off] ^= 0x01;
  let tampered_crc = u32::from_le_bytes([
    raw[crc_off],
    raw[crc_off + 1],
    raw[crc_off + 2],
    raw[crc_off + 3],
  ]);
  let frame_crc = Checksum::crc32c(&raw[..body_len]).value.to_le_bytes();
  raw[body_len..].copy_from_slice(&frame_crc);
  d0.put(&cat_key, &raw, PutCond::overwrite()).await?;

  let mut corrupt_out = Vec::with_capacity(total_len);
  let mut corrupt_req = StreamGetReq::new(bad_key);
  corrupt_req.chunk_byte = DEFAULT_HOT_CHUNK_BYTE / 2;
  corrupt_req.max_inflight = 2;
  let corrupt_res = store
    .get_stream(corrupt_req, |chunk| {
      corrupt_out.extend_from_slice(&chunk);
      async { Ok(()) }
    })
    .await;
  assert!(
    matches!(
      corrupt_res,
      Err(ObjErr::Corrupt { expected, actual })
        if expected == tampered_crc && actual == expected_crc
    ),
    "{tag}: corrupted end-of-object checksum must abort get_stream with Corrupt({tampered_crc:#x}, {expected_crc:#x}), got {corrupt_res:?}"
  );
  assert_eq!(corrupt_out, payload);
  Ok(())
}

#[test]
fn if198_pool_adapters_stream_incrementally_and_stop_on_cancel() -> TestResult {
  let pool_dir = unique_dir("if198_zq1_02_pool");
  let remote_dir = unique_dir("if198_zq1_02_rpool");
  let mut pool_ports = NodePorts::alloc(false);
  let pool_peer = pool_ports.peer;
  let (pool_cfg, roles) = make_local_ec_cfg_with_ports(&pool_dir, &pool_ports, 1, 1);
  let mut remote_ports = NodePorts::alloc(false);
  let remote_peer = remote_ports.peer;
  let (remote_cfg, remote_roles) = make_local_ec_cfg_with_ports(&remote_dir, &remote_ports, 1, 1);
  let pool_handoff = pool_ports.take_handoff();
  let remote_handoff = remote_ports.take_handoff();

  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    pool_handoff.release();
    let (obj_opt, handles) = boot_node_obj(&pool_cfg, roles, 0, &stop).await?;
    let pool_store = obj_opt.ok_or("Pool NodeObjStore")?;
    let ep = bind_client_ep(15);
    let p_c0 = ep.connect(obj_addr(pool_peer)).await?;
    let p_d0: PeerObjClient<PlatDriver> =
      bulk_peer(RpcClient::new(p_c0), 0, Duration::from_secs(3));
    let p_c1 = ep.connect(obj_addr(pool_peer)).await?;
    let p_d1: PeerObjClient<PlatDriver> =
      bulk_peer(RpcClient::new(p_c1), 1, Duration::from_secs(3));
    check_adapter_streaming_backpressure(&pool_store, &p_d0, &p_d1, "node-pool").await?;
    let NodeObjStore::Pool(ref pool, _) = pool_store else {
      return Err("expected NodeObjStore::Pool".into());
    };
    let gc1 = pool.run_gc_pass(64).await?;
    let gc2 = pool.run_gc_pass(64).await?;
    assert_eq!(gc1.reclaimed_intents + gc2.reclaimed_intents, 1);
    assert_eq!(pool.run_gc_pass(64).await?.scanned, 0);
    assert!(
      list_drive_shards(&p_d0, "zq1_02/node-pool-cancel")
        .await?
        .is_empty()
    );
    assert!(
      list_drive_shards(&p_d1, "zq1_02/node-pool-cancel")
        .await?
        .is_empty()
    );
    check_overwrite_pin_and_corrupt_checksum(&pool_store, &p_d0, "node-pool").await?;
    stop.trigger();
    for h in handles {
      let _ = h.await;
    }

    let r_stop = Shutdown::new();
    remote_handoff.release();
    let (_r_obj_opt, r_handles) = boot_node_obj(&remote_cfg, remote_roles, 0, &r_stop).await?;
    let remote_pool = connect_pool_cli(&ep, remote_peer).await;
    let r_c0 = ep.connect(obj_addr(remote_peer)).await?;
    let r_d0: PeerObjClient<PlatDriver> =
      bulk_peer(RpcClient::new(r_c0), 0, Duration::from_secs(3));
    let r_c1 = ep.connect(obj_addr(remote_peer)).await?;
    let r_d1: PeerObjClient<PlatDriver> =
      bulk_peer(RpcClient::new(r_c1), 1, Duration::from_secs(3));
    check_adapter_streaming_backpressure(&remote_pool, &r_d0, &r_d1, "local-target-pool").await?;
    check_overwrite_pin_and_corrupt_checksum(&remote_pool, &r_d0, "local-target-pool").await?;
    r_stop.trigger();
    for h in r_handles {
      let _ = h.await;
    }
    Ok::<(), Box<dyn Error>>(())
  }))?;

  for d in [pool_dir, remote_dir] {
    let _ = fs::remove_dir_all(&d);
  }
  Ok(())
}
