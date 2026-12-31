//! Verifies S3 gateway live storage stat delta emissions across `PUT`, dedup `CopyObject`,
//! failed conditional writes, unversioned overwrites, `DELETE`, and aborted pack needles.

mod common;
#[path = "common/pack_intent.rs"]
mod pack_intent;
#[path = "os2_02_pack_e2e/pack_store.rs"]
mod pack_store;

use core::{cell::RefCell, error::Error, future::Future, mem};
use std::{net::SocketAddr, rc::Rc};

use anydb_mock_kv::MemKvStore;
use anydb_net::Shutdown;
use anydb_s3_gateway::{S3GatewayCfg, S3Store, bind_s3_gateway};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStorageStats,
  ObjStore, ObjStreamStore, PackSealResult, PackWriteItem, PackedNeedleRef, PutCond, RangeSpec,
  StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{EngineMask, Epoch};
use anydb_tenant::TenantPlane;
use common::{HttpResp, send_signed, setup_tenant_owner};
use hio::{Runtime, spawn_local};
use pack_intent::expire_retired_pack_intents;
use pack_store::PackMemObjStore;

#[derive(Clone, Default)]
struct RecordingPackStore {
  inner: PackMemObjStore,
  pack_deltas: Rc<RefCell<Vec<(i64, i64)>>>,
  blob_deltas: Rc<RefCell<Vec<(i64, i64)>>>,
  stats: Rc<RefCell<ObjStorageStats>>,
  pack_needles: Rc<RefCell<Vec<(String, u64, u64)>>>,
}

fn apply_signed(base: u64, delta: i64) -> u64 {
  if delta >= 0 {
    base.saturating_add(delta as u64)
  } else {
    base.saturating_sub(delta.unsigned_abs())
  }
}

type DeltaPairLi = (Vec<(i64, i64)>, Vec<(i64, i64)>);

impl RecordingPackStore {
  fn stats(&self) -> ObjStorageStats {
    *self.stats.borrow()
  }

  fn take_deltas(&self) -> DeltaPairLi {
    (
      mem::take(&mut *self.pack_deltas.borrow_mut()),
      mem::take(&mut *self.blob_deltas.borrow_mut()),
    )
  }
}

impl ObjStore for RecordingPackStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let removed = self.inner.delete(key, cond).await?;
    if removed {
      let mut packs = self.pack_needles.borrow_mut();
      if let Some(pos) = packs.iter().position(|(k, ..)| k == key.as_str()) {
        let (_, total, live) = packs.swap_remove(pos);
        let mut st = self.stats.borrow_mut();
        st.pack_total_bytes = st.pack_total_bytes.saturating_sub(total);
        st.pack_live_bytes = st.pack_live_bytes.saturating_sub(live);
      }
    }
    Ok(removed)
  }

  async fn delete_empty_pack(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let removed = self.inner.delete(key, cond).await?;
    if removed {
      let mut packs = self.pack_needles.borrow_mut();
      if let Some(pos) = packs.iter().position(|(k, ..)| k == key.as_str()) {
        let (_, total, _) = packs.swap_remove(pos);
        let mut st = self.stats.borrow_mut();
        st.pack_total_bytes = st.pack_total_bytes.saturating_sub(total);
      }
    }
    Ok(removed)
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }

  async fn put_packed_batch(
    &self,
    key: &ObjKey,
    pack_id: u64,
    items: &[PackWriteItem<'_>],
    cond: PutCond,
  ) -> ObjResult<PackSealResult> {
    let seal = self
      .inner
      .put_packed_batch(key, pack_id, items, cond)
      .await?;
    let mut st = self.stats.borrow_mut();
    st.pack_total_bytes = st.pack_total_bytes.saturating_add(seal.meta.size_byte);
    st.pack_live_bytes = st.pack_live_bytes.saturating_add(seal.live_bytes);
    self.pack_needles.borrow_mut().push((
      key.as_str().to_owned(),
      seal.meta.size_byte,
      seal.live_bytes,
    ));
    Ok(seal)
  }

  async fn get_packed_needle_at(
    &self,
    key: &ObjKey,
    needle: PackedNeedleRef,
  ) -> ObjResult<Vec<u8>> {
    self.inner.get_packed_needle_at(key, needle).await
  }

  async fn range_read_packed_needle_at(
    &self,
    key: &ObjKey,
    needle: PackedNeedleRef,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    self
      .inner
      .range_read_packed_needle_at(key, needle, range)
      .await
  }

  async fn compact_packed_volume(
    &self,
    old_key: &ObjKey,
    new_key: &ObjKey,
    new_pack_id: u64,
    live_blob_ids: &[u64],
    cond: PutCond,
  ) -> ObjResult<Option<PackSealResult>> {
    self
      .inner
      .compact_packed_volume(old_key, new_key, new_pack_id, live_blob_ids, cond)
      .await
  }

  fn record_pack_stat_delta(&self, total_delta: i64, live_delta: i64) {
    self
      .pack_deltas
      .borrow_mut()
      .push((total_delta, live_delta));
    let mut st = self.stats.borrow_mut();
    st.pack_total_bytes = apply_signed(st.pack_total_bytes, total_delta);
    st.pack_live_bytes = apply_signed(st.pack_live_bytes, live_delta);
  }

  fn record_blob_ref_delta(&self, logical_delta: i64, unique_delta: i64) {
    self
      .blob_deltas
      .borrow_mut()
      .push((logical_delta, unique_delta));
    let mut st = self.stats.borrow_mut();
    st.dedup_logical_bytes = apply_signed(st.dedup_logical_bytes, logical_delta);
    st.dedup_unique_bytes = apply_signed(st.dedup_unique_bytes, unique_delta);
  }

  fn storage_stats(&self) -> ObjStorageStats {
    *self.stats.borrow()
  }
}

impl ObjStreamStore for RecordingPackStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

async fn req(
  addr: SocketAddr,
  method: &str,
  path: &str,
  creds: (&str, &[u8]),
  hdrs: &[(&str, &str)],
  body: &[u8],
) -> HttpResp {
  let host = addr.to_string();
  send_signed((addr, &host), method, path, creds, hdrs, body).await
}

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[test]
fn s11_s3_gateway_emits_exact_pack_and_blob_ref_deltas_on_commit_only() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let obj = RecordingPackStore::default();
    let plane = TenantPlane::new(kv.clone())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let (_, _, ak, sk) = setup_tenant_owner(&plane, "s11t", "s11t", b"s11-secret").await;
    drop(plane);

    let cfg = S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: None,
      ..S3GatewayCfg::default()
    };
    let stop = Shutdown::new();
    let bound = bind_s3_gateway(
      "127.0.0.1:0".parse()?,
      kv.clone(),
      obj.clone(),
      cfg,
      stop.clone(),
    )?;
    bound.store().set_pack_batch_cfg(64 * 1024, 1);
    let addr = bound.local_addr()?;
    let srv = spawn_local(async move {
      let _ = bound.serve().await;
    });
    let creds = (ak.as_str(), sk.as_slice());

    assert_eq!(req(addr, "PUT", "/s11b", creds, &[], b"").await.status, 200);

    // 1. Packed PUT (30_000 B) commits one BlobEntry (logical +30k, unique +30k) and one pack needle.
    let body_a = vec![0x11_u8; 30_000];
    assert_eq!(
      req(addr, "PUT", "/s11b/a.bin", creds, &[], &body_a)
        .await
        .status,
      200
    );
    let (pd1, bd1) = obj.take_deltas();
    assert!(pd1.is_empty(), "pack seal must not emit extra pack deltas");
    assert_eq!(bd1, vec![(30_000, 30_000)]);
    let st1 = obj.stats();
    assert_eq!(st1.pack_live_bytes, 30_000);
    assert_eq!(st1.dedup_logical_bytes, 30_000);
    assert_eq!(st1.dedup_unique_bytes, 30_000);

    // 2. Zero-copy CopyObject increments logical bytes without inflating unique or pack live bytes.
    assert_eq!(
      req(
        addr,
        "PUT",
        "/s11b/b.bin",
        creds,
        &[("x-amz-copy-source", "/s11b/a.bin")],
        b"",
      )
      .await
      .status,
      200
    );
    let (pd2, bd2) = obj.take_deltas();
    assert!(pd2.is_empty());
    assert_eq!(bd2, vec![(30_000, 0)]);
    let st2 = obj.stats();
    assert_eq!(st2.pack_live_bytes, 30_000);
    assert_eq!(st2.dedup_logical_bytes, 60_000);
    assert_eq!(st2.dedup_unique_bytes, 30_000);

    // 3. Failed conditional PUT (If-None-Match: *) must emit zero deltas and leave stats unchanged.
    assert_eq!(
      req(
        addr,
        "PUT",
        "/s11b/a.bin",
        creds,
        &[("if-none-match", "*")],
        &vec![0x22_u8; 24_000],
      )
      .await
      .status,
      412
    );
    let (pd3, bd3) = obj.take_deltas();
    assert!(pd3.is_empty());
    assert!(bd3.is_empty());
    assert_eq!(obj.stats(), st2);

    // 4. Unversioned overwrite of a.bin with 24_000 B decrements ref_cnt on a.bin's old blob (2->1)
    //    and creates a new 24_000 B packed blob.
    let body_a2 = vec![0x33_u8; 24_000];
    assert_eq!(
      req(addr, "PUT", "/s11b/a.bin", creds, &[], &body_a2)
        .await
        .status,
      200
    );
    let (pd4, bd4) = obj.take_deltas();
    assert!(pd4.is_empty());
    assert_eq!(bd4, vec![(-30_000 + 24_000, 24_000)]);
    let st4 = obj.stats();
    assert_eq!(st4.pack_live_bytes, 54_000);
    assert_eq!(st4.dedup_logical_bytes, 54_000);
    assert_eq!(st4.dedup_unique_bytes, 54_000);

    // 5. Deleting b.bin frees the last reference to the 30_000 B packed needle and its empty pack.
    assert_eq!(
      req(addr, "DELETE", "/s11b/b.bin", creds, &[], b"")
        .await
        .status,
      204
    );
    let (pd5, bd5) = obj.take_deltas();
    assert_eq!(pd5, vec![(0, -30_000)]);
    assert_eq!(bd5, vec![(-30_000, -30_000)]);
    let st5 = obj.stats();
    assert_eq!(st5.pack_live_bytes, 24_000);
    assert!(st5.pack_total_bytes > 0);
    assert_eq!(st5.dedup_logical_bytes, 24_000);
    assert_eq!(st5.dedup_unique_bytes, 24_000);

    // 6. Large (> 1 MiB) object PUT + zero-copy CopyObject + DELETE tracks dedup logical vs unique.
    let large = vec![0x44_u8; 1_200_000];
    assert_eq!(
      req(addr, "PUT", "/s11b/large.bin", creds, &[], &large)
        .await
        .status,
      200
    );
    assert_eq!(
      req(
        addr,
        "PUT",
        "/s11b/large_copy.bin",
        creds,
        &[("x-amz-copy-source", "/s11b/large.bin")],
        b"",
      )
      .await
      .status,
      200
    );
    let st6 = obj.stats();
    assert_eq!(st6.pack_live_bytes, 24_000);
    assert_eq!(st6.dedup_logical_bytes, 24_000 + 2_400_000);
    assert_eq!(st6.dedup_unique_bytes, 24_000 + 1_200_000);

    // 7. Deleting remaining objects returns all pack and dedup counters cleanly to zero.
    assert_eq!(
      req(addr, "DELETE", "/s11b/a.bin", creds, &[], b"")
        .await
        .status,
      204
    );
    assert_eq!(
      req(addr, "DELETE", "/s11b/large.bin", creds, &[], b"")
        .await
        .status,
      204
    );
    assert_eq!(
      req(addr, "DELETE", "/s11b/large_copy.bin", creds, &[], b"")
        .await
        .status,
      204
    );
    expire_retired_pack_intents(&kv).await;
    let sweeper = S3Store::new(kv.clone(), obj.clone())?;
    sweeper.flush_retired_packs().await?;
    assert_eq!(obj.stats(), ObjStorageStats::default());

    // 8. Aborted packed needle release decrements pack_live_bytes after KV commit.
    let store = S3Store::new(kv.clone(), obj.clone())?;
    store.set_pack_batch_cfg(64 * 1024, 1);
    let packed = store
      .submit_packed_needle(99_901, vec![0x55_u8; 20_000])
      .await?;
    let anydb_s3_gateway::PackSubmitResult::Packed { pack_id, .. } = packed else {
      return Err("expected packed result".into());
    };
    assert_eq!(obj.stats().pack_live_bytes, 20_000);
    store.release_packed_needle(Some((pack_id, 20_000))).await;
    expire_retired_pack_intents(&kv).await;
    store.flush_retired_packs().await?;
    assert_eq!(obj.stats(), ObjStorageStats::default());

    stop.trigger();
    let _ = srv.await;
    Ok(())
  }))
}
