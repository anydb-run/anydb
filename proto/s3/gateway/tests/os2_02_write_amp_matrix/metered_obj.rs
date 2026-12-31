//! Metered `ObjStore` + `ObjStreamStore` wrapper and gateway test harness for `OS2_02` matrix tests.

use core::{cell::RefCell, future::Future};
use std::{net::SocketAddr, rc::Rc};

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{
  ObjectCurrentRecord, PackCatalogRecord,
  key::{object_current_key, pack_catalog_key, pack_catalog_range},
};
use anydb_s3_gateway::{S3GatewayCfg, bind_s3_gateway};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PackSealResult, PackWriteItem, PackedNeedleRef, PutCond, RangeSpec, StreamGetReq,
  StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{EngineId, EngineMask, Epoch, TenantId};
use anydb_tenant::TenantPlane;
use crc32c_simd::crc32c;
use hio::spawn_local;

use super::metered_kv::MeteredKvStore;
use crate::common::{HttpResp, send_signed, setup_tenant_owner};

pub(crate) const VOLUME_MAGIC: &[u8; 8] = b"PKVOL001";
pub(crate) const VOLUME_HDR_LEN: usize = 16;
pub(crate) const NEEDLE_HDR_LEN: usize = 16;

fn corrupt(expected: u32, actual: u32) -> ObjErr {
  ObjErr::Corrupt { expected, actual }
}

#[derive(Default)]
pub(crate) struct ObjMeterState {
  pub(crate) put_calls: u64,
  pub(crate) put_bytes: u64,
  pub(crate) put_stream_calls: u64,
  pub(crate) stream_chunks: u64,
  pub(crate) stream_bytes: u64,
  pub(crate) max_stream_chunk: usize,
  pub(crate) packed_batch_calls: u64,
  pub(crate) packed_batch_needles: u64,
  pub(crate) packed_batch_wire_bytes: u64,
  pub(crate) packed_batch_live_bytes: u64,
  pub(crate) compacts: u64,
  pub(crate) deletes: u64,
  fail_next_compact: Option<ObjErr>,
}

/// Deterministic `!Send` metered object store supporting sealed pack volumes and stream chunk tracking.
#[derive(Clone, Default)]
pub(crate) struct MeteredPackObjStore {
  pub(crate) inner: MemObjStore,
  pub(crate) st: Rc<RefCell<ObjMeterState>>,
}

struct ParsedNeedle {
  blob_id: u64,
  crc: u32,
  payload_off: usize,
  len: usize,
}

fn build_volume(pack_id: u64, items: &[(u64, &[u8])]) -> (Vec<u8>, u64, Vec<PackedNeedleRef>) {
  let mut buf = Vec::new();
  buf.extend_from_slice(VOLUME_MAGIC);
  buf.extend_from_slice(&pack_id.to_be_bytes());
  let mut needles = Vec::with_capacity(items.len());
  let mut live = 0u64;
  for (blob_id, data) in items {
    let offset = buf.len() as u64;
    let len = data.len() as u32;
    buf.extend_from_slice(&blob_id.to_be_bytes());
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(&crc32c(data).to_be_bytes());
    buf.extend_from_slice(data);
    needles.push(PackedNeedleRef {
      blob_id: *blob_id,
      pack_id,
      offset,
      len,
    });
    live = live.saturating_add(data.len() as u64);
  }
  (buf, live, needles)
}

fn parse_volume(raw: &[u8]) -> ObjResult<Vec<ParsedNeedle>> {
  if raw.len() < VOLUME_HDR_LEN || &raw[..8] != VOLUME_MAGIC {
    return Err(corrupt(VOLUME_HDR_LEN as u32, raw.len() as u32));
  }
  let mut out = Vec::new();
  let mut off = VOLUME_HDR_LEN;
  while off < raw.len() {
    if off + NEEDLE_HDR_LEN > raw.len() {
      return Err(corrupt((off + NEEDLE_HDR_LEN) as u32, raw.len() as u32));
    }
    let blob_id = u64::from_be_bytes(raw[off..off + 8].try_into().unwrap_or_default());
    let len = u32::from_be_bytes(raw[off + 8..off + 12].try_into().unwrap_or_default()) as usize;
    let crc = u32::from_be_bytes(raw[off + 12..off + 16].try_into().unwrap_or_default());
    let payload_off = off + NEEDLE_HDR_LEN;
    if payload_off + len > raw.len() {
      return Err(corrupt(len as u32, (raw.len() - payload_off) as u32));
    }
    out.push(ParsedNeedle {
      blob_id,
      crc,
      payload_off,
      len,
    });
    off = payload_off + len;
  }
  Ok(out)
}

fn decode_needle(raw: &[u8], needle: PackedNeedleRef) -> ObjResult<Vec<u8>> {
  let expect = NEEDLE_HDR_LEN + needle.len as usize;
  if raw.len() != expect {
    return Err(corrupt(expect as u32, raw.len() as u32));
  }
  let blob_id = u64::from_be_bytes(raw[..8].try_into().unwrap_or_default());
  if blob_id != needle.blob_id {
    return Err(ObjErr::NotFound);
  }
  let len = u32::from_be_bytes(raw[8..12].try_into().unwrap_or_default());
  let crc = u32::from_be_bytes(raw[12..16].try_into().unwrap_or_default());
  if len != needle.len {
    return Err(corrupt(needle.len, len));
  }
  let payload = &raw[NEEDLE_HDR_LEN..];
  let actual = crc32c(payload);
  if actual != crc {
    return Err(corrupt(crc, actual));
  }
  Ok(payload.to_vec())
}

impl MeteredPackObjStore {
  pub(crate) fn reset_counters(&self) {
    let mut s = self.st.borrow_mut();
    s.put_calls = 0;
    s.put_bytes = 0;
    s.put_stream_calls = 0;
    s.stream_chunks = 0;
    s.stream_bytes = 0;
    s.max_stream_chunk = 0;
    s.packed_batch_calls = 0;
    s.packed_batch_needles = 0;
    s.packed_batch_wire_bytes = 0;
    s.packed_batch_live_bytes = 0;
    s.compacts = 0;
    s.deletes = 0;
  }

  pub(crate) fn fail_next_compact(&self, err: ObjErr) {
    self.st.borrow_mut().fail_next_compact = Some(err);
  }

  async fn read_needle(&self, key: &ObjKey, needle: PackedNeedleRef) -> ObjResult<Vec<u8>> {
    let len = u32::try_from(NEEDLE_HDR_LEN + needle.len as usize).expect("fits u32");
    let spec = RangeSpec {
      off: needle.offset,
      len,
    };
    let raw = self.inner.range_read(key, spec).await?;
    decode_needle(&raw, needle)
  }
}

impl ObjStore for MeteredPackObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    {
      let mut s = self.st.borrow_mut();
      s.put_calls += 1;
      s.put_bytes += data.len() as u64;
    }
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
      self.st.borrow_mut().deletes += 1;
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
    let raw: Vec<(u64, &[u8])> = items.iter().map(|it| (it.blob_id, it.data)).collect();
    let (buf, live, needles) = build_volume(pack_id, &raw);
    let meta = self.inner.put(key, &buf, cond).await?;
    {
      let mut s = self.st.borrow_mut();
      s.packed_batch_calls += 1;
      s.packed_batch_needles += items.len() as u64;
      s.packed_batch_wire_bytes += buf.len() as u64;
      s.packed_batch_live_bytes += live;
    }
    Ok(PackSealResult {
      meta,
      pack_id,
      live_bytes: live,
      needles,
    })
  }

  async fn get_packed_needle_at(
    &self,
    key: &ObjKey,
    needle: PackedNeedleRef,
  ) -> ObjResult<Vec<u8>> {
    self.read_needle(key, needle).await
  }

  async fn range_read_packed_needle_at(
    &self,
    key: &ObjKey,
    needle: PackedNeedleRef,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    let payload = self.read_needle(key, needle).await?;
    let (start, end) = range.resolve(payload.len() as u64)?;
    Ok(payload[start as usize..end as usize].to_vec())
  }

  async fn compact_packed_volume(
    &self,
    old_key: &ObjKey,
    new_key: &ObjKey,
    new_pack_id: u64,
    live_blob_ids: &[u64],
    cond: PutCond,
  ) -> ObjResult<Option<PackSealResult>> {
    if let Some(err) = self.st.borrow_mut().fail_next_compact.take() {
      return Err(err);
    }
    self.st.borrow_mut().compacts += 1;
    let old = self.inner.get(old_key).await?;
    let entries = parse_volume(&old.data)?;
    let mut payloads = Vec::with_capacity(live_blob_ids.len());
    for &blob_id in live_blob_ids {
      let Some(entry) = entries.iter().find(|e| e.blob_id == blob_id) else {
        return Err(ObjErr::NotFound);
      };
      let payload = &old.data[entry.payload_off..entry.payload_off + entry.len];
      let actual = crc32c(payload);
      if actual != entry.crc {
        return Err(corrupt(entry.crc, actual));
      }
      payloads.push((blob_id, payload.to_vec()));
    }
    if payloads.is_empty() {
      let _ = self.inner.delete(old_key, DeleteCond::any()).await;
      return Ok(None);
    }
    let refs: Vec<(u64, &[u8])> = payloads.iter().map(|(id, d)| (*id, d.as_slice())).collect();
    let (buf, live, needles) = build_volume(new_pack_id, &refs);
    let meta = self.inner.put(new_key, &buf, cond).await?;
    let _ = self.inner.delete(old_key, DeleteCond::any()).await;
    Ok(Some(PackSealResult {
      meta,
      pack_id: new_pack_id,
      live_bytes: live,
      needles,
    }))
  }
}

impl ObjStreamStore for MeteredPackObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.st.borrow_mut().put_stream_calls += 1;
    let next_cell = RefCell::new(next_chunk);
    let st = Rc::clone(&self.st);
    self
      .inner
      .put_stream(init, || {
        let fut = {
          let mut f = next_cell.borrow_mut();
          f()
        };
        let st = Rc::clone(&st);
        async move {
          let chunk = fut.await?;
          if let Some(ref buf) = chunk {
            let mut s = st.borrow_mut();
            s.stream_chunks += 1;
            s.stream_bytes += buf.len() as u64;
            s.max_stream_chunk = s.max_stream_chunk.max(buf.len());
          }
          Ok(chunk)
        }
      })
      .await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

pub(crate) fn make_payload(seed: u8, len: usize) -> Vec<u8> {
  (0..len)
    .map(|i| seed.wrapping_add((i % 251) as u8).wrapping_mul(37))
    .collect()
}

pub(crate) fn volume_key(pack_id: u64) -> ObjKey {
  ObjKey::parse(&format!("pack/{pack_id:016x}")).expect("pack volume key")
}

pub(crate) async fn load_cur(
  kv: &MeteredKvStore,
  bucket_id: u64,
  key: &str,
) -> ObjectCurrentRecord {
  let ck = object_current_key(bucket_id, key);
  let raw = kv.get(&ck, None, None).await.expect("kv").expect("row");
  icode::decode(&raw).expect("decode ObjectCurrentRecord")
}

pub(crate) async fn load_catalog(kv: &MeteredKvStore, pack_id: u64) -> Option<PackCatalogRecord> {
  let ck = pack_catalog_key(pack_id);
  let raw = kv.get(&ck, None, None).await.expect("kv");
  raw.map(|r| icode::decode(&r).expect("decode PackCatalogRecord"))
}

pub(crate) async fn scan_catalogs(kv: &MeteredKvStore) -> Vec<PackCatalogRecord> {
  let (start, end) = pack_catalog_range();
  let rows = kv
    .scan(&KeyRange::forward(start, end, 256), None, None)
    .await
    .expect("scan catalogs");
  rows
    .into_iter()
    .map(|p| icode::decode(&p.val).expect("decode catalog"))
    .collect()
}

pub(crate) async fn send(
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

pub(crate) async fn put(
  addr: SocketAddr,
  path: &str,
  creds: (&str, &[u8]),
  hdrs: &[(&str, &str)],
  body: &[u8],
) -> HttpResp {
  send(addr, "PUT", path, creds, hdrs, body).await
}

pub(crate) async fn get(addr: SocketAddr, path: &str, creds: (&str, &[u8])) -> HttpResp {
  send(addr, "GET", path, creds, &[], b"").await
}

pub(crate) async fn del(addr: SocketAddr, path: &str, creds: (&str, &[u8])) -> HttpResp {
  send(addr, "DELETE", path, creds, &[], b"").await
}

pub(crate) struct Harness {
  pub(crate) kv: MeteredKvStore,
  pub(crate) obj: MeteredPackObjStore,
  plane: TenantPlane<MeteredKvStore>,
  tid: TenantId,
  pub(crate) addr: SocketAddr,
  ak: String,
  sk: Vec<u8>,
  stop: Shutdown,
  srv: hio::JoinHandle<()>,
}

impl Harness {
  pub(crate) async fn start(
    name: &str,
    slug: &str,
    secret: &[u8],
    batch: Option<(usize, u64)>,
  ) -> Self {
    let raw_kv = MemKvStore::new();
    let kv = MeteredKvStore::new(raw_kv.clone());
    let obj = MeteredPackObjStore::default();
    let raw_plane = TenantPlane::new(raw_kv).expect("raw plane");
    raw_plane
      .bootstrap_root(EngineMask::ALL)
      .await
      .expect("root");
    let (tid, _sess, ak, sk) = setup_tenant_owner(&raw_plane, name, slug, secret).await;
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    let cfg = S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: None,
      ..S3GatewayCfg::default()
    };
    let stop = Shutdown::new();
    let bind_addr = "127.0.0.1:0".parse().expect("addr");
    let bound = bind_s3_gateway(bind_addr, kv.clone(), obj.clone(), cfg, stop.clone());
    let bound = bound.expect("bind");
    if let Some((target, ms)) = batch {
      bound.store().set_pack_batch_cfg(target, ms);
    }
    let addr = bound.local_addr().expect("local_addr");
    let srv = spawn_local(async move {
      let _ = bound.serve().await;
    });
    Self {
      kv,
      obj,
      plane,
      tid,
      addr,
      ak,
      sk,
      stop,
      srv,
    }
  }

  pub(crate) fn creds(&self) -> (&str, &[u8]) {
    (&self.ak, self.sk.as_slice())
  }

  pub(crate) fn spawn_put(&self, path: String, body: Vec<u8>) -> hio::JoinHandle<HttpResp> {
    let (addr, ak, sk) = (self.addr, self.ak.clone(), self.sk.clone());
    spawn_local(async move { put(addr, &path, (&ak, &sk), &[], &body).await })
  }

  pub(crate) async fn bucket(&self, bkt: &str) -> u64 {
    let path = format!("/{bkt}");
    let resp = put(self.addr, &path, self.creds(), &[], b"").await;
    assert_eq!(resp.status, 200, "create bucket {bkt} failed");
    let res = self
      .plane
      .resource_by_name(self.tid, "default", EngineId::S3.get(), bkt)
      .await
      .expect("res")
      .expect("bucket");
    res.resource_id
  }

  pub(crate) async fn shutdown(self) {
    self.stop.trigger();
    let _ = self.srv.await;
  }
}
