//! In-memory sealed pack volume object store used by `os2_02_pack_e2e_test`.

use core::{cell::Cell, future::Future};
use std::rc::Rc;

use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PackSealResult, PackWriteItem, PackedNeedleRef, PutCond, RangeSpec, StreamGetReq,
  StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use crc32c_simd::crc32c;

const VOLUME_MAGIC: &[u8; 8] = b"PKVOL001";
const VOLUME_HDR_LEN: usize = 16;
const NEEDLE_HDR_LEN: usize = 16;

fn inc(c: &Rc<Cell<u64>>) {
  c.set(c.get() + 1);
}

fn corrupt(expected: u32, actual: u32) -> ObjErr {
  ObjErr::Corrupt { expected, actual }
}

/// Single-core `!Send` in-memory object store supporting sealed pack volumes.
#[derive(Clone, Default)]
pub struct PackMemObjStore {
  pub inner: MemObjStore,
  pub puts: Rc<Cell<u64>>,
  pub packed_batch_puts: Rc<Cell<u64>>,
  pub needle_gets: Rc<Cell<u64>>,
  pub needle_range_reads: Rc<Cell<u64>>,
  pub full_gets: Rc<Cell<u64>>,
  pub compacts: Rc<Cell<u64>>,
  pub deletes: Rc<Cell<u64>>,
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
  while off + NEEDLE_HDR_LEN <= raw.len() {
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

impl PackMemObjStore {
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

impl ObjStore for PackMemObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    inc(&self.puts);
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    inc(&self.full_gets);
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
      inc(&self.deletes);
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
    inc(&self.packed_batch_puts);
    let raw: Vec<(u64, &[u8])> = items.iter().map(|it| (it.blob_id, it.data)).collect();
    let (buf, live, needles) = build_volume(pack_id, &raw);
    let meta = self.inner.put(key, &buf, cond).await?;
    let seal = PackSealResult {
      meta,
      pack_id,
      live_bytes: live,
      needles,
    };
    Ok(seal)
  }

  async fn get_packed_needle_at(
    &self,
    key: &ObjKey,
    needle: PackedNeedleRef,
  ) -> ObjResult<Vec<u8>> {
    inc(&self.needle_gets);
    self.read_needle(key, needle).await
  }

  async fn range_read_packed_needle_at(
    &self,
    key: &ObjKey,
    needle: PackedNeedleRef,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    inc(&self.needle_range_reads);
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
    inc(&self.compacts);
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
    let refs: Vec<(u64, &[u8])> = payloads.iter().map(|(id, d)| (*id, d.as_slice())).collect();
    let (buf, live, needles) = build_volume(new_pack_id, &refs);
    let meta = self.inner.put(new_key, &buf, cond).await?;
    let _ = self.inner.delete(old_key, DeleteCond::any()).await;
    let seal = PackSealResult {
      meta,
      pack_id: new_pack_id,
      live_bytes: live,
      needles,
    };
    Ok(Some(seal))
  }
}

impl ObjStreamStore for PackMemObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    inc(&self.puts);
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
