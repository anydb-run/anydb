//! Regression tests for `ObjHostAdapter` sidecar skipping, rich metadata, and streaming.

use std::{cell::Cell, mem::take, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjData, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;
use anydb_spi_worker::{
  ObjChunkSource, ObjGetExRes, ObjGetOpt, ObjHost, ObjHttpMeta, ObjListExOpt, ObjListOpt,
  ObjOnlyIf, ObjPutExOpt, WorkerResult,
};
use anydb_worker_host::{ObjHostAdapter, ObjR2Meta};

#[derive(Clone)]
struct CountingStore {
  inner: MemObjStore,
  head_cnt: Rc<Cell<usize>>,
  get_cnt: Rc<Cell<usize>>,
  range_read_cnt: Rc<Cell<usize>>,
  put_cnt: Rc<Cell<usize>>,
}

impl CountingStore {
  fn new(inner: MemObjStore) -> Self {
    Self {
      inner,
      head_cnt: Rc::new(Cell::new(0)),
      get_cnt: Rc::new(Cell::new(0)),
      range_read_cnt: Rc::new(Cell::new(0)),
      put_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn reset_counts(&self) {
    self.head_cnt.set(0);
    self.get_cnt.set(0);
    self.range_read_cnt.set(0);
    self.put_cnt.set(0);
  }
}

impl ObjStore for CountingStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.put_cnt.set(self.put_cnt.get() + 1);
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_cnt.set(self.get_cnt.get() + 1);
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.range_read_cnt.set(self.range_read_cnt.get() + 1);
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.head_cnt.set(self.head_cnt.get() + 1);
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

struct VecChunkSource {
  chunks: Vec<Vec<u8>>,
  idx: usize,
}

impl ObjChunkSource for VecChunkSource {
  async fn next_chunk(&mut self) -> WorkerResult<Vec<u8>> {
    if self.idx >= self.chunks.len() {
      return Ok(Vec::new());
    }
    let out = take(&mut self.chunks[self.idx]);
    self.idx += 1;
    Ok(out)
  }
}

#[hio::test]
async fn empty_metadata_skips_sidecar_put_and_cached_reads() {
  let store = CountingStore::new(MemObjStore::new());
  let clock = Rc::new(Cell::new(12_345_u64));
  let clock_ref = Rc::clone(&clock);
  let adapter = ObjHostAdapter::scoped(store.clone(), "tenant/9", false)
    .expect("scoped")
    .with_clock(move || clock_ref.get());

  // Plain put without custom/HTTP metadata writes only the object (1 put, 0 sidecar puts).
  store.reset_counts();
  let rich = adapter
    .put_ex("plain.bin", b"hello", ObjPutExOpt::default())
    .await
    .expect("put_ex")
    .expect("meta");
  assert_eq!(store.put_cnt.get(), 1);
  assert_eq!(rich.uploaded_ms, 12_345);

  // Subsequent head_ex/get_ex hit the metadata cache without reading `~r2meta/`.
  store.reset_counts();
  let head = adapter
    .head_ex("plain.bin")
    .await
    .expect("head_ex")
    .expect("exists");
  assert_eq!(head.uploaded_ms, 12_345);
  assert_eq!(store.head_cnt.get(), 1);
  assert_eq!(store.get_cnt.get(), 0);

  store.reset_counts();
  let get_res = adapter
    .get_ex(
      "plain.bin",
      ObjGetOpt {
        range: None,
        only_if: Some(ObjOnlyIf {
          uploaded_after_ms: Some(12_000),
          uploaded_before_ms: Some(13_000),
          ..ObjOnlyIf::default()
        }),
      },
    )
    .await
    .expect("get_ex");
  match get_res {
    ObjGetExRes::Inline { meta, data, .. } => {
      assert_eq!(meta.uploaded_ms, 12_345);
      assert_eq!(data, b"hello");
    }
    other => panic!("expected inline body, got {other:?}"),
  }
  assert_eq!(store.head_cnt.get(), 1);
  assert_eq!(store.get_cnt.get(), 1);
}

#[hio::test]
async fn rich_http_and_custom_metadata_roundtrip_and_overwrite_clear() {
  let mem = MemObjStore::new();
  let clock = Rc::new(Cell::new(50_000_u64));
  let clock_ref = Rc::clone(&clock);
  let adapter = ObjHostAdapter::scoped(mem.clone(), "tenant/9", false)
    .expect("scoped")
    .with_clock(move || clock_ref.get());

  let opt = ObjPutExOpt {
    cond: PutCond::if_absent(),
    http_meta: ObjHttpMeta {
      content_type: Some(Box::from("application/octet-stream")),
      content_language: Some(Box::from("en-US")),
      content_disposition: Some(Box::from("attachment; filename=doc.bin")),
      content_encoding: Some(Box::from("identity")),
      cache_control: Some(Box::from("max-age=60")),
      cache_expiry_ms: Some(90_000),
    },
    custom_meta: vec![(Box::from("trace"), Box::from("abc"))],
    only_if: None,
  };
  let saved = adapter
    .put_ex("rich.bin", b"payload", opt.clone())
    .await
    .expect("put_ex")
    .expect("inserted");
  assert_eq!(saved.uploaded_ms, 50_000);
  assert_eq!(saved.http_meta, opt.http_meta);
  assert_eq!(saved.custom_meta, opt.custom_meta);

  // Fresh adapter reads persisted sidecar with all HTTP fields and uploaded timestamp.
  let reopened = ObjHostAdapter::scoped(mem.clone(), "tenant/9", false).expect("reopened");
  let loaded = reopened
    .head_ex("rich.bin")
    .await
    .expect("reopened head_ex")
    .expect("exists");
  assert_eq!(loaded.uploaded_ms, 50_000);
  assert_eq!(loaded.http_meta, opt.http_meta);
  assert_eq!(loaded.custom_meta, opt.custom_meta);

  // List honors include flags for HTTP/custom metadata.
  let list_none = reopened
    .list_ex(ObjListExOpt {
      base: ObjListOpt::default(),
      include_http_meta: false,
      include_custom_meta: false,
    })
    .await
    .expect("list_ex none");
  assert_eq!(list_none.object_li.len(), 1);
  assert_eq!(list_none.object_li[0].http_meta, ObjHttpMeta::default());
  assert!(list_none.object_li[0].custom_meta.is_empty());

  let list_both = reopened
    .list_ex(ObjListExOpt {
      base: ObjListOpt::default(),
      include_http_meta: true,
      include_custom_meta: true,
    })
    .await
    .expect("list_ex both");
  assert_eq!(list_both.object_li[0].http_meta, opt.http_meta);
  assert_eq!(list_both.object_li[0].custom_meta, opt.custom_meta);

  // Overwriting without metadata skips writing a new sidecar yet clears stale sidecar reads.
  clock.set(60_000);
  adapter
    .put_ex("rich.bin", b"v2", ObjPutExOpt::default())
    .await
    .expect("overwrite")
    .expect("updated");
  assert_eq!(
    reopened.r2_meta("rich.bin").await.expect("r2_meta"),
    Some(ObjR2Meta::default())
  );
  let reopened_head = reopened
    .head_ex("rich.bin")
    .await
    .expect("head_ex")
    .expect("exists");
  assert_eq!(reopened_head.http_meta, ObjHttpMeta::default());
  assert!(reopened_head.custom_meta.is_empty());
}

#[hio::test]
async fn large_object_streaming_put_and_get_avoid_whole_object_get() {
  let mem = MemObjStore::new();
  let counting = CountingStore::new(mem.clone());
  let adapter = ObjHostAdapter::scoped(mem, "tenant/9", false)
    .expect("scoped")
    .with_stream_store();
  let read_adapter = ObjHostAdapter::scoped(counting.clone(), "tenant/9", true).expect("ro");

  // Upload > MAX_SMALL_OBJ_BYTE (4 MiB + 128 KiB) via chunked ObjStreamStore path.
  let total_len = MAX_SMALL_OBJ_BYTE + 128 * 1024;
  let chunk_size = 256 * 1024;
  let mut expected = Vec::with_capacity(total_len);
  let mut chunks = Vec::new();
  let mut offset = 0_usize;
  while offset < total_len {
    let take = (total_len - offset).min(chunk_size);
    let mut chunk = vec![0_u8; take];
    for (i, byte) in chunk.iter_mut().enumerate() {
      *byte = ((offset + i) % 251) as u8;
    }
    expected.extend_from_slice(&chunk);
    chunks.push(chunk);
    offset += take;
  }

  let mut src = VecChunkSource { chunks, idx: 0 };
  let meta = adapter
    .put_stream(
      "big/blob.bin",
      ObjPutExOpt {
        cond: PutCond::if_absent(),
        http_meta: ObjHttpMeta {
          content_type: Some(Box::from("application/octet-stream")),
          ..ObjHttpMeta::default()
        },
        custom_meta: vec![(Box::from("kind"), Box::from("large"))],
        only_if: None,
      },
      &mut src,
    )
    .await
    .expect("put_stream")
    .expect("committed");
  assert_eq!(meta.meta.size_byte, total_len as u64);

  // `get_ex` opens a Stream without invoking whole-object `store.get` for the payload.
  counting.reset_counts();
  let res = read_adapter
    .get_ex("big/blob.bin", ObjGetOpt::default())
    .await
    .expect("get_ex");
  let (mut stream_off, mut rem) = match res {
    ObjGetExRes::Stream {
      meta,
      total_len: got_total,
      offset,
      remaining,
      ..
    } => {
      assert_eq!(got_total, total_len as u64);
      assert_eq!(
        meta.http_meta.content_type.as_deref(),
        Some("application/octet-stream")
      );
      (offset, remaining)
    }
    other => panic!("expected stream result, got {other:?}"),
  };
  // Only sidecar `get` (1 call) ran; object payload itself was never fetched via `store.get`.
  assert_eq!(counting.get_cnt.get(), 1);

  let mut assembled = Vec::with_capacity(total_len);
  while rem > 0 {
    let take = rem.min(256 * 1024) as usize;
    let piece = read_adapter
      .read_chunk("big/blob.bin", stream_off, take)
      .await
      .expect("read_chunk");
    assert_eq!(piece.len(), take);
    assembled.extend_from_slice(&piece);
    stream_off += take as u64;
    rem -= take as u64;
  }
  assert_eq!(assembled, expected);
  assert!(counting.range_read_cnt.get() > 1);
  assert_eq!(counting.get_cnt.get(), 1);
}
