use std::{
  cell::Cell,
  future::Future,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
  thread,
};

use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  Checksum, ChecksumAlg, Epoch, ListPageReq, MAX_INFLIGHT_CHUNKS, MAX_SMALL_OBJ_BYTE, ObjErr,
  ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore, PutMode, RangeSpec,
  StreamGetReq, StreamPutInit,
};
fn block_on<F: Future>(fut: F) -> F::Output {
  let _ = hio_exec::try_wall_clock_ms();
  let mut fut = pin!(fut);
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  loop {
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(out) => return out,
      Poll::Pending => thread::yield_now(),
    }
  }
}

#[test]
fn paginated_listing_matches_reference_across_page_sizes() {
  block_on(async {
    let store = MemObjStore::new();
    let mut expected = Vec::new();
    for i in 0..23_u32 {
      let name = format!("logs/2026/{i:02}.seg");
      let key = ObjKey::parse(&name).unwrap();
      store
        .put(&key, name.as_bytes(), PutMode::IfAbsent)
        .await
        .unwrap();
      expected.push(name);
    }
    for extra in ["log/00", "logs/2025/99", "meta/01"] {
      let key = ObjKey::parse(extra).unwrap();
      store
        .put(&key, extra.as_bytes(), PutMode::IfAbsent)
        .await
        .unwrap();
    }
    expected.sort();

    // limit == 0 yields empty non-truncated page.
    let zero = store
      .list_page(&ListPageReq {
        prefix: "logs/2026/".into(),
        start_after: None,
        limit: 0,
      })
      .await
      .unwrap();
    assert!(zero.item_li.is_empty());
    assert!(!zero.truncated);
    assert!(zero.next_cursor.is_none());

    for page_size in [1, 2, 3, 7, 23, 100] {
      let mut collected = Vec::new();
      let mut cursor = None;
      loop {
        let page = store
          .list_page(&ListPageReq {
            prefix: "logs/2026/".into(),
            start_after: cursor.clone(),
            limit: page_size,
          })
          .await
          .unwrap();
        assert!(page.item_li.len() <= page_size);
        for item in &page.item_li {
          collected.push(item.key.as_str().to_owned());
        }
        if !page.truncated {
          assert!(page.next_cursor.is_none());
          break;
        }
        assert!(page.next_cursor.is_some());
        cursor = page.next_cursor;
      }
      assert_eq!(collected, expected, "page_size={page_size}");
    }
  });
}

#[test]
fn small_object_limit_and_stream_cancel_leave_zero_write() {
  block_on(async {
    let store = MemObjStore::new();
    let big_key = ObjKey::parse("big/unary").unwrap();
    let oversized = vec![0xAB_u8; MAX_SMALL_OBJ_BYTE + 1];
    assert!(matches!(
      store.put(&big_key, &oversized, PutMode::Overwrite).await,
      Err(ObjErr::PayloadTooLarge { .. })
    ));
    assert!(matches!(store.head(&big_key).await, Err(ObjErr::NotFound)));

    // Streaming upload cancelled mid-flight leaves no committed object.
    let cancel_key = ObjKey::parse("stream/cancelled").unwrap();
    let step = Cell::new(0_u8);
    let init = StreamPutInit::new(cancel_key.clone(), PutMode::IfAbsent);
    let res = store
      .put_stream(init, || {
        let s = step.get();
        step.set(s + 1);
        async move {
          match s {
            0 => Ok(Some(vec![1_u8; 64])),
            1 => Err(ObjErr::Cancelled),
            _ => Ok(None),
          }
        }
      })
      .await;
    assert!(matches!(res, Err(ObjErr::Cancelled)));
    assert!(matches!(
      store.head(&cancel_key).await,
      Err(ObjErr::NotFound)
    ));

    // Invalid window > MAX_INFLIGHT_CHUNKS rejected.
    let bad_init = StreamPutInit {
      key: cancel_key.clone(),
      mode: PutMode::Overwrite,
      chunk_byte: 1024,
      max_inflight: MAX_INFLIGHT_CHUNKS + 1,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    assert!(matches!(
      store.put_stream(bad_init, || async { Ok(None) }).await,
      Err(ObjErr::InvalidArg(_))
    ));

    // Successful stream upload + ranged stream download roundtrip.
    let ok_key = ObjKey::parse("stream/ok").unwrap();
    let mut parts = vec![vec![b'a'; 1024], vec![b'b'; 1024], vec![b'c'; 512]].into_iter();
    let meta = store
      .put_stream(
        StreamPutInit {
          key: ok_key.clone(),
          mode: PutMode::IfAbsent,
          chunk_byte: 1024,
          max_inflight: 4,
          checksum_alg: ChecksumAlg::Crc32c,
        },
        || {
          let next = parts.next();
          async move { Ok(next) }
        },
      )
      .await
      .unwrap();
    assert_eq!(meta.size_byte, 2560);

    let mut got = Vec::new();
    let total = store
      .get_stream(
        StreamGetReq {
          key: ok_key,
          range: Some(RangeSpec { off: 1020, len: 12 }),
          chunk_byte: 5,
          max_inflight: 4,
        },
        |chunk| {
          got.extend_from_slice(&chunk);
          async { Ok(()) }
        },
      )
      .await
      .unwrap();
    assert_eq!(total, 12);
    assert_eq!(got, b"aaaabbbbbbbb");
  });
}

struct SinkStreamStore {
  bytes: Cell<u64>,
  peak_inflight: Cell<usize>,
}

impl ObjStreamStore for SinkStreamStore {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    init.validate()?;
    let inflight = Rc::new(Cell::new(0_usize));
    let mut total = 0_u64;
    while let Some(chunk) = next_chunk().await? {
      let cur = inflight.get() + 1;
      inflight.set(cur);
      if cur > self.peak_inflight.get() {
        self.peak_inflight.set(cur);
      }
      total += chunk.len() as u64;
      inflight.set(cur - 1);
    }
    self.bytes.set(total);
    Ok(ObjMeta {
      key: init.key,
      size_byte: total,
      etag: 0,
      checksum: Checksum::new(init.checksum_alg, 0),
      epoch: Epoch(0),
      version: 1,
    })
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, _on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    req.validate()?;
    Ok(self.bytes.get())
  }
}

#[test]
fn ten_gib_stream_contract_bounds_inflight() {
  const TEN_GIB: u64 = 10 * 1024 * 1024 * 1024;
  const CHUNK_BYTE: usize = 4 * 1024 * 1024;
  const TOTAL_CHUNKS: u64 = TEN_GIB / CHUNK_BYTE as u64;

  block_on(async {
    let sink = SinkStreamStore {
      bytes: Cell::new(0),
      peak_inflight: Cell::new(0),
    };
    let sent = Cell::new(0_u64);
    let init = StreamPutInit {
      key: ObjKey::parse("big/10gib.bin").unwrap(),
      mode: PutMode::Overwrite,
      chunk_byte: CHUNK_BYTE,
      max_inflight: MAX_INFLIGHT_CHUNKS,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    let meta = sink
      .put_stream(init, || {
        let i = sent.get();
        let next = if i >= TOTAL_CHUNKS {
          None
        } else {
          sent.set(i + 1);
          Some(vec![0x5A_u8; CHUNK_BYTE])
        };
        async move { Ok(next) }
      })
      .await
      .unwrap();
    assert_eq!(meta.size_byte, TEN_GIB);
    assert_eq!(sink.bytes.get(), TEN_GIB);
    assert!(sink.peak_inflight.get() <= MAX_INFLIGHT_CHUNKS);
    assert_eq!(sent.get(), TOTAL_CHUNKS);
  });
}
