use std::{
  cell::Cell,
  future::Future,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
  thread,
};

use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, MAX_INFLIGHT_CHUNKS, ObjKey, ObjMeta, ObjResult,
  ObjStreamStore, PutCond, StreamClass, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
fn block_on<F: Future>(fut: F) -> F::Output {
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
    Ok(ObjMeta::new(
      init.key,
      total,
      0,
      Checksum::new(init.checksum_alg, 0),
      Epoch(0),
      1,
    ))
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
      cond: PutCond::overwrite(),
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

#[test]
fn put_cond_default_codecs_and_explicit_raw_override() {
  assert_eq!(PutCond::default().codec, CodecKind::Lz4Fast);
  assert_eq!(PutCond::overwrite().codec, CodecKind::Lz4Fast);
  assert_eq!(PutCond::if_absent().codec, CodecKind::Lz4Fast);
  assert_eq!(PutCond::if_version(1).codec, CodecKind::Lz4Fast);
  assert_eq!(PutCond::fence("s", Epoch(1)).codec, CodecKind::Lz4Fast);

  assert_eq!(StreamClass::Fresh.default_codec(), CodecKind::Lz4Fast);
  assert_eq!(StreamClass::Journal.default_codec(), CodecKind::Lz4Fast);
  assert_eq!(StreamClass::GcRewrite.default_codec(), CodecKind::Lz4Fast);
  assert_eq!(
    StreamClass::ColdRepack.default_codec(),
    CodecKind::MzstdFrame
  );

  let cold = PutCond::overwrite().with_stream_class(StreamClass::ColdRepack);
  assert_eq!(cold.codec, CodecKind::MzstdFrame);
  assert_eq!(cold.stream_class, StreamClass::ColdRepack);

  let raw_cold_before = PutCond::if_absent()
    .with_codec(CodecKind::Raw)
    .with_stream_class(StreamClass::ColdRepack);
  assert_eq!(raw_cold_before.codec, CodecKind::Raw);
  assert_eq!(raw_cold_before.stream_class, StreamClass::ColdRepack);

  let raw_cold_after = PutCond::if_absent()
    .with_stream_class(StreamClass::ColdRepack)
    .with_codec(CodecKind::Raw);
  assert_eq!(raw_cold_after.codec, CodecKind::Raw);
  assert_eq!(raw_cold_after.stream_class, StreamClass::ColdRepack);
}
