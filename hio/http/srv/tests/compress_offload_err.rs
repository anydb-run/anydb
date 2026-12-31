//! Regression test for offload failure fallback in response compression.

#![cfg(all(feature = "compress", feature = "test-support"))]

use core::{
  future::Future,
  num::NonZeroUsize,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::thread::sleep;

use hio_buf::LocalBuf;
use hio_compress::Encoding;
use hio_exec::{BlockingCfg, CoreContext};
use hio_srv::{
  CompressCfg, HeaderLi,
  compress_test_support::{
    OFFLOAD_MIN_LEN, compress_body_async_for_test, encode_buf_async_for_test,
  },
};

fn has_field(header_li: &HeaderLi, name: &str) -> bool {
  header_li
    .iter()
    .any(|(field, _)| field.eq_ignore_ascii_case(name))
}

#[test]
fn offload_error_keeps_original_body_without_truncation() {
  let ctx = CoreContext::new();
  assert!(ctx.set_blocking_cfg(BlockingCfg::new().with_max_thread(NonZeroUsize::MIN)));
  let encoding = Encoding::Zstd;
  let cfg = CompressCfg::new();
  let raw = LocalBuf::from_vec(b"abcd".repeat(OFFLOAD_MIN_LEN / 4 + 1024));
  let mut header_li = HeaderLi::new();
  let mut cx = Context::from_waker(Waker::noop());

  let mut enc_fut = pin!(encode_buf_async_for_test(raw.clone(), encoding, cfg));
  let out = {
    let mut body_fut = pin!(compress_body_async_for_test(
      &mut header_li,
      raw.clone(),
      cfg,
      encoding,
    ));
    {
      let _guard = ctx.enter();
      let _busy = ctx.spawn_blocking(|| sleep(Duration::from_millis(80)));
      assert!(body_fut.as_mut().poll(&mut cx).is_pending());
      assert!(enc_fut.as_mut().poll(&mut cx).is_pending());
    }
    // Dropping the context shuts down its blocking pool and fails queued jobs.
    drop(ctx);

    let Poll::Ready(out) = body_fut.as_mut().poll(&mut cx) else {
      panic!("compress_body_async must settle after pool shutdown");
    };
    out
  };
  assert_eq!(out.as_slice(), raw.as_slice());
  assert!(!has_field(&header_li, "content-encoding"));
  assert!(has_field(&header_li, "vary"));

  let Poll::Ready(enc_res) = enc_fut.as_mut().poll(&mut cx) else {
    panic!("encode_buf_async must settle after pool shutdown");
  };
  assert!(matches!(enc_res, Err(orig) if orig.as_slice() == raw.as_slice()));
}
