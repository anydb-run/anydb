//! Regression test for offload failure fallback in response compression.

#![cfg(all(feature = "compress", feature = "test-support"))]

use core::{
  future::Future,
  num::NonZeroUsize,
  pin::pin,
  task::{Context, Poll, Waker},
};

use hio_buf::LocalBuf;
use hio_chan::oneshot;
use hio_compress::{BuiltinCodec, Encoding, OneShotEncoder};
use hio_exec::{BlockingCfg, CoreContext};
use hio_srv::{
  CompressCfg, HeaderLi,
  compress_test_support::{
    OFFLOAD_MIN_LEN, compress_body_async_for_test, decompress_layer_for_test,
    encode_buf_async_for_test,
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

  let (start_tx, start_rx) = oneshot::channel::<()>();
  let (gate_tx, gate_rx) = oneshot::channel::<()>();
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
      let _busy = ctx.spawn_blocking(move || {
        let _ = start_tx.send(());
        let _ = gate_rx.recv();
      });
      start_rx.recv().expect("blocking worker entered gate");
      assert!(body_fut.as_mut().poll(&mut cx).is_pending());
      assert!(enc_fut.as_mut().poll(&mut cx).is_pending());
      // Queued after the tested jobs: `drop(ctx)` drains & drops this closure
      // (closing `gate_tx`) only after cancelling queued handles with `Closed`.
      let _sentinel = ctx.spawn_blocking(move || {
        let _tx = gate_tx;
      });
    }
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

fn encode_zstd(src: &[u8]) -> Vec<u8> {
  let mut enc = BuiltinCodec::for_encoding(Encoding::Zstd)
    .expect("zstd codec")
    .one_shot()
    .expect("one-shot encoder");
  let mut out = Vec::new();
  enc.compress_into(src, &mut out).expect("zstd encode");
  out
}

#[test]
fn request_decompress_offload_error_maps_to_service_unavailable_503() {
  let cfg = CompressCfg::new();
  let mut cx = Context::from_waker(Waker::noop());

  // 1. Large compressed payload (>= 16 KiB) triggering immediate offload.
  let mut noisy = Vec::with_capacity(24 * 1024);
  let mut state = 0x9e37_79b9_7f4a_7c15_u64;
  for _ in 0..(24 * 1024) {
    state = state
      .wrapping_mul(6_364_136_223_846_793_005)
      .wrapping_add(1);
    noisy.push((state >> 24) as u8);
  }
  let large_coded = encode_zstd(&noisy);
  assert!(large_coded.len() >= 16 * 1024);

  // 2. Small compressed payload (< 16 KiB, > 1 KiB probe chunk) with > 128 KiB
  // single-block RLE prefix so first 1 KiB chunk flushes >= 64 KiB before EOF
  // and switches into off-core offload.
  let mut high_exp = vec![0_u8; 256 * 1024];
  high_exp.extend_from_slice(&noisy[..3 * 1024]);
  let probe_coded = encode_zstd(&high_exp);
  assert!(probe_coded.len() > 1024 && probe_coded.len() < 16 * 1024);

  // Synchronous try_spawn_blocking failure (NoExecutor) maps to 503.
  let mut no_exec_large = pin!(decompress_layer_for_test(
    LocalBuf::from_vec(large_coded.clone()),
    Encoding::Zstd,
    cfg,
    1024 * 1024,
  ));
  assert_eq!(
    no_exec_large.as_mut().poll(&mut cx),
    Poll::Ready(Err(503)),
    "large offload without executor must return 503 Service Unavailable"
  );

  let mut no_exec_probe = pin!(decompress_layer_for_test(
    LocalBuf::from_vec(probe_coded.clone()),
    Encoding::Zstd,
    cfg,
    1024 * 1024,
  ));
  assert_eq!(
    no_exec_probe.as_mut().poll(&mut cx),
    Poll::Ready(Err(503)),
    "probe offload without executor must return 503 Service Unavailable"
  );

  // Queued offload task aborted by pool shutdown (`handle.await -> Err(ExecError)`)
  // must also return 503 Service Unavailable, never 400 Bad Request.
  let ctx = CoreContext::new();
  assert!(ctx.set_blocking_cfg(BlockingCfg::new().with_max_thread(NonZeroUsize::MIN)));
  let (start_tx, start_rx) = oneshot::channel::<()>();
  let (gate_tx, gate_rx) = oneshot::channel::<()>();
  let mut fut_large = pin!(decompress_layer_for_test(
    LocalBuf::from_vec(large_coded),
    Encoding::Zstd,
    cfg,
    1024 * 1024,
  ));
  let mut fut_probe = pin!(decompress_layer_for_test(
    LocalBuf::from_vec(probe_coded),
    Encoding::Zstd,
    cfg,
    1024 * 1024,
  ));
  {
    let _guard = ctx.enter();
    let _busy = ctx.spawn_blocking(move || {
      let _ = start_tx.send(());
      let _ = gate_rx.recv();
    });
    start_rx.recv().expect("blocking worker entered gate");
    assert!(fut_large.as_mut().poll(&mut cx).is_pending());
    assert!(fut_probe.as_mut().poll(&mut cx).is_pending());
    let _sentinel = ctx.spawn_blocking(move || {
      let _tx = gate_tx;
    });
  }
  drop(ctx);

  assert_eq!(
    fut_large.as_mut().poll(&mut cx),
    Poll::Ready(Err(503)),
    "aborted large offload job must map ExecError to 503"
  );
  assert_eq!(
    fut_probe.as_mut().poll(&mut cx),
    Poll::Ready(Err(503)),
    "aborted probe offload job must map ExecError to 503"
  );
}
