//! Regression tests for ZstdDecoder validation, BrOneShot reuse and `push_capped` (`HG1_32`).

#![cfg(not(miri))]

#[cfg(feature = "br")]
use hio_compress::br::BrCodec;
#[cfg(feature = "zstd")]
use hio_compress::zstd::ZstdCodec;
use hio_compress::{
  Codec, CompressError, DecodeLimit, DecodeStep, OneShotEncoder, PassDecoder, PassEncoder,
  StreamDecoder, StreamEncoder,
};

#[cfg(feature = "zstd")]
#[test]
fn zstd_rejects_trailing_garbage_in_same_push_and_subsequent_push() {
  let codec = ZstdCodec::default();
  let mut enc = codec.one_shot().expect("zstd one_shot");
  let plain = b"trailing garbage regression test payload ".repeat(16);
  let mut coded = Vec::new();
  enc.compress_into(&plain, &mut coded).expect("compress");

  // Appending garbage in the same slice must return CorruptData and keep
  // failing on subsequent push/finish until reset.
  let mut with_tail = coded.clone();
  with_tail.extend_from_slice(b"GARBAGE");
  let mut dec = codec.decoder(DecodeLimit::new()).expect("zstd decoder");
  let mut out = Vec::new();
  assert_eq!(
    dec.push(&with_tail, &mut out),
    Err(CompressError::CorruptData)
  );
  assert_eq!(dec.finish(&mut out), Err(CompressError::CorruptData));

  // Pushing non-empty garbage after Done must also return CorruptData, while
  // finish still confirms the completed frame.
  dec.reset(DecodeLimit::new());
  out.clear();
  assert_eq!(dec.push(&coded, &mut out), Ok(DecodeStep::Done));
  assert_eq!(out, plain);
  assert_eq!(dec.push(b"", &mut out), Ok(DecodeStep::Done));
  assert_eq!(dec.push(b"X", &mut out), Err(CompressError::CorruptData));
  assert_eq!(dec.finish(&mut out), Ok(()));
}

#[cfg(feature = "zstd")]
#[test]
fn zstd_non_power_of_two_window_clamps_down_not_up() {
  use hio_compress::zstd::ZstdCfg;

  // 1500 bytes must clamp down to window_log 10 (1 KiB), not up to 11 (2 KiB).
  let limit = DecodeLimit::new().with_max_window_byte(1500);
  let data = vec![0x42; 8 * 1024];

  let mut small_enc = ZstdCodec::new(ZstdCfg::new().with_window_log(10).expect("log 10"))
    .one_shot()
    .expect("small one_shot");
  let mut small_coded = Vec::new();
  small_enc
    .compress_into(&data, &mut small_coded)
    .expect("compress 1 KiB window");

  let mut small_dec = ZstdCodec::default()
    .decoder(limit)
    .expect("decoder for 1500 byte limit");
  let mut plain = Vec::new();
  assert_eq!(
    small_dec.push(&small_coded, &mut plain),
    Ok(DecodeStep::Done)
  );
  assert_eq!(plain, data);

  let mut large_enc = ZstdCodec::new(ZstdCfg::new().with_window_log(11).expect("log 11"))
    .one_shot()
    .expect("large one_shot");
  let mut large_coded = Vec::new();
  large_enc
    .compress_into(&data, &mut large_coded)
    .expect("compress 2 KiB window");

  let mut large_dec = ZstdCodec::default()
    .decoder(limit)
    .expect("decoder for 1500 byte limit");
  let mut out = Vec::new();
  assert_eq!(
    large_dec.push(&large_coded, &mut out),
    Err(CompressError::WindowTooLarge)
  );
}

#[cfg(feature = "zstd")]
#[test]
fn zstd_one_shot_large_compressible_avoids_bound_reservation() {
  let codec = ZstdCodec::default();
  let mut enc = codec.one_shot().expect("zstd one_shot");
  let plain = b"repetitive http response payload for zstd buffer convergence ".repeat(16 * 1024);
  let mut coded = Vec::new();
  enc.compress_into(&plain, &mut coded).expect("compress");
  assert!(
    coded.capacity() < plain.len() / 2,
    "expected compressed capacity {} < half of plain len {}",
    coded.capacity(),
    plain.len()
  );

  let mut dec = codec.decoder(DecodeLimit::new()).expect("zstd decoder");
  let mut out = Vec::new();
  assert_eq!(dec.push(&coded, &mut out), Ok(DecodeStep::Done));
  dec.finish(&mut out).expect("finish");
  assert_eq!(out, plain);
}

#[cfg(feature = "zstd")]
#[test]
fn zstd_small_window_cap_is_enforced_not_silently_raised() {
  let codec = ZstdCodec::default();
  for too_small in [0usize, 1, 512, 1023] {
    let limit = DecodeLimit::new().with_max_window_byte(too_small);
    assert!(matches!(
      codec.decoder(limit),
      Err(CompressError::WindowTooLarge)
    ));

    let mut dec = codec.decoder(DecodeLimit::new()).expect("valid decoder");
    dec.reset(limit);
    let mut out = Vec::new();
    assert!(matches!(
      dec.push(b"", &mut out),
      Err(CompressError::WindowTooLarge)
    ));
    assert!(matches!(
      dec.finish(&mut out),
      Err(CompressError::WindowTooLarge)
    ));
  }

  // Exact minimum legal 1 KiB window is accepted.
  assert!(
    codec
      .decoder(DecodeLimit::new().with_max_window_byte(1024))
      .is_ok()
  );
}

#[cfg(feature = "br")]
#[test]
fn br_one_shot_and_stream_reuse_round_trip_cleanly() {
  let codec = BrCodec::default();
  let mut one = codec.one_shot().expect("br one_shot");
  let mut dec = codec.decoder(DecodeLimit::new()).expect("br decoder");

  for idx in 0..4usize {
    let data = format!("brotli reuse payload #{idx} ").repeat(128);
    let mut coded = b"PRE:".to_vec();
    one
      .compress_into(data.as_bytes(), &mut coded)
      .expect("one_shot");
    assert_eq!(&coded[..4], b"PRE:");

    dec.reset(DecodeLimit::new());
    let mut plain = Vec::new();
    assert_eq!(dec.push(&coded[4..], &mut plain), Ok(DecodeStep::Done));
    dec.finish(&mut plain).expect("finish");
    assert_eq!(plain, data.as_bytes());
  }

  // Verify BrStream flush/finish/reset reuse preserves exact framing.
  let mut stream = codec.stream().expect("br stream");
  for idx in 0..3usize {
    let data = format!("brotli stream #{idx} ").repeat(64);
    let mut coded = Vec::new();
    stream
      .push_capped(data.as_bytes(), &mut coded, 128)
      .expect("push_capped");
    stream.flush(&mut coded).expect("flush");
    stream.finish(&mut coded).expect("finish");
    stream.reset();

    dec.reset(DecodeLimit::new());
    let mut plain = Vec::new();
    assert_eq!(
      dec.push_capped(&coded, &mut plain, 64),
      Ok(DecodeStep::Done)
    );
    dec.finish(&mut plain).expect("finish");
    assert_eq!(plain, data.as_bytes());
  }
}

#[test]
fn push_capped_bounds_chunks_across_encoder_and_decoder() {
  let mut enc = PassEncoder;
  let mut coded = Vec::new();
  enc
    .push_capped(b"hello-world-chunked", &mut coded, 4)
    .expect("pass push_capped");
  assert_eq!(coded, b"hello-world-chunked");

  let mut dec = PassDecoder::new(DecodeLimit::new());
  let mut plain = Vec::new();
  assert_eq!(
    dec.push_capped(&coded, &mut plain, 4),
    Ok(DecodeStep::NeedInput)
  );
  assert_eq!(plain, b"hello-world-chunked");
}

#[cfg(feature = "zstd")]
#[test]
fn zstd_stream_push_capped_round_trips_large_payload() {
  let codec = ZstdCodec::default();
  let mut enc = codec.stream().expect("zstd stream");
  let plain = b"capped zstd stream chunk boundary regression payload ".repeat(2048);
  let mut coded = Vec::new();
  enc
    .push_capped(&plain, &mut coded, 1024)
    .expect("stream push_capped");
  enc.finish(&mut coded).expect("stream finish");

  // Pick a chunk cap that does not divide the frame length, so the decoder
  // never sees the frame end at a chunk boundary followed by more input.
  let mut cap = 512usize;
  while coded.len() % cap == 0 {
    cap += 1;
  }
  let mut dec = codec.decoder(DecodeLimit::new()).expect("zstd decoder");
  let mut out = Vec::new();
  assert_eq!(dec.push_capped(&coded, &mut out, cap), Ok(DecodeStep::Done));
  dec.finish(&mut out).expect("decoder finish");
  assert_eq!(out, plain);

  // A zero cap processes the whole slice in one backend call.
  dec.reset(DecodeLimit::new());
  let mut whole = Vec::new();
  assert_eq!(dec.push_capped(&coded, &mut whole, 0), Ok(DecodeStep::Done));
  assert_eq!(whole, plain);
}
