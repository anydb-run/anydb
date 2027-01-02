use core::cmp::Ordering;
use std::borrow::Cow;

use ordkey::{
  BytesFrame, Error, KeyCursor, KeyEncoder, bytes_prefix_bounds, decode_bytes, decode_bytes_cow,
  decode_bytes_desc, decode_bytes_desc_into, decode_bytes_into, decode_f64_arr,
  decode_f64_desc_arr, decode_i64_arr, decode_i64_desc_arr, encode_bytes, encode_bytes_desc,
  encode_bytes_prefix, encode_bytes_term, encode_f64_arr, encode_f64_desc_arr, encode_i64_arr,
  encode_i64_desc_arr, encoded_bytes_len, encoded_bytes_prefix_len, first_byte, first_byte_scalar,
  invert_copy, invert_copy_scalar, last_non_byte, last_non_byte_scalar, next_key, prefix_end,
  prefix_end_in_place, prefix_end_into, scan_bytes_len,
};

struct Rng(u64);

impl Rng {
  fn next_u64(&mut self) -> u64 {
    let mut x = self.0;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    self.0 = x;
    x
  }

  fn next_bytes(&mut self, max_len: usize) -> Vec<u8> {
    let len = (self.next_u64() as usize) % (max_len + 1);
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
      let r = self.next_u64() & 0xFF;
      let b = match r {
        0..=40 => 0x00,
        41..=70 => 0xFF,
        71..=90 => 0x01,
        91..=110 => 0xFE,
        _ => r as u8,
      };
      out.push(b);
    }
    out
  }
}

#[test]
fn primitive_roundtrip_and_order() {
  let u64_li = [0u64, 1, 255, 256, u32::MAX as u64, u64::MAX - 1, u64::MAX];
  let enc_u64: Vec<_> = u64_li
    .iter()
    .map(|&v| KeyEncoder::new().u64(v).finish())
    .collect();
  for w in enc_u64.windows(2) {
    assert!(w[0] < w[1]);
  }

  let i64_li = [i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX - 1, i64::MAX];
  let enc_i64: Vec<_> = i64_li
    .iter()
    .map(|&v| KeyEncoder::new().i64(v).finish())
    .collect();
  let enc_i64_desc: Vec<_> = i64_li
    .iter()
    .map(|&v| KeyEncoder::new().i64_desc(v).finish())
    .collect();
  for i in 0..i64_li.len() {
    let mut c = KeyCursor::new(&enc_i64[i]);
    assert_eq!(c.i64().unwrap(), i64_li[i]);
    c.finish().unwrap();
    let mut cd = KeyCursor::new(&enc_i64_desc[i]);
    assert_eq!(cd.i64_desc().unwrap(), i64_li[i]);
    cd.finish().unwrap();
    if i > 0 {
      assert!(enc_i64[i - 1] < enc_i64[i]);
      assert!(enc_i64_desc[i - 1] > enc_i64_desc[i]);
    }
  }

  let f64_li = [
    f64::from_bits(0xFFF8_0000_0000_0001),
    f64::NEG_INFINITY,
    -1.0e100,
    -1.0,
    -f64::MIN_POSITIVE,
    -0.0,
    0.0,
    f64::MIN_POSITIVE,
    1.0,
    1.0e100,
    f64::INFINITY,
    f64::from_bits(0x7FF8_0000_0000_0001),
  ];
  let enc_f64: Vec<_> = f64_li
    .iter()
    .map(|&v| KeyEncoder::new().f64(v).finish())
    .collect();
  for i in 0..f64_li.len() {
    let mut c = KeyCursor::new(&enc_f64[i]);
    assert_eq!(c.f64().unwrap().to_bits(), f64_li[i].to_bits());
    c.finish().unwrap();
    if i > 0 {
      assert_eq!(f64_li[i - 1].total_cmp(&f64_li[i]), Ordering::Less);
      assert!(enc_f64[i - 1] < enc_f64[i]);
    }
  }

  let f32_li = [f32::NEG_INFINITY, -1.0, -0.0, 0.0, 1.0, f32::INFINITY];
  let enc_f32: Vec<_> = f32_li
    .iter()
    .map(|&v| KeyEncoder::new().f32(v).finish())
    .collect();
  for i in 0..f32_li.len() {
    let mut c = KeyCursor::new(&enc_f32[i]);
    assert_eq!(c.f32().unwrap().to_bits(), f32_li[i].to_bits());
    c.finish().unwrap();
    if i > 0 {
      assert!(enc_f32[i - 1] < enc_f32[i]);
    }
  }
}

#[test]
fn bytes_bijection_order_and_prefix_free() {
  let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
  let mut a_enc = Vec::new();
  let mut b_enc = Vec::new();
  let mut a_desc = Vec::new();
  let mut b_desc = Vec::new();

  for _ in 0..20_000 {
    let a = rng.next_bytes(96);
    let b = rng.next_bytes(96);

    a_enc.clear();
    b_enc.clear();
    encode_bytes(&a, &mut a_enc);
    encode_bytes(&b, &mut b_enc);

    assert_eq!(a.cmp(&b), a_enc.cmp(&b_enc));
    let (da, ca) = decode_bytes(&a_enc).unwrap();
    assert_eq!(da, a);
    assert_eq!(ca, a_enc.len());

    if a != b {
      assert!(!a_enc.starts_with(&b_enc));
      assert!(!b_enc.starts_with(&a_enc));
    }

    a_desc.clear();
    b_desc.clear();
    encode_bytes_desc(&a, &mut a_desc);
    encode_bytes_desc(&b, &mut b_desc);
    assert_eq!(a.cmp(&b).reverse(), a_desc.cmp(&b_desc));
    let (dad, cad) = decode_bytes_desc(&a_desc).unwrap();
    assert_eq!(dad, a);
    assert_eq!(cad, a_desc.len());
  }
}

#[test]
fn composite_tuple_roundtrip_and_prefix_bounds() {
  let mut rng = Rng(0xD1B5_4A32_D192_ED03);
  let head = KeyEncoder::new().u8(0x10).u64(777).finish();
  let prefix_li = [
    &b""[..],
    &b"photos/"[..],
    &b"a\x00b/"[..],
    &b"\x00\x00"[..],
    &b"\xFF\xFF"[..],
    &b"\xFF\x00\xFF"[..],
  ];

  for &pfx in &prefix_li {
    let (lo, hi) = bytes_prefix_bounds(&head, pfx).unwrap();
    assert!(lo < hi);
    for _ in 0..2_000 {
      let key = rng.next_bytes(48);
      let full = KeyEncoder::new()
        .raw_fixed(&head)
        .bytes(&key)
        .u64_desc(123)
        .finish();
      let inside = lo.as_slice() <= full.as_slice() && full.as_slice() < hi.as_slice();
      assert_eq!(inside, key.starts_with(pfx), "pfx={pfx:?} key={key:?}");

      let mut cur = KeyCursor::new(&full);
      assert_eq!(cur.u8().unwrap(), 0x10);
      assert_eq!(cur.u64().unwrap(), 777);
      assert_eq!(cur.bytes().unwrap(), key);
      assert_eq!(cur.u64_desc().unwrap(), 123);
      cur.finish().unwrap();
    }
  }
}

#[test]
fn prefix_end_exact_boundaries() {
  assert_eq!(prefix_end(&[]), None);
  assert_eq!(prefix_end(&[0xFF]), None);
  assert_eq!(prefix_end(&[0xFF, 0xFF, 0xFF]), None);
  assert_eq!(prefix_end(&[0x00]), Some(vec![0x01]));
  assert_eq!(prefix_end(&[0x01, 0xFF, 0xFF]), Some(vec![0x02]));
  assert_eq!(
    prefix_end(&[b'a', b'b', 0xFE]),
    Some(vec![b'a', b'b', 0xFF])
  );

  let mut buf = vec![9, 9];
  assert!(!prefix_end_into(&[0xFF, 0xFF], &mut buf));
  assert!(buf.is_empty());

  let mut in_place = vec![0x01, 0xFF, 0xFF];
  assert!(prefix_end_in_place(&mut in_place));
  assert_eq!(in_place, vec![0x02]);
  let mut all_ff = vec![0xFF, 0xFF];
  assert!(!prefix_end_in_place(&mut all_ff));
  assert_eq!(all_ff, vec![0xFF, 0xFF]);

  assert_eq!(next_key(b"abc"), b"abc\x00");
  assert_eq!(next_key(&[0xFF, 0xFF]), vec![0xFF, 0xFF, 0x00]);
  assert!(next_key(&[0xFF]).as_slice() > [0xFF].as_slice());

  assert_eq!(decode_i64_arr(encode_i64_arr(-42)), -42);
  assert_eq!(decode_i64_desc_arr(encode_i64_desc_arr(-42)), -42);
  assert!(encode_i64_arr(-42) < encode_i64_arr(42));
  assert!(encode_i64_desc_arr(-42) > encode_i64_desc_arr(42));
  assert_eq!(
    decode_f64_arr(encode_f64_arr(-0.0)).to_bits(),
    (-0.0f64).to_bits()
  );
  assert_eq!(
    decode_f64_desc_arr(encode_f64_desc_arr(3.5)).to_bits(),
    3.5f64.to_bits()
  );
  assert!(encode_f64_arr(-0.0) < encode_f64_arr(0.0));
}

#[test]
fn strict_decode_rejects_malformed() {
  assert_eq!(decode_bytes(&[]), Err(Error::Truncated));
  assert_eq!(decode_bytes(&[b'a', 0x00]), Err(Error::Truncated));
  assert_eq!(decode_bytes(&[b'a', 0x00, 0x01]), Err(Error::InvalidEscape));
  assert_eq!(decode_bytes(b"ab"), Err(Error::Truncated));

  assert_eq!(decode_bytes_desc(&[]), Err(Error::Truncated));
  assert_eq!(decode_bytes_desc(&[0xFF]), Err(Error::Truncated));
  assert_eq!(decode_bytes_desc(&[0xFF, 0x7F]), Err(Error::InvalidEscape));

  assert_eq!(KeyCursor::new(&[0x02]).bool(), Err(Error::InvalidBool));
  assert_eq!(KeyCursor::new(&[0xFD]).bool_desc(), Err(Error::InvalidBool));
  assert_eq!(
    KeyCursor::new(&[0x01, 0x00]).finish(),
    Err(Error::TrailingBytes)
  );
  assert_eq!(KeyCursor::new(&[1, 2, 3]).u64(), Err(Error::Truncated));
}

#[test]
fn simd_matches_scalar() {
  for len in 0..130 {
    let mut data: Vec<u8> = (0..len).map(|i| ((i * 37) % 251 + 1) as u8).collect();
    for needle in [0u8, 0xFF, 42] {
      assert_eq!(first_byte(&data, needle), first_byte_scalar(&data, needle));
    }
    if len > 0 {
      data[len - 1] = 0;
      assert_eq!(first_byte(&data, 0), first_byte_scalar(&data, 0));
      data[len / 2] = 0;
      assert_eq!(first_byte(&data, 0), first_byte_scalar(&data, 0));
    }
    let mut s_out = vec![0u8; len];
    let mut v_out = vec![0u8; len];
    invert_copy_scalar(&data, &mut s_out);
    invert_copy(&data, &mut v_out);
    assert_eq!(s_out, v_out);

    let mut ff_buf = vec![0xFFu8; len];
    assert_eq!(
      last_non_byte(&ff_buf, 0xFF),
      last_non_byte_scalar(&ff_buf, 0xFF)
    );
    if len > 0 {
      ff_buf[0] = 0x12;
      assert_eq!(
        last_non_byte(&ff_buf, 0xFF),
        last_non_byte_scalar(&ff_buf, 0xFF)
      );
      ff_buf[len / 2] = 0x34;
      assert_eq!(
        last_non_byte(&ff_buf, 0xFF),
        last_non_byte_scalar(&ff_buf, 0xFF)
      );
      ff_buf[len - 1] = 0x56;
      assert_eq!(
        last_non_byte(&ff_buf, 0xFF),
        last_non_byte_scalar(&ff_buf, 0xFF)
      );
      if len > 16 {
        let mut tail_case = vec![0xFFu8; len];
        tail_case[len - 16] = 0x11;
        assert_eq!(
          last_non_byte(&tail_case, 0xFF),
          last_non_byte_scalar(&tail_case, 0xFF)
        );
        if len > 17 {
          tail_case[len - 16] = 0xFF;
          tail_case[len - 17] = 0x22;
          assert_eq!(
            last_non_byte(&tail_case, 0xFF),
            last_non_byte_scalar(&tail_case, 0xFF)
          );
        }
      }
    }
  }
}

#[test]
fn zero_copy_cow_and_reusable_buffer_decode() {
  // Ascending payloads without 0x00 must borrow directly without heap allocation.
  for plain in [&b""[..], b"photos/2026/a.jpg", &[b'x'; 128]] {
    let mut enc = Vec::new();
    encode_bytes(plain, &mut enc);
    let (cow, consumed) = decode_bytes_cow(&enc).unwrap();
    assert_eq!(consumed, enc.len());
    assert!(matches!(cow, Cow::Borrowed(_)));
    assert_eq!(cow.as_ref(), plain);
    assert_eq!(cow.as_ptr(), enc.as_ptr());

    let mut scratch = vec![0xAA; 160];
    let cap_before = scratch.capacity();
    let into_consumed = decode_bytes_into(&enc, &mut scratch).unwrap();
    assert_eq!(into_consumed, enc.len());
    assert_eq!(scratch, plain);
    assert_eq!(scratch.capacity(), cap_before);
  }

  // Payloads containing 0x00 fall back to owned decoding while preserving exact bytes.
  let with_nul = [b"a\x00b".as_slice(), b"\x00\x00", &[0x00; 70]].concat();
  let mut enc_nul = Vec::new();
  encode_bytes(&with_nul, &mut enc_nul);
  let (cow_nul, consumed_nul) = decode_bytes_cow(&enc_nul).unwrap();
  assert_eq!(consumed_nul, enc_nul.len());
  assert!(matches!(cow_nul, Cow::Owned(_)));
  assert_eq!(cow_nul.as_ref(), with_nul.as_slice());

  // Malformed inputs fail cleanly and clear scratch without losing capacity.
  let mut scratch = vec![1, 2, 3, 4];
  let cap = scratch.capacity();
  assert_eq!(
    decode_bytes_into(&[b'a', 0x00, 0x01], &mut scratch),
    Err(Error::InvalidEscape)
  );
  assert!(scratch.is_empty());
  assert_eq!(scratch.capacity(), cap);
  assert_eq!(decode_bytes_cow(&[]), Err(Error::Truncated));
  assert_eq!(decode_bytes_cow(b"ab"), Err(Error::Truncated));
  assert_eq!(decode_bytes_cow(&[b'a', 0x00]), Err(Error::Truncated));
  assert_eq!(
    decode_bytes_cow(&[b'a', 0x00, 0xFF, b'b', 0x00, 0x02]),
    Err(Error::InvalidEscape)
  );

  // Descending reuse and composite KeyCursor borrow/reuse paths.
  let full = KeyEncoder::new()
    .u64(42)
    .bytes(b"bucket/key")
    .bytes(b"has\x00nul")
    .bytes_desc(&[0x12; 150])
    .finish();
  let mut cur = KeyCursor::new(&full);
  assert_eq!(cur.u64().unwrap(), 42);
  let first = cur.bytes_cow().unwrap();
  assert!(matches!(first, Cow::Borrowed(_)));
  assert_eq!(first.as_ref(), b"bucket/key");
  let second = cur.bytes_cow().unwrap();
  assert!(matches!(second, Cow::Owned(_)));
  assert_eq!(second.as_ref(), b"has\x00nul");

  let mut desc_buf = vec![0x55; 200];
  let desc_cap = desc_buf.capacity();
  cur.bytes_desc_into(&mut desc_buf).unwrap();
  assert_eq!(desc_buf, vec![0x12; 150]);
  assert_eq!(desc_buf.capacity(), desc_cap);
  cur.finish().unwrap();

  let mut asc_cur = KeyCursor::new(&full[8..]);
  asc_cur.bytes_into(&mut desc_buf).unwrap();
  assert_eq!(desc_buf, b"bucket/key");
  assert_eq!(desc_buf.capacity(), desc_cap);

  let mut desc_only = Vec::new();
  encode_bytes_desc(b"abc\x00def", &mut desc_only);
  assert_eq!(
    decode_bytes_desc_into(&desc_only, &mut desc_buf),
    Ok(desc_only.len())
  );
  assert_eq!(desc_buf, b"abc\x00def");
}

#[test]
fn bytes_frame_scan_len_and_match() {
  let empty = [0x00_u8, 0x00];
  let mut frame = BytesFrame::parse(&empty).unwrap();
  assert_eq!(frame.decoded_len(), 0);
  assert_eq!(frame.consumed(), 2);
  assert_eq!(frame.as_plain_bytes(), Some(&[][..]));
  assert!(frame.is_finished());
  assert!(!frame.match_next(b"x"));
  assert_eq!(scan_bytes_len(&empty), Ok((0, 2)));

  let plain = b"0123456789abcdef0123456789abcdef_tail";
  assert_eq!(encoded_bytes_prefix_len(plain), plain.len());
  assert_eq!(encoded_bytes_len(plain), plain.len() + 2);
  let mut plain_enc = Vec::new();
  encode_bytes_prefix(&plain[..16], &mut plain_enc);
  encode_bytes_prefix(&plain[16..], &mut plain_enc);
  encode_bytes_term(&mut plain_enc);
  plain_enc.extend_from_slice(b"extra");
  let mut plain_frame = BytesFrame::parse(&plain_enc).unwrap();
  assert_eq!(plain_frame.decoded_len(), plain.len());
  assert_eq!(plain_frame.consumed(), plain.len() + 2);
  assert_eq!(plain_frame.as_plain_bytes(), Some(&plain[..]));
  assert!(!plain_frame.match_next(b"wrong"));
  assert!(!plain_frame.match_next(b"0123\x00"));
  assert!(plain_frame.match_next(&plain[..16]));
  assert!(!plain_frame.is_finished());
  assert!(plain_frame.match_next(&plain[16..]));
  assert!(plain_frame.is_finished());

  let escaped = b"\x00abc\x00\x00def0123456789abcdef0123456789\x00";
  let mut prefix_enc = Vec::new();
  encode_bytes_prefix(escaped, &mut prefix_enc);
  assert_eq!(prefix_enc.len(), encoded_bytes_prefix_len(escaped));

  let mut full_enc = Vec::new();
  encode_bytes(escaped, &mut full_enc);
  assert_eq!(full_enc.len(), encoded_bytes_len(escaped));
  assert_eq!(
    scan_bytes_len(&full_enc),
    Ok((escaped.len(), full_enc.len()))
  );

  let mut esc_frame = BytesFrame::parse(&full_enc).unwrap();
  assert_eq!(esc_frame.decoded_len(), escaped.len());
  assert_eq!(esc_frame.consumed(), full_enc.len());
  assert_eq!(esc_frame.as_plain_bytes(), None);
  assert!(!esc_frame.match_next(b"\x00abd"));
  assert!(esc_frame.match_next(b"\x00abc\x00"));
  assert!(!esc_frame.is_finished());
  assert!(esc_frame.match_next(&escaped[5..]));
  assert!(esc_frame.is_finished());
  assert!(!esc_frame.match_next(b"\x00"));

  assert_eq!(BytesFrame::parse(b""), Err(Error::Truncated));
  assert_eq!(BytesFrame::parse(b"abc"), Err(Error::Truncated));
  assert_eq!(BytesFrame::parse(b"abc\x00"), Err(Error::Truncated));
  assert_eq!(BytesFrame::parse(b"\x00\xFF"), Err(Error::Truncated));
  assert_eq!(BytesFrame::parse(b"\x00\xFF\x00"), Err(Error::Truncated));
  assert_eq!(BytesFrame::parse(b"abc\x00\x01"), Err(Error::InvalidEscape));
  assert_eq!(
    BytesFrame::parse(b"\x00\xFF\x00\x02"),
    Err(Error::InvalidEscape)
  );
  assert_eq!(scan_bytes_len(b"abc\x00\x7f"), Err(Error::InvalidEscape));
}

#[test]
fn bytes_frame_simd_boundaries_and_cursor_rollback() {
  // Partial mismatch in plain mode must not advance the frame cursor.
  let mut plain_enc = Vec::new();
  encode_bytes(b"abcd", &mut plain_enc);
  let mut plain_frame = BytesFrame::parse(&plain_enc).unwrap();
  assert!(plain_frame.match_next(&[]));
  assert!(!plain_frame.match_next(b"abce"));
  assert!(!plain_frame.match_next(b"abcde"));
  assert!(plain_frame.match_next(b"abcd"));
  assert!(plain_frame.is_finished());

  // Partial mismatch in escaped mode must leave the frame cursor intact.
  let mut esc_enc = Vec::new();
  encode_bytes(b"\x00a\x00b", &mut esc_enc);
  let mut esc_frame = BytesFrame::parse(&esc_enc).unwrap();
  assert!(esc_frame.match_next(&[]));
  assert!(!esc_frame.match_next(b"\x00x"));
  assert!(!esc_frame.match_next(b"xa"));
  assert!(!esc_frame.match_next(b"\x00a\x00b\x00"));
  assert!(esc_frame.match_next(b"\x00a\x00"));
  assert!(!esc_frame.match_next(b"\x00"));
  assert!(esc_frame.match_next(b"b"));
  assert!(esc_frame.is_finished());

  // Check SIMD chunk boundaries (15..=65 bytes) with sparse and dense NUL escapes.
  for len in [0_usize, 1, 15, 16, 17, 31, 32, 33, 63, 64, 65, 70] {
    let mut payload = vec![0x41_u8; len];
    if len > 0 {
      payload[0] = 0x00;
      payload[len / 2] = 0x00;
      payload[len - 1] = 0x00;
    }
    let mut prefix_enc = Vec::new();
    encode_bytes_prefix(&payload, &mut prefix_enc);
    assert_eq!(prefix_enc.len(), encoded_bytes_prefix_len(&payload));

    let mut enc = Vec::new();
    encode_bytes(&payload, &mut enc);
    assert_eq!(enc.len(), encoded_bytes_len(&payload));
    assert_eq!(scan_bytes_len(&enc), Ok((payload.len(), enc.len())));

    let mut frame = BytesFrame::parse(&enc).unwrap();
    assert_eq!(frame.decoded_len(), payload.len());
    assert_eq!(frame.consumed(), enc.len());
    assert_eq!(frame.as_plain_bytes().is_some(), len == 0);
    assert!(frame.match_next(&payload));
    assert!(frame.is_finished());
  }
}

#[test]
fn invert_copy_large_simd_boundaries_match_scalar() {
  let lens = [
    255_usize, 256, 257, 271, 272, 273, 288, 303, 304, 319, 320, 321, 511, 512, 513, 1024, 4095,
    4096, 4129,
  ];
  for &len in &lens {
    let data: Vec<u8> = (0..len).map(|i| ((i * 37 + 11) % 256) as u8).collect();
    let mut simd_out = vec![0u8; len];
    let mut scalar_out = vec![0u8; len];
    invert_copy(&data, &mut simd_out);
    invert_copy_scalar(&data, &mut scalar_out);
    assert_eq!(simd_out, scalar_out, "len={len}");
  }

  for &len in &[64_usize, 255, 256, 257, 512, 1024] {
    let plain: Vec<u8> = (0..len).map(|i| ((i * 29 + 3) % 251 + 1) as u8).collect();
    let mut enc = Vec::new();
    encode_bytes_desc(&plain, &mut enc);
    let decoded = decode_bytes_desc(&enc);
    assert!(decoded.is_ok(), "len={len}");
    if let Ok((decoded_plain, consumed)) = decoded {
      assert_eq!(decoded_plain, plain);
      assert_eq!(consumed, enc.len());
    }

    let mut with_nul = plain.clone();
    if len >= 3 {
      with_nul[0] = 0x00;
      with_nul[len / 2] = 0x00;
      with_nul[len - 1] = 0x00;
    }
    let mut enc_nul = Vec::new();
    encode_bytes_desc(&with_nul, &mut enc_nul);
    let decoded_nul = decode_bytes_desc(&enc_nul);
    assert!(decoded_nul.is_ok(), "len={len}");
    if let Ok((decoded_bytes, consumed_nul)) = decoded_nul {
      assert_eq!(decoded_bytes, with_nul);
      assert_eq!(consumed_nul, enc_nul.len());
    }
  }
}

#[test]
fn base100_decimal_key_parity_and_order() {
  use ordkey::{
    NUMERIC_KEY_NEGATIVE, NUMERIC_KEY_POSITIVE, NUMERIC_KEY_ZERO, emit_base100_pairs,
    encode_decimal_ascii_base100, encode_decimal_i128_base100,
  };

  let mut z1 = Vec::new();
  let mut z2 = Vec::new();
  encode_decimal_i128_base100(0, 5, &mut z1).unwrap();
  encode_decimal_ascii_base100(true, b"000", b"0000", &mut z2).unwrap();
  assert_eq!(z1, vec![NUMERIC_KEY_ZERO]);
  assert_eq!(z1, z2);

  // `1.5 == 1.50` across i128, ascii, and raw pairs: 0.01 50 * 100^1.
  let mut a1 = Vec::new();
  let mut a2 = Vec::new();
  let mut a3 = Vec::new();
  encode_decimal_i128_base100(15, 1, &mut a1).unwrap();
  encode_decimal_i128_base100(150, 2, &mut a2).unwrap();
  encode_decimal_ascii_base100(false, b"01", b"500", &mut a3).unwrap();
  assert_eq!(a1, a2);
  assert_eq!(a1, a3);
  assert_eq!(
    a1,
    vec![NUMERIC_KEY_POSITIVE, 0x80, 0, 0, 0, 0, 0, 0, 1, 2, 51, 0]
  );

  // Compare i128 and ASCII outputs across negative, fractional, and large scales.
  type Base100Case<'a> = (i128, i64, bool, &'a [u8], &'a [u8]);
  let samples: &[Base100Case<'_>] = &[
    (-1000, 0, true, b"1000", b""),
    (-100, 0, true, b"100", b""),
    (-15, 1, true, b"1", b"5"),
    (-1, 0, true, b"1", b""),
    (-5, 1, true, b"0", b"5"),
    (-5, 2, true, b"0", b"05"),
    (-5, 3, true, b"0", b"005"),
    (0, 0, false, b"0", b""),
    (5, 3, false, b"0", b"005"),
    (5, 2, false, b"0", b"05"),
    (5, 1, false, b"0", b"5"),
    (1, 0, false, b"1", b""),
    (15, 1, false, b"1", b"5"),
    (100, 0, false, b"100", b""),
    (100_001, 3, false, b"100", b"001"),
    (1000, 0, false, b"1000", b""),
    (1, -4, false, b"10000", b""),
  ];
  let mut keys = Vec::new();
  for &(coef, scale, neg, int_d, frac_d) in samples {
    let mut k_i128 = Vec::new();
    let mut k_ascii = Vec::new();
    encode_decimal_i128_base100(coef, scale, &mut k_i128).unwrap();
    encode_decimal_ascii_base100(neg, int_d, frac_d, &mut k_ascii).unwrap();
    assert_eq!(k_i128, k_ascii, "coef={coef} scale={scale}");
    keys.push(k_i128);
  }
  for pair in keys.windows(2) {
    assert!(pair[0] < pair[1], "{pair:?}");
  }

  let mut eq_neg_scale = Vec::new();
  encode_decimal_i128_base100(1, -3, &mut eq_neg_scale).unwrap();
  assert_eq!(eq_neg_scale, keys[samples.len() - 2]);

  let mut neg_half = Vec::new();
  emit_base100_pairs(true, 0, &[50], &mut neg_half).unwrap();
  assert_eq!(
    neg_half,
    vec![
      NUMERIC_KEY_NEGATIVE,
      0x7F,
      0xFF,
      0xFF,
      0xFF,
      0xFF,
      0xFF,
      0xFF,
      0xFF,
      !51_u8,
      0xFF
    ]
  );

  // Reject invalid Base-100 pairs and non-digit ASCII inputs.
  assert_eq!(
    emit_base100_pairs(false, 1, &[100], &mut Vec::new()),
    Err(Error::InvalidNumeric)
  );
  assert_eq!(
    encode_decimal_ascii_base100(false, b"12a", b"", &mut Vec::new()),
    Err(Error::InvalidNumeric)
  );
  assert_eq!(
    encode_decimal_i128_base100(1, i64::MIN, &mut Vec::new()),
    Err(Error::NumericExponent)
  );
}
