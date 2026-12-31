use core::iter::once;

use crc32c_simd::{
  CRC32_IEEE_TABLE, Crc32IeeeHasher, Crc32cHasher, IEEE_POLY, TAG_TRAILER_LEN, crc32_ieee,
  crc32_ieee_raw, crc32_ieee_table, crc32c, crc32c_append, crc32c_combine, crc32c_scalar,
  crc32c_slicing8, seal_tagged_frame, verify_tagged_frame,
};

#[test]
fn rfc3720_iscsi_vectors() {
  assert_eq!(crc32c(b""), 0x0000_0000);
  assert_eq!(crc32c(b"123456789"), 0xe306_9283);

  let zeros = [0_u8; 32];
  assert_eq!(crc32c(&zeros), 0x8a91_36aa);

  let ones = [0xff_u8; 32];
  assert_eq!(crc32c(&ones), 0x62a8_ab43);

  let inc: Vec<u8> = (0_u8..32).collect();
  assert_eq!(crc32c(&inc), 0x46dd_794e);

  let dec: Vec<u8> = (0_u8..32).rev().collect();
  assert_eq!(crc32c(&dec), 0x113f_db5c);
}

#[test]
fn parity_across_unaligned_offsets_and_lengths_up_to_4mib() {
  let max_len = 4 * 1024 * 1024 + 19;
  let buf: Vec<u8> = (0_usize..max_len)
    .map(|i| ((i.wrapping_mul(131) ^ (i >> 5) ^ 0x5A) & 0xff) as u8)
    .collect();

  // Check boundaries around 0, 1..64, 1024, 3072, 6144, 64K, 1M, 4M with unaligned starts.
  let len_li = [
    0,
    1,
    2,
    3,
    4,
    5,
    7,
    8,
    9,
    15,
    16,
    31,
    63,
    64,
    127,
    511,
    512,
    513,
    1023,
    1024,
    1025,
    1535,
    1536,
    1537,
    2047,
    2048,
    3071,
    3072,
    3073,
    4095,
    4096,
    6144,
    65535,
    65536,
    131073,
    1048579,
    4 * 1024 * 1024 + 7,
  ];
  for start_off in 0..8_usize {
    for &len in &len_li {
      if start_off + len > buf.len() {
        continue;
      }
      let slice = &buf[start_off..start_off + len];
      let hw = crc32c(slice);
      let s8 = crc32c_slicing8(0, slice);
      assert_eq!(hw, s8, "mismatch at start={start_off} len={len}");
      if len <= 65536 {
        assert_eq!(hw, crc32c_scalar(slice), "scalar mismatch at len={len}");
      }
    }
  }
}

#[test]
fn streaming_hasher_and_append_match_oneshot() {
  let data: Vec<u8> = (0..200_000_usize)
    .map(|i| ((i.wrapping_mul(73) + 17) & 0xff) as u8)
    .collect();
  let expected = crc32c(&data);

  for chunk_size in [1_usize, 7, 64, 1024, 3072, 4099] {
    let mut h = Crc32cHasher::new();
    let mut running = 0_u32;
    for chunk in data.chunks(chunk_size) {
      h.update(chunk);
      running = crc32c_append(running, chunk);
    }
    assert_eq!(h.finalize(), expected, "hasher chunk_size={chunk_size}");
    assert_eq!(running, expected, "append chunk_size={chunk_size}");
    assert_eq!(
      Crc32cHasher::from_crc(0).finalize(),
      0,
      "empty resume must match"
    );
  }
}

#[test]
fn combine_matches_contiguous_crc32c() {
  assert_eq!(crc32c_combine(0, 0, 0), 0);
  assert_eq!(crc32c_combine(0xe306_9283, 0, 0), 0xe306_9283);

  let data: Vec<u8> = (0_usize..16 * 1024 + 37)
    .map(|i| ((i.wrapping_mul(173) ^ (i >> 3) ^ 0xA7) & 0xff) as u8)
    .collect();
  let full = crc32c(&data);

  for split in [
    0_usize,
    1,
    7,
    8,
    15,
    63,
    64,
    65,
    511,
    4096,
    8193,
    data.len() - 1,
    data.len(),
  ] {
    let (head, tail) = data.split_at(split);
    let c1 = crc32c(head);
    let c2 = crc32c(tail);
    assert_eq!(
      crc32c_combine(c1, c2, tail.len() as u64),
      full,
      "combine failed at split={split}"
    );

    let mut h1 = Crc32cHasher::new();
    h1.update(head);
    let mut h2 = Crc32cHasher::new();
    h2.update(tail);
    assert_eq!(
      crc32c_combine(h1.finalize(), h2.finalize(), tail.len() as u64),
      full,
      "hasher combine failed at split={split}"
    );
  }
}

#[test]
fn combine_random_splits_roundtrip() {
  // Deterministic xorshift64 keeps randomized splits reproducible.
  let mut state = 0x9E37_79B9_7F4A_7C15_u64;
  let mut next_u64 = || {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    state
  };

  for round in 0..64_usize {
    let len = 1 + (next_u64() % 48_000) as usize;
    let data: Vec<u8> = (0..len).map(|_| (next_u64() >> 24) as u8).collect();
    let full = crc32c(&data);
    assert_eq!(full, crc32c_slicing8(0, &data), "round={round} len={len}");

    let split_count = 1 + (next_u64() % 6) as usize;
    let mut cuts: Vec<usize> = (0..split_count)
      .map(|_| (next_u64() % (len as u64 + 1)) as usize)
      .collect();
    cuts.sort_unstable();

    let mut combined = 0_u32;
    let mut combined_hasher = 0_u32;
    let mut prev = 0_usize;
    for &cut in cuts.iter().chain(once(&len)) {
      let segment = &data[prev..cut];
      let seg_len = segment.len() as u64;
      combined = crc32c_combine(combined, crc32c(segment), seg_len);
      let mut hasher = Crc32cHasher::new();
      hasher.update(segment);
      combined_hasher = crc32c_combine(combined_hasher, hasher.finalize(), seg_len);
      prev = cut;
    }
    assert_eq!(combined, full, "round={round} len={len} cuts={cuts:?}");
    assert_eq!(
      combined_hasher, full,
      "round={round} len={len} cuts={cuts:?}"
    );
  }
}

#[test]
fn combine_handles_mib_sized_suffix() {
  let head = b"anydb-crc32c-prefix";
  let mut tail = vec![0_u8; (1 << 20) + 4097];
  for (i, byte) in tail.iter_mut().enumerate() {
    *byte = (i as u8).wrapping_mul(29).wrapping_add(7);
  }

  let mut contiguous = head.to_vec();
  contiguous.extend_from_slice(&tail);
  let full = crc32c(&contiguous);
  assert_eq!(
    crc32c_combine(crc32c(head), crc32c(&tail), tail.len() as u64),
    full
  );
  assert_eq!(crc32c_combine(crc32c(head), 0, 0), crc32c(head));
}

#[test]
fn tagged_frames_roundtrip_and_reject_short_or_corrupt_buffers() {
  let body = b"PECL-frame-body";
  let mut frame = body.to_vec();
  frame.resize(body.len() + TAG_TRAILER_LEN, 0);
  assert!(seal_tagged_frame(&mut frame));
  assert_eq!(
    u32::from_le_bytes([
      frame[body.len()],
      frame[body.len() + 1],
      frame[body.len() + 2],
      frame[body.len() + 3],
    ]),
    crc32c(body)
  );
  assert_eq!(verify_tagged_frame(&frame), Some(&body[..]));

  frame[0] ^= 1;
  assert!(verify_tagged_frame(&frame).is_none());
  frame[0] ^= 1;
  frame[body.len()] ^= 1;
  assert!(verify_tagged_frame(&frame).is_none());
  assert!(verify_tagged_frame(&frame[..2]).is_none());

  let mut short = [0_u8; 3];
  assert!(!seal_tagged_frame(&mut short));

  let mut empty_body = [0_u8; TAG_TRAILER_LEN];
  assert!(seal_tagged_frame(&mut empty_body));
  assert_eq!(verify_tagged_frame(&empty_body), Some(&[][..]));
}

/// Bitwise reflected IEEE CRC32 kept as the reference for the table-driven path.
fn ieee_crc32_bitwise(data: &[u8]) -> u32 {
  let mut crc = u32::MAX;
  for &byte in data {
    crc ^= u32::from(byte);
    for _ in 0..8 {
      crc = if crc & 1 == 0 {
        crc >> 1
      } else {
        (crc >> 1) ^ IEEE_POLY
      };
    }
  }
  !crc
}

#[test]
fn ieee_crc32_standard_vector_table_and_raw_state() {
  assert_eq!(crc32_ieee(b""), 0_u32);
  assert_eq!(crc32_ieee(b"123456789"), 0xcbf4_3926_u32);
  assert_eq!(crc32_ieee_raw(b"123456789"), !0xcbf4_3926_u32);

  for (idx, &entry) in CRC32_IEEE_TABLE.iter().enumerate() {
    let mut crc = idx as u32;
    for _ in 0..8 {
      crc = if crc & 1 == 0 {
        crc >> 1
      } else {
        (crc >> 1) ^ IEEE_POLY
      };
    }
    assert_eq!(entry, crc, "table entry {idx}");
    assert_eq!(crc32_ieee_table()[idx], crc, "table builder {idx}");
  }
}

#[test]
fn ieee_crc32_streaming_matches_bitwise_reference() {
  for len in 0..=40_usize {
    let data: Vec<u8> = (0..len).map(|idx| (idx * 31 + 7) as u8).collect();
    let want = ieee_crc32_bitwise(&data);
    assert_eq!(crc32_ieee(&data), want, "one-shot len {len}");
    assert_eq!(crc32_ieee_raw(&data), !want, "raw len {len}");

    for split in 0..=len {
      let mut hasher = Crc32IeeeHasher::new();
      hasher.update(&data[..split]);
      hasher.update(&data[split..]);
      assert_eq!(hasher.finalize(), want, "split len {len} at {split}");
      assert_eq!(
        hasher.finalize_raw(),
        !want,
        "raw split len {len} at {split}"
      );
      hasher.reset();
      hasher.update(&data);
      assert_eq!(hasher.finalize(), want, "reset len {len} at {split}");
    }
  }

  let large: Vec<u8> = (0_usize..16_387)
    .map(|idx| ((idx * 73 + 11) & 0xff) as u8)
    .collect();
  let want = ieee_crc32_bitwise(&large);
  let mut hasher = Crc32IeeeHasher::new();
  for chunk in large.chunks(13) {
    hasher.update(chunk);
  }
  assert_eq!(hasher.finalize(), want);
}
