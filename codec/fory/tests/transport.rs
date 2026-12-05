use anydb_fory::{
  COMPRESS_MIN, Frame, FrameBody, FrameCodec, SPLIT_RECORD_SIZE, SPLIT_VALUE_MAX, SplitHelper,
  SplitJoiner,
};

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

fn payload(size: usize) -> Vec<u8> {
  (0..size).map(|index| (index % 251) as u8).collect()
}

#[test]
fn split_boundary_round_trip() {
  let key = b"table/row";
  for size in [79 * 1024, 80 * 1024, 100 * 1024, 512 * 1024] {
    let value = payload(size);
    let part_li = SplitHelper::split(key, &value).unwrap();
    if size <= SPLIT_RECORD_SIZE {
      assert_eq!(part_li.len(), 1, "size {size}");
      assert_eq!(part_li[0].suffix, 0);
    } else {
      assert!(part_li.len() > 1, "size {size}");
      assert_eq!(part_li[0].suffix, 1);
    }
    let joined = SplitHelper::join(part_li).unwrap();
    assert_eq!(joined.value, value, "size {size}");
  }
}

#[test]
fn split_version_part_round_trips() {
  let key = b"table/row";
  let value = payload(200 * 1024);
  let mut part_li = SplitHelper::split(key, &value).unwrap();
  part_li.push(SplitHelper::version_part(key, b"v7"));
  let joined = SplitHelper::join(part_li).unwrap();
  assert_eq!(joined.value, value);
  assert_eq!(joined.version.as_deref(), Some(&b"v7"[..]));
}

#[test]
fn joiner_rejects_broken_chunk() {
  let mut joiner = SplitJoiner::new();
  joiner.push(3, b"c").unwrap();
  joiner.push(1, b"a").unwrap();
  assert!(joiner.clone().finish().is_err());

  let mut duplicate = SplitJoiner::new();
  duplicate.push(1, b"a").unwrap();
  assert!(duplicate.push(1, b"a").is_err());

  let mut mixed = SplitJoiner::new();
  mixed.push(0, b"a").unwrap();
  assert!(mixed.push(1, b"b").is_err());
}

#[test]
fn short_payload_skip_framing() {
  let raw = payload(COMPRESS_MIN - 1);
  let packed = Frame::pack_adaptive(&raw).unwrap();
  assert_eq!(packed, raw);
  assert!(!Frame::is_frame(&packed));
  assert_eq!(Frame::unpack(&packed).unwrap().as_ref(), raw.as_slice());
}

#[test]
fn compressible_payload_uses_lz4() {
  let raw = vec![7u8; 256 * 1024];
  let packed = Frame::pack_adaptive(&raw).unwrap();
  assert!(Frame::is_frame(&packed));
  assert!(packed.len() < raw.len());
  match Frame::unpack(&packed).unwrap() {
    FrameBody::Owned(decoded) => assert_eq!(decoded, raw),
    FrameBody::Borrowed(_) => panic!("lz4 frame must be owned"),
  }
}

#[test]
fn incompressible_payload_stays_raw() {
  // A xorshift stream is genuinely incompressible, unlike a periodic input.
  let mut state = 0x1234_5678_9abc_def0u64;
  let raw: Vec<u8> = (0..4096)
    .map(|_| {
      state ^= state << 13;
      state ^= state >> 7;
      state ^= state << 17;
      state as u8
    })
    .collect();
  let packed = Frame::pack_adaptive(&raw).unwrap();
  assert!(!Frame::is_frame(&packed));
  assert_eq!(packed, raw);
}

#[test]
fn split_suffix_round_trips() {
  let prefix = b"table/row";
  for suffix in [0, 1, 5, 127, 128, 255, 256, -1, -128, i64::MIN, i64::MAX] {
    let key = SplitHelper::suffix_key(prefix, suffix);
    assert_eq!(
      SplitHelper::decode_suffix(prefix, &key).expect("suffix decodes"),
      suffix
    );
  }
  assert!(SplitHelper::decode_suffix(b"other", b"table/row\x14").is_err());
}

#[test]
fn frame_checksum_rejects_corruption() {
  let raw = vec![3u8; 4096];
  let mut packed = Frame::pack(&raw, FrameCodec::Lz4).unwrap();
  let last = packed.len() - 1;
  packed[last] ^= 0xff;
  assert!(Frame::unpack(&packed).is_err());

  let mut raw_frame = Frame::pack(&raw, FrameCodec::None).unwrap();
  let last = raw_frame.len() - 1;
  raw_frame[last] ^= 0xff;
  assert!(Frame::unpack(&raw_frame).is_err());
}

/// Payload whose LZ4 savings stay inside the 16-byte frame header cost.
fn border_payload() -> Vec<u8> {
  let mut state = 0xdead_beef ^ 512u64;
  let mut raw: Vec<u8> = (0..512)
    .map(|_| {
      state ^= state << 13;
      state ^= state >> 7;
      state ^= state << 17;
      state as u8
    })
    .collect();
  let fill = raw[0];
  let tail = raw.len() - 19;
  raw[tail..].fill(fill);
  raw
}

#[test]
fn adaptive_frame_stays_raw_when_framing_would_grow() {
  const HEADER_LEN: usize = 16;
  let raw = border_payload();
  let compressed = Frame::pack(&raw, FrameCodec::Lz4).unwrap();
  // The framed copy is larger than the raw payload, so it must be discarded.
  assert!(compressed.len() >= raw.len());
  assert!(compressed.len() < raw.len() + HEADER_LEN);
  let packed = Frame::pack_adaptive(&raw).unwrap();
  assert_eq!(packed, raw);
  assert_eq!(Frame::unpack(&packed).unwrap().as_ref(), raw.as_slice());
}

#[test]
fn frame_magic_prefix_is_always_framed() {
  let mut raw = b"PFRA".to_vec();
  raw.extend_from_slice(&[7, 8, 9]);
  let packed = Frame::pack_adaptive(&raw).unwrap();
  assert!(Frame::is_frame(&packed));
  assert_eq!(Frame::unpack(&packed).unwrap().as_ref(), raw.as_slice());
}

#[test]
fn split_keeps_each_part_within_the_value_limit() {
  let key = b"table/row";
  let value = payload(SPLIT_VALUE_MAX * 2 + 1);
  let part_li = SplitHelper::split(key, &value).unwrap();
  assert!(
    part_li
      .iter()
      .all(|part| part.value.len() <= SPLIT_VALUE_MAX)
  );
  assert_eq!(SplitHelper::join(part_li).unwrap().value, value);
}

#[test]
fn split_suffix_rejects_non_canonical_form() {
  const CODE_INT_ZERO: u8 = 0x14;
  let prefix = b"table/row";
  let mut leading_zero = prefix.to_vec();
  leading_zero.extend_from_slice(&[CODE_INT_ZERO + 2, 0, 5]);
  assert!(SplitHelper::decode_suffix(prefix, &leading_zero).is_err());

  let mut negative_zero = prefix.to_vec();
  negative_zero.extend_from_slice(&[CODE_INT_ZERO - 1, 0xff]);
  assert!(SplitHelper::decode_suffix(prefix, &negative_zero).is_err());
}
