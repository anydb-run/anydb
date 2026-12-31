use std::thread;

use tier_codec::{
  CodecError, CodecKind, DEFAULT_MAX_FRAME_RAW_BYTES, DEFAULT_MAX_WINDOW_LOG,
  DEFAULT_SCRATCH_RETAIN_BYTES, DefaultCodecPolicy, FRAME_FLAG_HAS_DICT_ID, TierProfile,
  pack_crc_frame, unpack_crc_frame, with_local_tier_codec,
};

fn test_crc32(data: &[u8]) -> u32 {
  let mut crc = !0_u32;
  for &byte in data {
    crc ^= u32::from(byte);
    for _ in 0..8 {
      let mask = (crc & 1).wrapping_neg();
      crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
    }
  }
  !crc
}

#[test]
fn thread_local_codec_reuse_and_teardown() {
  thread::scope(|scope| {
    for limit in [1024, 2048, 4096, 8192] {
      scope.spawn(move || {
        with_local_tier_codec(|codec| {
          assert_eq!(codec.scratch_retain_bytes(), DEFAULT_SCRATCH_RETAIN_BYTES);
          codec.set_scratch_retain_bytes(limit);
          Ok(())
        })
        .unwrap();

        let payload = vec![b'x'; limit];
        let policy = DefaultCodecPolicy::new();
        let frame = pack_crc_frame(&[], TierProfile::Hot, &payload, &policy, test_crc32).unwrap();
        assert_eq!(frame[0], CodecKind::Lz4Fast.tag());
        assert_eq!(
          unpack_crc_frame(&[], &frame, limit, test_crc32).unwrap(),
          payload
        );
        let retained = with_local_tier_codec(|codec| Ok(codec.scratch_retain_bytes())).unwrap();
        assert_eq!(retained, limit);
      });
    }
  });
}

#[test]
fn crc_frame_roundtrip_and_corruption_guards() {
  // Re-entrant `with_local_tier_codec` fails explicitly with `CodecBusy` instead of silently allocating.
  let nested = with_local_tier_codec(|_outer| with_local_tier_codec(|_inner| Ok(())));
  assert_eq!(nested, Err(CodecError::CodecBusy));

  let policy = DefaultCodecPolicy {
    max_frame_raw_bytes: 64 * 1024,
    ..DefaultCodecPolicy::new()
  };
  let compressible = b"framed-lz4-payload-0123456789abcdef-".repeat(64);
  for magic in [&b""[..], &b"TCF1"[..]] {
    for payload in [&b""[..], &b"short"[..], compressible.as_slice()] {
      let frame = pack_crc_frame(magic, TierProfile::Hot, payload, &policy, test_crc32).unwrap();
      assert!(frame.starts_with(magic));
      let decoded = unpack_crc_frame(magic, &frame, 64 * 1024, test_crc32).unwrap();
      assert_eq!(decoded, payload);

      // Truncated frame or wrong magic fails with CorruptInput.
      assert!(matches!(
        unpack_crc_frame(magic, &frame[..frame.len() - 1], 64 * 1024, test_crc32),
        Err(CodecError::CorruptInput)
      ));
      if !magic.is_empty() {
        let mut bad_magic = frame.clone();
        bad_magic[0] ^= 0x01;
        assert!(matches!(
          unpack_crc_frame(magic, &bad_magic, 64 * 1024, test_crc32),
          Err(CodecError::CorruptInput)
        ));
      }

      // Corrupted header, payload, or CRC trailer fails verification.
      for idx in [magic.len(), magic.len() + 1, frame.len() - 1] {
        let mut tampered = frame.clone();
        tampered[idx] ^= 0x01;
        assert!(matches!(
          unpack_crc_frame(magic, &tampered, 64 * 1024, test_crc32),
          Err(CodecError::CorruptInput)
        ));
      }
    }
  }

  // Raw frame omits 4-byte raw_len (saving 4B per uncompressed frame) and never touches TLS codec.
  let small_policy = DefaultCodecPolicy {
    max_frame_raw_bytes: 1024,
    ..DefaultCodecPolicy::new()
  };
  let small_frame = pack_crc_frame(
    b"TCF1",
    TierProfile::Hot,
    b"abcd",
    &small_policy,
    test_crc32,
  )
  .unwrap();
  assert_eq!(small_frame.len(), 4 + 1 + 4 + 4);
  assert_eq!(&small_frame[..4], b"TCF1");
  assert_eq!(small_frame[4], CodecKind::Raw.tag());
  assert_eq!(&small_frame[5..9], b"abcd");

  // Calling Raw pack/unpack inside an active `with_local_tier_codec` borrow succeeds, proving TLS is untouched.
  with_local_tier_codec(|_active| {
    let raw_again = pack_crc_frame(
      b"TCF1",
      TierProfile::Hot,
      b"abcd",
      &small_policy,
      test_crc32,
    )?;
    assert_eq!(raw_again, small_frame);
    let dec_raw = unpack_crc_frame(b"TCF1", &raw_again, 1024, test_crc32)?;
    assert_eq!(dec_raw, b"abcd");
    Ok(())
  })
  .unwrap();

  // Explicit `min_saving_bps` policy falls back to Raw directly when net savings fall short.
  let strict_policy = DefaultCodecPolicy::new().with_min_saving_bps(9_900);
  let strict_frame = pack_crc_frame(
    b"TCF1",
    TierProfile::Hot,
    &compressible,
    &strict_policy,
    test_crc32,
  )
  .unwrap();
  assert_eq!(strict_frame[4], CodecKind::Raw.tag());
  assert_eq!(strict_frame.len(), 4 + 1 + compressible.len() + 4);
  assert_eq!(
    unpack_crc_frame(b"TCF1", &strict_frame, 64 * 1024, test_crc32).unwrap(),
    compressible
  );

  // `RawLenExceeded` checks on unpack and pack.
  assert!(matches!(
    unpack_crc_frame(b"TCF1", &small_frame, 3, test_crc32),
    Err(CodecError::RawLenExceeded {
      raw_len: 4,
      max_raw_bytes: 3
    })
  ));
  let tiny_cap_policy = DefaultCodecPolicy {
    max_frame_raw_bytes: 3,
    ..DefaultCodecPolicy::new()
  };
  assert!(matches!(
    pack_crc_frame(
      b"TCF1",
      TierProfile::Hot,
      b"abcd",
      &tiny_cap_policy,
      test_crc32
    ),
    Err(CodecError::RawLenExceeded {
      raw_len: 4,
      max_raw_bytes: 3
    })
  ));

  // Compressed frame with reserved `FRAME_FLAG_HAS_DICT_ID` reports `DictRequired(dict_id)`;
  // Raw frame with `FRAME_FLAG_HAS_DICT_ID` is rejected as `CorruptInput`.
  let mut raw_dict_flag = small_frame.clone();
  raw_dict_flag[4] = CodecKind::Raw.tag() | FRAME_FLAG_HAS_DICT_ID;
  let rdf_crc = test_crc32(&raw_dict_flag[..raw_dict_flag.len() - 4]);
  let rdf_end = raw_dict_flag.len() - 4;
  raw_dict_flag[rdf_end..].copy_from_slice(&rdf_crc.to_le_bytes());
  assert!(matches!(
    unpack_crc_frame(b"TCF1", &raw_dict_flag, 1024, test_crc32),
    Err(CodecError::CorruptInput)
  ));

  let mut dict_frame = vec![
    b'T',
    b'C',
    b'F',
    b'1',
    CodecKind::MzstdSolidSubBlock.tag() | FRAME_FLAG_HAS_DICT_ID,
  ];
  dict_frame.extend_from_slice(&128_u32.to_le_bytes());
  dict_frame.extend_from_slice(&42_u32.to_le_bytes());
  let dict_crc = test_crc32(&dict_frame);
  dict_frame.extend_from_slice(&dict_crc.to_le_bytes());
  assert!(matches!(
    unpack_crc_frame(b"TCF1", &dict_frame, 1024, test_crc32),
    Err(CodecError::DictRequired(42))
  ));

  // Unknown tag / unrecognized flags bit returns `UnknownCodecTag`.
  let mut bad_tag = small_frame;
  bad_tag[4] = 0xFE;
  let bad_tag_crc = test_crc32(&bad_tag[..bad_tag.len() - 4]);
  let b_end = bad_tag.len() - 4;
  bad_tag[b_end..].copy_from_slice(&bad_tag_crc.to_le_bytes());
  assert!(matches!(
    unpack_crc_frame(b"TCF1", &bad_tag, 1024, test_crc32),
    Err(CodecError::UnknownCodecTag(0xFE))
  ));
}

#[test]
fn nested_borrow_rejects_locking_paths_and_rounds_restore() {
  let policy = DefaultCodecPolicy {
    max_frame_raw_bytes: 64 * 1024,
    ..DefaultCodecPolicy::new()
  };
  let small_policy = DefaultCodecPolicy {
    max_frame_raw_bytes: 1024,
    ..DefaultCodecPolicy::new()
  };
  let compressible = b"framed-busy-payload-0123456789abcdef-".repeat(64);
  let hot_frame = pack_crc_frame(
    b"TCF1",
    TierProfile::Hot,
    &compressible,
    &policy,
    test_crc32,
  )
  .unwrap();
  let warm_frame = pack_crc_frame(
    b"TCF1",
    TierProfile::Warm,
    &compressible,
    &policy,
    test_crc32,
  )
  .unwrap();
  let raw_frame = pack_crc_frame(
    b"TCF1",
    TierProfile::Hot,
    b"abcd",
    &small_policy,
    test_crc32,
  )
  .unwrap();

  // While the TLS codec is borrowed, every path that locks it fails fast with `CodecBusy`,
  // while Raw pack/unpack stay usable without touching TLS.
  with_local_tier_codec(|_active| {
    assert!(matches!(
      with_local_tier_codec(|_inner| Ok(())),
      Err(CodecError::CodecBusy)
    ));
    for tier in [TierProfile::Hot, TierProfile::Warm] {
      assert!(matches!(
        pack_crc_frame(b"TCF1", tier, &compressible, &policy, test_crc32),
        Err(CodecError::CodecBusy)
      ));
    }
    for frame in [&hot_frame, &warm_frame] {
      assert!(matches!(
        unpack_crc_frame(b"TCF1", frame, 64 * 1024, test_crc32),
        Err(CodecError::CodecBusy)
      ));
    }
    let raw_again = pack_crc_frame(
      b"TCF1",
      TierProfile::Hot,
      b"abcd",
      &small_policy,
      test_crc32,
    )?;
    assert_eq!(raw_again, raw_frame);
    assert_eq!(
      unpack_crc_frame(b"TCF1", &raw_again, 1024, test_crc32)?,
      b"abcd"
    );
    Ok(())
  })
  .unwrap();

  // Repeated rounds after the outer borrow is released exercise reuse and all guards.
  for round in 0..3 {
    assert_eq!(
      with_local_tier_codec(|codec| Ok(codec.max_frame_raw_bytes())).unwrap(),
      DEFAULT_MAX_FRAME_RAW_BYTES
    );
    let raw_again = pack_crc_frame(
      b"TCF1",
      TierProfile::Hot,
      b"abcd",
      &small_policy,
      test_crc32,
    )
    .unwrap();
    assert_eq!(raw_again, raw_frame);
    assert_eq!(
      unpack_crc_frame(b"TCF1", &raw_again, 1024, test_crc32).unwrap(),
      b"abcd"
    );

    for tier in [TierProfile::Hot, TierProfile::Warm] {
      let bound = 64 * 1024;
      let frame = pack_crc_frame(b"TCF1", tier, &compressible, &policy, test_crc32).unwrap();
      let decoded = unpack_crc_frame(b"TCF1", &frame, bound, test_crc32).unwrap();
      assert_eq!(decoded, compressible, "round {round}");

      // Truncated frame rejected in every round.
      assert!(matches!(
        unpack_crc_frame(b"TCF1", &frame[..frame.len() - 1], bound, test_crc32),
        Err(CodecError::CorruptInput)
      ));

      // Corrupted body without CRC repair rejected in every round.
      let mut corrupted = frame.clone();
      let mid = corrupted.len() - 5;
      corrupted[mid] ^= 0x01;
      assert!(matches!(
        unpack_crc_frame(b"TCF1", &corrupted, bound, test_crc32),
        Err(CodecError::CorruptInput)
      ));

      // Unknown codec tag with a valid CRC rejected in every round.
      let mut bad_tag = frame.clone();
      bad_tag[4] = 0xFE;
      let crc_end = bad_tag.len() - 4;
      let tag_crc = test_crc32(&bad_tag[..crc_end]);
      bad_tag[crc_end..].copy_from_slice(&tag_crc.to_le_bytes());
      assert!(matches!(
        unpack_crc_frame(b"TCF1", &bad_tag, bound, test_crc32),
        Err(CodecError::UnknownCodecTag(0xFE))
      ));
    }
  }
}

#[test]
fn unpack_honors_caller_limit_and_restores_tls_bounds() {
  let policy = DefaultCodecPolicy {
    max_frame_raw_bytes: 64 * 1024,
    ..DefaultCodecPolicy::new()
  };
  let payload = b"caller-limit-payload-0123456789abcdef-".repeat(128);
  assert!(payload.len() > 4096);
  let frame = pack_crc_frame(b"TCF1", TierProfile::Hot, &payload, &policy, test_crc32).unwrap();
  assert_eq!(frame[4], CodecKind::Lz4Fast.tag());

  // Configure a TLS codec bound smaller than the caller-supplied decode bound.
  with_local_tier_codec(|codec| {
    let win = codec.max_window_log();
    codec.set_limits(1024, win)
  })
  .unwrap();

  // A larger caller bound must be honored even though TLS holds a tighter limit.
  assert_eq!(
    unpack_crc_frame(b"TCF1", &frame, 64 * 1024, test_crc32).unwrap(),
    payload
  );
  assert_eq!(
    with_local_tier_codec(|codec| Ok((codec.max_frame_raw_bytes(), codec.max_window_log())))
      .unwrap(),
    (1024, DEFAULT_MAX_WINDOW_LOG)
  );

  // A smaller caller bound rejects before touching TLS and leaks nothing.
  assert!(matches!(
    unpack_crc_frame(b"TCF1", &frame, 2048, test_crc32),
    Err(CodecError::RawLenExceeded {
      raw_len,
      max_raw_bytes: 2048,
    }) if raw_len == payload.len()
  ));
  assert_eq!(
    with_local_tier_codec(|codec| Ok(codec.max_frame_raw_bytes())).unwrap(),
    1024
  );

  // A compressed decode failure inside the temporary bound still restores TLS limits.
  let mut bogus = Vec::new();
  bogus.extend_from_slice(b"TCF1");
  bogus.push(CodecKind::Lz4Fast.tag());
  bogus.extend_from_slice(&4096_u32.to_le_bytes());
  bogus.extend_from_slice(&[0xFF_u8; 32]);
  let bogus_crc = test_crc32(&bogus);
  bogus.extend_from_slice(&bogus_crc.to_le_bytes());
  assert!(matches!(
    unpack_crc_frame(b"TCF1", &bogus, 64 * 1024, test_crc32),
    Err(CodecError::CorruptInput) | Err(CodecError::DecompressLenMismatch { .. })
  ));
  assert_eq!(
    with_local_tier_codec(|codec| Ok(codec.max_frame_raw_bytes())).unwrap(),
    1024
  );

  // Restore default TLS bounds for later work on this thread.
  with_local_tier_codec(|codec| {
    codec.set_limits(DEFAULT_MAX_FRAME_RAW_BYTES, DEFAULT_MAX_WINDOW_LOG)
  })
  .unwrap();
}
