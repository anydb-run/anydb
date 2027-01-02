use icode::{
  Buffer, Decode, Encode, Error, decode_compat, decode_exact, decode_prefix, encode, encode_prefix,
  encode_prefix_into,
};

#[derive(Encode, Decode, Debug, PartialEq, Clone)]
struct V1 {
  id: u32,
  name: String,
}

#[derive(Encode, Decode, Debug, PartialEq, Clone)]
struct V2 {
  id: u32,
  name: String,
  #[icode(default = 42)]
  extra: u64,
}

#[derive(Encode, Decode, Debug, PartialEq, Clone)]
struct OuterV1 {
  head: u8,
  inner: V1,
}

#[derive(Encode, Decode, Debug, PartialEq, Clone)]
struct OuterV2 {
  head: u8,
  inner: V2,
}

#[derive(Encode, Decode, Debug, PartialEq)]
#[icode(extensible)]
enum ExtV1 {
  Alpha,
  Beta {
    x: u32,
  },
  #[icode(other)]
  Other,
}

#[derive(Encode, Decode, Debug, PartialEq)]
#[icode(extensible)]
enum ExtV2 {
  Alpha,
  Beta {
    x: u32,
    #[icode(default = 7)]
    y: u16,
  },
  Gamma {
    msg: String,
  },
  #[icode(other)]
  Other,
}

#[test]
fn decode_exact_rejects_trailing_bytes_and_schema_drift() {
  let v1 = V1 {
    id: 7,
    name: "ok".into(),
  };
  let raw_v1 = encode(&v1);
  assert_eq!(decode_exact::<V1>(&raw_v1), Ok(v1.clone()));

  // Trailing byte appended to frame is rejected.
  let mut trailing = raw_v1.clone();
  trailing.push(0);
  assert!(decode_exact::<V1>(&trailing).is_err());

  // Unknown trailing fields in newer schema are strictly rejected (top-level and nested).
  let v2 = V2 {
    id: 7,
    name: "ok".into(),
    extra: 99,
  };
  let raw_v2 = encode(&v2);
  assert_eq!(decode_exact::<V1>(&raw_v2), Err(Error::Trailing));

  let outer_v2 = OuterV2 {
    head: 1,
    inner: v2.clone(),
  };
  assert_eq!(
    decode_exact::<OuterV1>(&encode(&outer_v2)),
    Err(Error::Trailing)
  );

  // Missing defaultable fields in older schema are strictly rejected (zero silent default/zero-fill).
  assert_eq!(decode_exact::<V2>(&raw_v1), Err(Error::Eof));
  let outer_v1 = OuterV1 { head: 1, inner: v1 };
  assert_eq!(decode_exact::<OuterV2>(&encode(&outer_v1)), Err(Error::Eof));

  // Extensible enum unknown newer variant or trailing variant field is rejected by decode_exact.
  let ext_v2_gamma = encode(&ExtV2::Gamma {
    msg: "new-variant".into(),
  });
  assert!(matches!(
    decode_exact::<ExtV1>(&ext_v2_gamma),
    Err(Error::Variant | Error::Trailing)
  ));
  let ext_v2_beta = encode(&ExtV2::Beta { x: 10, y: 20 });
  assert_eq!(decode_exact::<ExtV1>(&ext_v2_beta), Err(Error::Trailing));
}

#[test]
fn decode_compat_reports_skipped_fields_flag() {
  let v1 = V1 {
    id: 1,
    name: "a".into(),
  };
  let v2 = V2 {
    id: 1,
    name: "a".into(),
    extra: 123,
  };

  // Same-schema roundtrip reports skipped_fields = false.
  assert_eq!(decode_compat::<V1>(&encode(&v1)), Ok((v1.clone(), false)));
  assert_eq!(decode_compat::<V2>(&encode(&v2)), Ok((v2.clone(), false)));

  // Older reader decoding newer payload skips trailing field and reports skipped_fields = true.
  assert_eq!(decode_compat::<V1>(&encode(&v2)), Ok((v1.clone(), true)));

  // Nested unknown trailing field propagates skipped_fields = true.
  let outer_v2 = OuterV2 { head: 9, inner: v2 };
  assert_eq!(
    decode_compat::<OuterV1>(&encode(&outer_v2)),
    Ok((
      OuterV1 {
        head: 9,
        inner: v1.clone(),
      },
      true
    ))
  );

  // Newer reader filling default for missing field did not skip unknown fields.
  assert_eq!(
    decode_compat::<V2>(&encode(&v1)),
    Ok((
      V2 {
        id: 1,
        name: "a".into(),
        extra: 42,
      },
      false
    ))
  );

  // Extensible enum unknown variant reports skipped_fields = true.
  let ext_gamma = encode(&ExtV2::Gamma { msg: "hi".into() });
  assert_eq!(decode_compat::<ExtV1>(&ext_gamma), Ok((ExtV1::Other, true)));
  let ext_beta = encode(&ExtV2::Beta { x: 5, y: 9 });
  assert_eq!(
    decode_compat::<ExtV1>(&ext_beta),
    Ok((ExtV1::Beta { x: 5 }, true))
  );

  // Buffer reuse preserves clean per-call skipped_fields reset.
  let mut buf = Buffer::new();
  assert_eq!(
    buf.decode_compat::<OuterV1>(&encode(&OuterV2 {
      head: 0,
      inner: V2 {
        id: 2,
        name: "b".into(),
        extra: 8,
      },
    })),
    Ok((
      OuterV1 {
        head: 0,
        inner: V1 {
          id: 2,
          name: "b".into(),
        },
      },
      true
    ))
  );
  let raw_v2 = encode(&V2 {
    id: 3,
    name: "c".into(),
    extra: 9,
  });
  let raw_v1 = encode(&V1 {
    id: 4,
    name: "d".into(),
  });
  assert_eq!(
    buf.decode_compat::<V1>(&raw_v2),
    Ok((
      V1 {
        id: 3,
        name: "c".into(),
      },
      true
    ))
  );
  assert_eq!(
    buf.decode_compat::<V1>(&raw_v1),
    Ok((
      V1 {
        id: 4,
        name: "d".into(),
      },
      false
    ))
  );
}

#[test]
fn decode_prefix_consumes_exact_frame_and_leaves_tail() {
  let a = V1 {
    id: 10,
    name: "first".into(),
  };
  let b = V2 {
    id: 20,
    name: "second".into(),
    extra: 777,
  };
  let mut stream = encode_prefix(&a);
  encode_prefix_into(&b, &mut stream);
  stream.extend_from_slice(b"unparsed-tail");

  let (dec_a, used_a) = decode_prefix::<V1>(&stream).unwrap();
  assert_eq!(dec_a, a);
  let (dec_b, used_b) = decode_prefix::<V2>(&stream[used_a..]).unwrap();
  assert_eq!(dec_b, b);
  assert_eq!(&stream[used_a + used_b..], b"unparsed-tail");

  // Buffer::encode_prefix_into + Buffer::decode_prefix roundtrip and strictness check.
  let mut buf = Buffer::new();
  let mut streamed = Vec::new();
  buf.encode_prefix_into(&b, &mut streamed);
  streamed.push(0xAA);
  assert_eq!(buf.decode_prefix::<V1>(&streamed), Err(Error::Trailing));
  let (dec_b2, used_b2) = buf.decode_prefix::<V2>(&streamed).unwrap();
  assert_eq!(dec_b2, b);
  assert_eq!(&streamed[used_b2..], &[0xAA]);

  // Truncated prefixed frame fails with Error::Eof.
  let full_prefix = encode_prefix(&a);
  for cut in 0..full_prefix.len() {
    assert!(
      decode_prefix::<V1>(&full_prefix[..cut]).is_err(),
      "cut={cut}"
    );
  }
}
