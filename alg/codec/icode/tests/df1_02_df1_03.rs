use icode::{Buffer, Decode, Encode, Error, decode, encode};

#[derive(Encode, Decode, Debug, PartialEq)]
struct BaselineV1 {
  id: u32,
  tag: String,
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct ReservedV1 {
  id: u32,
  #[icode(reserved, default = 77)]
  legacy: u32,
  tag: String,
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct ReservedV2 {
  id: u32,
  #[icode(reserved, default = 77)]
  legacy: u32,
  tag: String,
  #[icode(default = 55)]
  extra: u16,
}

#[test]
fn struct_reserved_middle_slot_bidirectional_and_zero_bloat() {
  let v1_a = ReservedV1 {
    id: 11,
    legacy: 0,
    tag: "alpha".into(),
  };
  let v1_b = ReservedV1 {
    id: 11,
    legacy: 0xDEAD_BEEF,
    tag: "alpha".into(),
  };
  let b1_a = encode(&v1_a);
  let b1_b = encode(&v1_b);
  let b_base = encode(&BaselineV1 {
    id: 11,
    tag: "alpha".into(),
  });
  // Reserved slot emits zero payload bytes regardless of in-memory value or baseline length.
  assert_eq!(b1_a, b1_b);
  assert_eq!(b1_a.len(), b_base.len());

  let decoded_v2: ReservedV2 = decode(&b1_a).unwrap();
  assert_eq!(
    decoded_v2,
    ReservedV2 {
      id: 11,
      legacy: 77,
      tag: "alpha".into(),
      extra: 55,
    }
  );

  let v2_batch = vec![
    ReservedV2 {
      id: 1,
      legacy: 999,
      tag: "x".into(),
      extra: 10,
    },
    ReservedV2 {
      id: 2,
      legacy: 888,
      tag: "yy".into(),
      extra: 20,
    },
  ];
  let back_v1: Vec<ReservedV1> = decode(&encode(&v2_batch)).unwrap();
  assert_eq!(
    back_v1,
    vec![
      ReservedV1 {
        id: 1,
        legacy: 77,
        tag: "x".into(),
      },
      ReservedV1 {
        id: 2,
        legacy: 77,
        tag: "yy".into(),
      },
    ]
  );
}

#[derive(Encode, Decode, Debug, PartialEq, Clone, Copy)]
#[repr(u8)]
enum ClosedColor {
  Red,
  Green,
  Blue,
}

#[test]
fn closed_repr_u8_enum_zero_node_overhead() {
  let items = vec![
    ClosedColor::Red,
    ClosedColor::Green,
    ClosedColor::Blue,
    ClosedColor::Red,
    ClosedColor::Green,
    ClosedColor::Blue,
    ClosedColor::Red,
    ClosedColor::Green,
    ClosedColor::Blue,
  ];
  let raw = encode(&items);
  // len=9 (1B), BIT2 mode=3, base=0, 3 packed bytes, empty meta trailer=0 -> 7B total.
  assert_eq!(raw.len(), 7);
  assert_eq!(raw[raw.len() - 1], 0);
  assert_eq!(decode::<Vec<ClosedColor>>(&raw), Ok(items));
}

#[derive(Encode, Decode, Debug, PartialEq)]
#[icode(extensible)]
enum CmdV1 {
  Ping,
  Put {
    k: u32,
  },
  #[icode(other)]
  Unknown,
}

#[derive(Encode, Decode, Debug, PartialEq)]
#[icode(extensible)]
enum StrictCmdV1 {
  Ping,
  Put { k: u32 },
}

#[derive(Encode, Decode, Debug, PartialEq)]
#[icode(extensible)]
enum CmdV2 {
  Ping {
    #[icode(default = 9)]
    flags: u8,
  },
  Put {
    k: u32,
    #[icode(default = 100)]
    ttl: u32,
  },
  Delete {
    key: String,
  },
  #[icode(other)]
  Unknown,
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct Frame<C> {
  seq: u64,
  cmd: C,
  tail: u32,
}

#[test]
fn extensible_enum_evolution_tail_fields_and_unknown_skip() {
  // V1 -> V2: variant gains trailing #[icode(default)] fields.
  let v1_frames = vec![
    Frame {
      seq: 1,
      cmd: CmdV1::Ping,
      tail: 11,
    },
    Frame {
      seq: 2,
      cmd: CmdV1::Put { k: 42 },
      tail: 22,
    },
    Frame {
      seq: 3,
      cmd: CmdV1::Unknown,
      tail: 33,
    },
  ];
  let v1_raw = encode(&v1_frames);
  let as_v2: Vec<Frame<CmdV2>> = decode(&v1_raw).unwrap();
  assert_eq!(
    as_v2,
    vec![
      Frame {
        seq: 1,
        cmd: CmdV2::Ping { flags: 9 },
        tail: 11,
      },
      Frame {
        seq: 2,
        cmd: CmdV2::Put { k: 42, ttl: 100 },
        tail: 22,
      },
      Frame {
        seq: 3,
        cmd: CmdV2::Unknown,
        tail: 33,
      },
    ]
  );

  // V2 -> V1: unknown variant Delete is skipped O(1) and maps to Unknown while tail stays aligned.
  let v2_frames = vec![
    Frame {
      seq: 10,
      cmd: CmdV2::Delete { key: "gone".into() },
      tail: 77,
    },
    Frame {
      seq: 20,
      cmd: CmdV2::Ping { flags: 5 },
      tail: 88,
    },
    Frame {
      seq: 30,
      cmd: CmdV2::Put { k: 7, ttl: 999 },
      tail: 99,
    },
    Frame {
      seq: 40,
      cmd: CmdV2::Unknown,
      tail: 111,
    },
  ];
  let v2_raw = encode(&v2_frames);
  let mut buf = Buffer::new();
  assert_eq!(
    buf.decode::<Vec<Frame<CmdV1>>>(&v2_raw),
    Ok(vec![
      Frame {
        seq: 10,
        cmd: CmdV1::Unknown,
        tail: 77,
      },
      Frame {
        seq: 20,
        cmd: CmdV1::Ping,
        tail: 88,
      },
      Frame {
        seq: 30,
        cmd: CmdV1::Put { k: 7 },
        tail: 99,
      },
      Frame {
        seq: 40,
        cmd: CmdV1::Unknown,
        tail: 111,
      },
    ])
  );

  // Without #[icode(other)], unknown variants must fail with Error::Variant.
  assert_eq!(
    decode::<Vec<Frame<StrictCmdV1>>>(&v2_raw),
    Err(Error::Variant)
  );
  let only_other = encode(&CmdV2::Unknown);
  assert_eq!(decode::<StrictCmdV1>(&only_other), Err(Error::Variant));
  assert_eq!(decode::<CmdV1>(&only_other), Ok(CmdV1::Unknown));

  // Empty extensible enum batch writes zero inner nodes.
  let empty_v2: Vec<CmdV2> = Vec::new();
  let empty_raw = encode(&empty_v2);
  assert_eq!(empty_raw, [0, 0]);
  assert_eq!(decode::<Vec<CmdV1>>(&empty_raw), Ok(Vec::new()));
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct SingleByte(u8);

#[derive(Encode, Decode, Debug, PartialEq)]
struct EmptyUnit;

#[derive(Encode, Decode, Debug, PartialEq)]
struct WithUnit {
  tag: u8,
  unit: EmptyUnit,
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct BlobHead {
  data: Vec<u8>,
}

#[test]
fn empty_array_prefix_keeps_sole_node_payload() {
  type Row = ([u8; 0], SingleByte);
  let raw = [5, 4, 1];
  let row: Row = ([], SingleByte(5));
  assert_eq!(encode(&row), raw);
  assert_eq!(decode::<Row>(&raw), Ok(row));
  assert_eq!(decode::<Row>(&raw[1..]), Err(Error::Eof));
  let mut buf = Buffer::new();
  assert_eq!(buf.decode::<Row>(&raw[1..]), Err(Error::Eof));
  assert_eq!(buf.decode::<Row>(&raw), Ok(([], SingleByte(5))));

  let wide = ([] as [u16; 0], SingleByte(5));
  assert_eq!(encode(&wide), raw);
  assert_eq!(decode::<([u16; 0], SingleByte)>(&raw), Ok(wide));
  let pair = ([] as [u8; 0], [] as [u16; 0], SingleByte(5));
  assert_eq!(encode(&pair), raw);
  assert_eq!(
    buf.decode::<([u8; 0], [u16; 0], SingleByte)>(&raw),
    Ok(pair)
  );
  let prefixed = ([9u8], [] as [u8; 0], SingleByte(5));
  assert_eq!(
    decode::<([u8; 1], [u8; 0], SingleByte)>(&encode(&prefixed)),
    Ok(prefixed)
  );
}

#[test]
fn single_unit_and_nested_metadata_savings() {
  let single = encode(&SingleByte(5));
  assert_eq!(single, [5, 4, 1]);
  assert_eq!(decode::<SingleByte>(&single), Ok(SingleByte(5)));

  let unit = encode(&EmptyUnit);
  assert_eq!(unit, [0, 1]);
  assert_eq!(decode::<EmptyUnit>(&unit), Ok(EmptyUnit));

  let with_unit = encode(&WithUnit {
    tag: 9,
    unit: EmptyUnit,
  });
  // Root omits payload_len while EmptyUnit keeps its evolvable 1-byte node: [9, 9, 1, 0, 3].
  assert_eq!(with_unit, [9, 9, 1, 0, 3]);
  assert_eq!(
    decode::<WithUnit>(&with_unit),
    Ok(WithUnit {
      tag: 9,
      unit: EmptyUnit,
    })
  );

  // When root payload >= 128 bytes, omitting 2-byte varint payload_len cuts meta from 4B to 2B (50%).
  let blob = encode(&BlobHead {
    data: vec![7u8; 200],
  });
  let meta_len = usize::from(*blob.last().unwrap());
  assert_eq!(meta_len, 1);

  // Vec<Struct> keeps O(1/N) metadata overhead.
  let batch: Vec<SingleByte> = (0..1000).map(|i| SingleByte(i as u8)).collect();
  let batch_raw = encode(&batch);
  let batch_meta_len = usize::from(*batch_raw.last().unwrap());
  assert!(batch_meta_len <= 4);
}

#[test]
fn short_wide_integer_columns_compact() {
  let zeros = vec![0u64; 7];
  let zeros_raw = encode(&zeros);
  assert!(
    zeros_raw.len() <= 10,
    "7 zero u64s encoded to {} bytes",
    zeros_raw.len()
  );
  assert_eq!(decode::<Vec<u64>>(&zeros_raw), Ok(zeros));

  let same = vec![0x1122_3344_5566_7788u64; 7];
  let same_raw = encode(&same);
  assert_eq!(same_raw.len(), 11);
  assert_eq!(decode::<Vec<u64>>(&same_raw), Ok(same));

  let small = vec![1u64, 2, 3, 4, 5, 6, 7];
  let small_raw = encode(&small);
  assert_eq!(small_raw.len(), 10);
  assert_eq!(decode::<Vec<u64>>(&small_raw), Ok(small));

  let wide = vec![u64::MAX, 1, 2, 3, 4, 5, 6];
  assert_eq!(decode::<Vec<u64>>(&encode(&wide)), Ok(wide));

  let signed_zero = vec![0i64; 7];
  assert_eq!(decode::<Vec<i64>>(&encode(&signed_zero)), Ok(signed_zero));
  let signed_const = vec![-99i64; 7];
  assert_eq!(decode::<Vec<i64>>(&encode(&signed_const)), Ok(signed_const));
  let zero_u128 = vec![0u128; 5];
  assert!(encode(&zero_u128).len() <= 4);
  assert_eq!(decode::<Vec<u128>>(&encode(&zero_u128)), Ok(zero_u128));

  // Invalid short mode tag returns Error::Packing.
  let mut bad = zeros_raw;
  bad[1] = 9;
  assert_eq!(decode::<Vec<u64>>(&bad), Err(Error::Packing));
}

#[test]
fn sparse_u32_and_bool_columns_compact() {
  let mut col = vec![0u32; 1000];
  col[10] = 1;
  col[250] = 3;
  col[500] = 7;
  col[750] = 11;
  col[999] = 14;
  let raw = encode(&col);
  assert!(
    raw.len() <= 40,
    "sparse 1000-element u32 encoded to {} bytes",
    raw.len()
  );
  assert_eq!(decode::<Vec<u32>>(&raw), Ok(col));

  // Sparse column with large byte outliers (exceeds 4-bit range inside first PROBE).
  let mut big = vec![0u8; 1000];
  big[2] = 200;
  big[300] = 210;
  big[900] = 220;
  let big_raw = encode(&big);
  assert!(big_raw.len() <= 25);
  assert_eq!(decode::<Vec<u8>>(&big_raw), Ok(big));

  // Sparse bool columns (both dominant false and dominant true).
  let mut b_false = vec![false; 1000];
  b_false[5] = true;
  b_false[600] = true;
  let bf_raw = encode(&b_false);
  assert!(bf_raw.len() <= 20);
  assert_eq!(decode::<Vec<bool>>(&bf_raw), Ok(b_false));

  let mut b_true = vec![true; 1000];
  b_true[100] = false;
  b_true[800] = false;
  let bt_raw = encode(&b_true);
  assert!(bt_raw.len() <= 20);
  assert_eq!(decode::<Vec<bool>>(&bt_raw), Ok(b_true));

  // Malformed SPARSE streams are rejected strictly.
  // 1. outlier_cnt == 0
  assert_eq!(decode::<Vec<u8>>(&[8, 6, 0, 0, 0]), Err(Error::Packing));
  // 2. outlier_cnt >= n (n = 8, cnt = 8)
  assert_eq!(decode::<Vec<u8>>(&[8, 6, 0, 8, 0]), Err(Error::Packing));
  // 3. index >= n (n = 8, cnt = 1, delta = 8)
  assert_eq!(
    decode::<Vec<u8>>(&[8, 6, 0, 1, 8, 1, 0]),
    Err(Error::Packing)
  );
  // 4. outlier value == dominant
  assert_eq!(
    decode::<Vec<u8>>(&[8, 6, 5, 1, 0, 5, 0]),
    Err(Error::Packing)
  );
  // 5. invalid bool value in SPARSE
  assert_eq!(
    decode::<Vec<bool>>(&[24, 6, 0, 1, 2, 2, 0]),
    Err(Error::BitPattern)
  );
}

#[derive(Encode, Decode, Debug, PartialEq, Clone)]
struct EmptyPayloadV1 {
  #[icode(reserved)]
  _r: u8,
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct EmptyPayloadV2 {
  #[icode(reserved)]
  _r: u8,
  #[icode(default = 55)]
  added: u32,
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct UnitFieldStruct {
  unit: (),
}

#[derive(Encode, Decode, Debug, PartialEq)]
enum EmptyVariantEnum {
  A(EmptyPayloadV1),
  B(u8),
}

#[test]
fn root_zero_payload_tuple_and_canonical_meta_guards() {
  // Top-level tuples with zero-payload first elements roundtrip unambiguously.
  let p_u32 = (EmptyPayloadV1 { _r: 1 }, 42u32);
  let p_u32_raw = encode(&p_u32);
  assert_eq!(
    decode::<(EmptyPayloadV1, u32)>(&p_u32_raw),
    Ok((EmptyPayloadV1 { _r: 0 }, 42u32))
  );

  let u_str = (UnitFieldStruct { unit: () }, "hello".to_string());
  assert_eq!(
    decode::<(UnitFieldStruct, String)>(&encode(&u_str)),
    Ok(u_str)
  );

  let p_single = (EmptyPayloadV1 { _r: 2 }, SingleByte(5));
  assert_eq!(
    decode::<(EmptyPayloadV1, SingleByte)>(&encode(&p_single)),
    Ok((EmptyPayloadV1 { _r: 0 }, SingleByte(5)))
  );

  let p_pair = (EmptyPayloadV1 { _r: 3 }, EmptyPayloadV1 { _r: 4 });
  assert_eq!(
    decode::<(EmptyPayloadV1, EmptyPayloadV1)>(&encode(&p_pair)),
    Ok((EmptyPayloadV1 { _r: 0 }, EmptyPayloadV1 { _r: 0 }))
  );

  let prefix_prim = (5u8, EmptyPayloadV1 { _r: 6 });
  assert_eq!(
    decode::<(u8, EmptyPayloadV1)>(&encode(&prefix_prim)),
    Ok((5u8, EmptyPayloadV1 { _r: 0 }))
  );
  assert_eq!(
    decode::<Vec<EmptyPayloadV1>>(&encode(&vec![EmptyPayloadV1 { _r: 7 }; 2])),
    Ok(vec![EmptyPayloadV1 { _r: 0 }, EmptyPayloadV1 { _r: 0 }])
  );

  // A zero-payload root that opened after payload bytes omits payload_len (single meta byte).
  assert_eq!(encode(&(5u8, EmptyPayloadV1 { _r: 0 })), [5, 4, 1]);
  let prefix_raw = encode(&prefix_prim);
  assert_eq!(prefix_raw, [5, 4, 1]);
  assert_eq!(
    decode::<(u8, EmptyPayloadV1)>(&prefix_raw),
    Ok((5u8, EmptyPayloadV1 { _r: 0 }))
  );
  // A forged explicit zero payload_len for a node opened after payload bytes is rejected.
  assert_eq!(
    decode::<(u8, EmptyPayloadV1)>(&[5, 6, 0, 2]),
    Err(Error::Meta)
  );

  let vec_raw = encode(&vec![EmptyPayloadV1 { _r: 7 }; 2]);
  assert_eq!(vec_raw, [2, 4, 1]);
  assert_eq!(vec_raw.last(), Some(&1));
  assert_eq!(
    decode::<Vec<EmptyPayloadV1>>(&[2, 6, 0, 2]),
    Err(Error::Meta)
  );

  let opt_raw = encode(&Some(EmptyPayloadV1 { _r: 7 }));
  assert_eq!(opt_raw, [1, 4, 1]);
  assert_eq!(opt_raw.last(), Some(&1));
  assert_eq!(
    decode::<Option<EmptyPayloadV1>>(&opt_raw),
    Ok(Some(EmptyPayloadV1 { _r: 0 }))
  );
  assert_eq!(
    decode::<Option<EmptyPayloadV1>>(&[1, 6, 0, 2]),
    Err(Error::Meta)
  );

  let enum_raw = encode(&EmptyVariantEnum::A(EmptyPayloadV1 { _r: 7 }));
  assert_eq!(enum_raw, [0, 4, 1]);
  assert_eq!(enum_raw.last(), Some(&1));
  assert_eq!(
    decode::<EmptyVariantEnum>(&enum_raw),
    Ok(EmptyVariantEnum::A(EmptyPayloadV1 { _r: 0 }))
  );
  assert_eq!(decode::<EmptyVariantEnum>(&[0, 6, 0, 2]), Err(Error::Meta));

  // Evolution on tuple first element with unknown trailing field leaves subsequent elements aligned.
  let v2_tuple = (EmptyPayloadV2 { _r: 9, added: 123 }, 42u32);
  let v2_raw = encode(&v2_tuple);
  assert_eq!(
    decode::<(EmptyPayloadV1, u32)>(&v2_raw),
    Ok((EmptyPayloadV1 { _r: 0 }, 42u32))
  );

  // Forged root with has_len == 0 and sibling metadata (child < meta.len()) returns Error::Meta.
  assert_eq!(
    decode::<(EmptyUnit, EmptyUnit)>(&[0, 0, 2]),
    Err(Error::Meta)
  );

  // Forged sole zero-payload root with explicit has_len == 1, len == 0 returns Error::Meta.
  assert_eq!(decode::<EmptyUnit>(&[2, 0, 2]), Err(Error::Meta));
}

#[derive(Encode, Decode, Debug, PartialEq, Clone)]
struct OptsV1 {}

#[derive(Encode, Decode, Debug, PartialEq)]
struct OptsV2 {
  #[icode(default = 9)]
  limit: u32,
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct OnlySkipV1 {
  #[icode(skip, default = 3)]
  cache: u32,
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct OnlySkipV2 {
  #[icode(skip, default = 3)]
  cache: u32,
  #[icode(default = 7)]
  extra: u16,
}

#[test]
fn zero_slot_struct_evolves_with_trailing_defaults() {
  // Single struct bidirectional V1 <-> V2.
  let v1_raw = encode(&OptsV1 {});
  assert_eq!(v1_raw, [0, 1]);
  assert_eq!(decode::<OptsV2>(&v1_raw), Ok(OptsV2 { limit: 9 }));

  let v2_raw = encode(&OptsV2 { limit: 42 });
  assert_eq!(decode::<OptsV1>(&v2_raw), Ok(OptsV1 {}));

  // Batch Vec bidirectional V1 <-> V2.
  let batch_v1 = vec![OptsV1 {}, OptsV1 {}, OptsV1 {}];
  let batch_v1_raw = encode(&batch_v1);
  assert_eq!(
    decode::<Vec<OptsV2>>(&batch_v1_raw),
    Ok(vec![
      OptsV2 { limit: 9 },
      OptsV2 { limit: 9 },
      OptsV2 { limit: 9 },
    ])
  );
  let batch_v2 = vec![OptsV2 { limit: 1 }, OptsV2 { limit: 2 }];
  assert_eq!(
    decode::<Vec<OptsV1>>(&encode(&batch_v2)),
    Ok(vec![OptsV1 {}, OptsV1 {}])
  );

  // All-skip struct bidirectional V1 <-> V2.
  let skip_v1_raw = encode(&OnlySkipV1 { cache: 99 });
  assert_eq!(
    decode::<OnlySkipV2>(&skip_v1_raw),
    Ok(OnlySkipV2 { cache: 3, extra: 7 })
  );
  let skip_v2_raw = encode(&OnlySkipV2 {
    cache: 99,
    extra: 15,
  });
  assert_eq!(
    decode::<OnlySkipV1>(&skip_v2_raw),
    Ok(OnlySkipV1 { cache: 3 })
  );

  // Large batch of zero-slot structs keeps O(1/N) metadata overhead (<= 2B).
  let big_batch = vec![OptsV1 {}; 1000];
  let big_raw = encode(&big_batch);
  let meta_len = usize::from(*big_raw.last().unwrap());
  assert!(meta_len <= 2);
}
