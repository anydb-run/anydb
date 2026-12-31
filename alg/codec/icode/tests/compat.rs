//! Schema evolution: fields appended at the end of a struct stay readable in
//! both directions, including nested structs inside the new fields.

mod common;

use icode::{Buffer, Decode, Encode, decode, encode};

#[derive(Encode, Decode, Debug, PartialEq, Clone)]
struct PointV1 {
  x: i32,
  y: i32,
}

#[derive(Encode, Decode, Debug, PartialEq, Clone, Default)]
struct Meta {
  label: String,
  w: f32,
}

#[derive(Encode, Decode, Debug, PartialEq, Clone)]
struct PointV2 {
  x: i32,
  y: i32,
  #[icode(default)]
  z: i32,
  #[icode(default)]
  meta: Meta,
  #[icode(default)]
  tag_li: Vec<Meta>,
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct DocV1 {
  title: String,
  point_li: Vec<PointV1>,
  after: u8,
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct DocV2 {
  title: String,
  point_li: Vec<PointV2>,
  after: u8,
  #[icode(default)]
  extra: Option<Meta>,
}

fn v2(i: i32) -> PointV2 {
  PointV2 {
    x: i,
    y: -i,
    z: i * 10,
    meta: Meta {
      label: format!("m{i}"),
      w: i as f32,
    },
    tag_li: vec![Meta::default(); (i % 3) as usize],
  }
}

#[test]
fn old_reads_new() {
  let doc = DocV2 {
    title: "t".into(),
    point_li: (0..50).map(v2).collect(),
    after: 9,
    extra: Some(Meta::default()),
  };
  common::roundtrip(&doc);
  let old: DocV1 = decode(&encode(&doc)).unwrap();
  assert_eq!(old.title, "t");
  assert_eq!(old.after, 9);
  assert_eq!(old.point_li.len(), 50);
  assert!(
    old
      .point_li
      .iter()
      .enumerate()
      .all(|(i, p)| p.x == i as i32 && p.y == -(i as i32))
  );
}

#[test]
fn new_reads_old() {
  let doc = DocV1 {
    title: "old".into(),
    point_li: (0..20).map(|i| PointV1 { x: i, y: i + 1 }).collect(),
    after: 3,
  };
  let new: DocV2 = decode(&encode(&doc)).unwrap();
  assert_eq!(new.after, 3);
  assert_eq!(new.extra, None);
  for (i, p) in new.point_li.iter().enumerate() {
    let i = i as i32;
    assert_eq!((p.x, p.y, p.z), (i, i + 1, 0));
    assert_eq!(p.meta, Meta::default());
    assert!(p.tag_li.is_empty());
  }
}

#[derive(Encode, Decode, Debug, PartialEq, Clone, Copy)]
struct NonDefault(u16);

#[derive(Encode, Decode, Debug, PartialEq)]
#[icode(crate = ::icode)]
struct ConfigV1<'a> {
  host: &'a str,
}

#[derive(Encode, Decode, Debug, PartialEq)]
#[icode(crate = ::icode, default)]
struct ConfigV2<'a> {
  host: &'a str,
  #[icode(default = 8080)]
  port: u16,
  #[icode(default = "guest")]
  role: &'a str,
  #[icode(default = NonDefault(7))]
  limit: NonDefault,
  #[icode(skip, default = NonDefault(99))]
  local: NonDefault,
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct GenWrap<T> {
  head: T,
  #[icode(default = NonDefault(42))]
  tail: NonDefault,
}

#[test]
fn custom_default_and_container_attr() {
  let v1 = vec![
    ConfigV1 { host: "a" },
    ConfigV1 { host: "b" },
    ConfigV1 { host: "c" },
  ];
  let raw = encode(&v1);
  let v2: Vec<ConfigV2<'_>> = decode(&raw).unwrap();
  assert_eq!(
    v2,
    ["a", "b", "c"].map(|host| ConfigV2 {
      host,
      port: 8080,
      role: "guest",
      limit: NonDefault(7),
      local: NonDefault(99),
    })
  );

  let raw_v2 = encode(&v2);
  let back_v1: Vec<ConfigV1<'_>> = decode(&raw_v2).unwrap();
  assert_eq!(back_v1, v1);

  let v1_empty: Vec<ConfigV1<'_>> = Vec::new();
  let empty_raw = encode(&v1_empty);
  let v2_empty: Vec<ConfigV2<'_>> = decode(&empty_raw).unwrap();
  assert!(v2_empty.is_empty());

  let g = GenWrap {
    head: "ok".to_string(),
    tail: NonDefault(5),
  };
  let back_g: GenWrap<String> = decode(&encode(&g)).unwrap();
  assert_eq!(back_g, g);
}

#[derive(Encode, Decode, Debug, PartialEq, Default)]
struct Single(u8);

#[derive(Encode, Decode, Debug, PartialEq)]
enum Marker {
  Only(#[icode(skip, default = 42)] u8),
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct Marked(
  u8,
  #[icode(skip)] u8,
  #[icode(default = Marker::Only(9))] Marker,
);

#[test]
fn zero_byte_tail() {
  // The marker has no payload and no node. Only the live field count changes.
  let old = encode(&Single(5));
  let new = encode(&Marked(5, 7, Marker::Only(42)));
  assert_eq!(old, [5, 4, 1]);
  assert_eq!(new, [5, 8, 1]);
  assert_eq!(decode::<Single>(&new), Ok(Single(5)));
  let mut buf = Buffer::new();
  for (raw, value) in [(&new, 42), (&old, 9), (&new, 42)] {
    assert_eq!(buf.decode(raw), Ok(Marked(5, 0, Marker::Only(value))));
  }
}

#[test]
fn nested_tail_before_sibling() {
  let old = GenWrap {
    head: Single(5),
    tail: NonDefault(8),
  };
  let new = GenWrap {
    head: GenWrap {
      head: 5u8,
      tail: NonDefault(42),
    },
    tail: NonDefault(8),
  };
  let raw = encode(&new);
  // Payload, root (omits sole-root payload_len), first child, grandchild, second child, trailer.
  assert_eq!(raw, [5, 42, 0, 8, 0, 9, 7, 11, 3, 2, 6, 2, 6, 2, 9]);
  assert_eq!(decode(&encode(&old)), Ok(new));
  assert_eq!(decode(&raw), Ok(old));
}

#[derive(Encode, Decode, Debug, PartialEq, Default)]
struct Quad<T>(T, T, T, T);

#[test]
fn multibyte_meta_length() {
  // 84 descendants use 188 meta bytes; sole root omits payload_len (3 bytes), making 191 (0xbf) in total.
  let raw = common::roundtrip(&Quad::<Quad<Quad<Single>>>::default());
  assert_eq!(&raw[64..67], [17, 0xbc, 1]);
  assert_eq!(&raw[raw.len() - 2..], [1, 0xbf]);
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct Pair<T>(T, f32);

#[derive(Encode, Decode, Debug, PartialEq)]
struct Triple(f32, f32, #[icode(default = -1.0)] f32);

#[test]
fn nested_f32_batch_reuse() {
  // Cross a batch boundary while toggling the inner column's presence.
  let old: Vec<_> = (0..517)
    .map(|i| Pair(Pair(i as f32, 0.5), -(i as f32)))
    .collect();
  let extend = |z| {
    old
      .iter()
      .map(|&Pair(Pair(x, y), t)| Pair(Triple(x, y, z), t))
      .collect::<Vec<_>>()
  };
  let new = extend(3.5);
  let defaulted = extend(-1.0);
  let mut buf = Buffer::new();
  let v1 = buf.encode(&old).to_vec();
  let v2 = buf.encode(&new).to_vec();
  for (raw, expected) in [(&v2, &new), (&v1, &defaulted), (&v2, &new)] {
    assert_eq!(&buf.decode::<Vec<Pair<Triple>>>(raw).unwrap(), expected);
  }
  assert_eq!(buf.decode(&v2), Ok(old));
}

#[test]
fn default_expression_has_its_own_scope() {
  #[derive(Debug, PartialEq, Decode)]
  struct Target(
    u8,
    #[icode(default = { if cfg!(debug_assertions) { return 7 } 8 })] u8,
    #[icode(skip, default = 9)] u8,
    #[icode(default = "tail".to_owned())] String,
  );

  let raw = encode(&vec![Single(1), Single(2)]);
  let value = if cfg!(debug_assertions) { 7 } else { 8 };
  assert_eq!(
    decode::<Vec<Target>>(&raw).unwrap(),
    [1, 2].map(|id| Target(id, value, 9, "tail".to_owned()))
  );
}

#[test]
fn empty_struct_collections_and_enum_variant_evolution() {
  // Empty Vec<Struct> and None emit 0 meta nodes (`[0, 0]`).
  let empty_vec: Vec<Quad<Quad<Single>>> = Vec::new();
  assert_eq!(encode(&empty_vec), [0, 0]);
  assert_eq!(decode::<Vec<Quad<Quad<Single>>>>(&[0, 0]), Ok(empty_vec));

  let none_opt: Option<Quad<Single>> = None;
  assert_eq!(encode(&none_opt), [0, 0]);
  assert_eq!(decode::<Option<Quad<Single>>>(&[0, 0]), Ok(none_opt));

  // Appending an enum variant containing a struct remains bidirectionally compatible when count == 0.
  #[derive(Encode, Decode, Debug, PartialEq)]
  enum MsgV1 {
    Ping(u8),
    Pong(u16),
  }
  #[derive(Encode, Decode, Debug, PartialEq)]
  enum MsgV2 {
    Ping(u8),
    Pong(u16),
    Data(PointV2),
  }
  #[derive(Encode, Decode, Debug, PartialEq)]
  struct FrameV1 {
    msg: MsgV1,
  }
  #[derive(Encode, Decode, Debug, PartialEq)]
  struct FrameV2 {
    msg: MsgV2,
  }

  // A new, unused variant can introduce the first struct in the entire type tree.
  let old = encode(&MsgV1::Ping(7));
  let new = encode(&MsgV2::Ping(7));
  assert_eq!(old, [0, 7, 0]);
  assert_eq!(old, new);
  assert_eq!(decode(&old), Ok(MsgV2::Ping(7)));
  assert_eq!(decode(&new), Ok(MsgV1::Ping(7)));
  assert_eq!(
    decode::<MsgV1>(&encode(&MsgV2::Pong(256))),
    Ok(MsgV1::Pong(256))
  );

  let v1 = FrameV1 {
    msg: MsgV1::Ping(7),
  };
  let v2 = FrameV2 {
    msg: MsgV2::Ping(7),
  };
  let raw_v1 = encode(&v1);
  let raw_v2 = encode(&v2);
  assert_eq!(raw_v1, raw_v2);
  assert_eq!(
    decode::<FrameV2>(&raw_v1),
    Ok(FrameV2 {
      msg: MsgV2::Ping(7)
    })
  );
  assert_eq!(
    decode::<FrameV1>(&raw_v2),
    Ok(FrameV1 {
      msg: MsgV1::Ping(7)
    })
  );
}

#[test]
fn partial_batch_decode_across_types() {
  #[derive(Encode, Debug)]
  struct OldRow {
    id: u32,
    tag: String,
    val: f32,
  }
  #[derive(Decode, Debug, PartialEq)]
  struct NewRow {
    id: u32,
    tag: String,
    val: f32,
    #[icode(skip, default = 11)]
    local: u8,
    #[icode(default = 99)]
    ext_u16: u16,
    #[icode(default = "def".to_owned())]
    ext_str: String,
  }

  let old_li: Vec<OldRow> = (0..130)
    .map(|i| OldRow {
      id: i,
      tag: format!("t{}", i % 5),
      val: i as f32 * 0.5,
    })
    .collect();
  let raw = encode(&old_li);
  let new_li: Vec<NewRow> = decode(&raw).unwrap();
  assert_eq!(new_li.len(), 130);
  for (i, row) in new_li.iter().enumerate() {
    assert_eq!(
      row,
      &NewRow {
        id: i as u32,
        tag: format!("t{}", i % 5),
        val: i as f32 * 0.5,
        local: 11,
        ext_u16: 99,
        ext_str: "def".to_owned(),
      }
    );
  }
}
