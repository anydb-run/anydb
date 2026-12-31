mod common;
#[path = "common/rng.rs"]
mod rng;

use std::marker::PhantomData;

use common::roundtrip;
use icode::{Decode, Encode};
use rng::Rng;

#[derive(Encode, Decode, Debug, PartialEq, Clone, Copy)]
enum Kind {
  A,
  B,
  C,
}

#[derive(Encode, Decode, Debug, PartialEq, Clone)]
enum Shape {
  Dot,
  Circle(f32),
  Rect { w: u16, h: u16, tag: Option<String> },
}

#[derive(Encode, Decode, Debug, PartialEq, Clone)]
struct Inner(u8, i64);

#[derive(Encode, Decode, Debug, PartialEq, Clone)]
struct Outer {
  id: u32,
  kind: Kind,
  shape_li: Vec<Shape>,
  inner: Inner,
  #[icode(skip)]
  cache: u64,
  name: String,
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct Generic<T, const N: usize> {
  v: [T; N],
  p: PhantomData<T>,
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct Unit;

#[derive(Encode, Decode, Debug, PartialEq, Clone)]
enum One {
  Only { x: i32 },
}

#[derive(Encode, Decode, Debug, PartialEq)]
enum Never {}

#[derive(Encode, Decode, Debug, PartialEq)]
struct Borrow<'a> {
  s: &'a str,
  li: Vec<&'a str>,
  n: u16,
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct Owned {
  s: String,
  li: Vec<String>,
  n: u16,
}

fn outer(r: &mut Rng, i: usize) -> Outer {
  Outer {
    id: r.below(1 << 32) as u32,
    kind: [Kind::A, Kind::B, Kind::C][i % 3],
    shape_li: (0..i % 5)
      .map(|j| match j % 3 {
        0 => Shape::Dot,
        1 => Shape::Circle(j as f32 * 0.5),
        _ => Shape::Rect {
          w: j as u16,
          h: 3,
          tag: (j % 2 == 0).then(|| "t".into()),
        },
      })
      .collect(),
    inner: Inner(i as u8, -(i as i64)),
    cache: 0,
    name: format!("n{}", i % 4),
  }
}

#[test]
fn structs_enums() {
  let mut r = Rng(1);
  for n in [0usize, 1, 9, 500] {
    let v: Vec<Outer> = (0..n).map(|i| outer(&mut r, i)).collect();
    roundtrip(&v);
  }
  let mut o = outer(&mut r, 3);
  o.cache = 99;
  let back: Outer = icode::decode(&icode::encode(&o)).unwrap();
  assert_eq!(back.cache, 0, "skipped field decodes as default");
  roundtrip(&Generic::<u16, 3> {
    v: [1, 2, 3],
    p: PhantomData,
  });
  roundtrip(&vec![Unit, Unit]);
  roundtrip(&vec![One::Only { x: -5 }; 10]);
  roundtrip(&Vec::<Never>::new());
  assert!(icode::decode::<Vec<Never>>(&icode::encode(&vec![1u8])).is_err());
}

#[test]
fn borrowed_matches_owned() {
  let owned = Owned {
    s: "hello".into(),
    li: vec!["a".into(), "bb".into(), "a".into()],
    n: 7,
  };
  let bor = Borrow {
    s: "hello",
    li: vec!["a", "bb", "a"],
    n: 7,
  };
  let bytes = icode::encode(&owned);
  assert_eq!(icode::encode(&bor), bytes);
  let back: Borrow = icode::decode(&bytes).unwrap();
  assert_eq!(back, bor);

  #[derive(Clone, Debug, PartialEq, Encode, Decode)]
  struct Row {
    tag: String,
    val: String,
    num: f32,
  }
  #[derive(Debug, PartialEq, Decode)]
  struct BorrowRow<'a> {
    tag: &'a str,
    val: &'a str,
    num: f32,
  }
  for n in [0usize, 1, 7, 8, 9, 32, 63, 64, 65, 130] {
    let rows: Vec<Row> = (0..n)
      .map(|i| Row {
        tag: "-".to_owned(),
        val: if i % 2 == 0 {
          format!("prefix-{i:04}-payload-0123456789")
        } else {
          format!("s{i}")
        },
        num: (i as f32) * 0.125 + 1.5,
      })
      .collect();
    roundtrip(&rows);
    let b = icode::encode(&rows);
    let bor: Vec<BorrowRow<'_>> = icode::decode(&b).unwrap();
    assert_eq!(bor.len(), rows.len());
    for (a, b) in rows.iter().zip(&bor) {
      assert_eq!(a.tag, b.tag);
      assert_eq!(a.val, b.val);
      assert_eq!(a.num.to_bits(), b.num.to_bits());
    }
  }
}

#[repr(u8)]
#[derive(Encode, Decode, Debug, PartialEq)]
enum DropReprU8 {
  X,
  Y,
}

impl Drop for DropReprU8 {
  fn drop(&mut self) {}
}

#[repr(u8, align(4))]
#[derive(Encode, Decode, Debug, PartialEq, Clone, Copy)]
enum AlignedReprU8 {
  Lo,
  Hi,
}

#[repr(align(4), u8)]
#[derive(Encode, Decode, Debug, PartialEq, Clone, Copy)]
enum PrefixAlignReprU8 {
  Lo,
  Hi,
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct BoundedMap<K, V>
where
  K: Ord,
{
  key_li: Vec<K>,
  val_li: Vec<V>,
}

#[derive(Encode, Decode, Debug, PartialEq)]
struct BorrowWhere<'a, T>
where
  T: 'a,
{
  label: &'a str,
  item_li: Vec<T>,
}

#[derive(Encode, Decode, Debug, PartialEq, Clone, Copy)]
struct MidF32 {
  head: u8,
  x: f32,
  y: f32,
  tail: u16,
}

#[test]
fn derive_edge_cases() {
  let drop_li = vec![DropReprU8::X, DropReprU8::Y, DropReprU8::X];
  roundtrip(&drop_li);
  roundtrip(&Vec::<DropReprU8>::new());

  let aligned_li = vec![AlignedReprU8::Lo, AlignedReprU8::Hi, AlignedReprU8::Lo];
  roundtrip(&aligned_li);
  roundtrip(&Vec::<AlignedReprU8>::new());

  let prefix_aligned_li = vec![
    PrefixAlignReprU8::Lo,
    PrefixAlignReprU8::Hi,
    PrefixAlignReprU8::Lo,
    PrefixAlignReprU8::Hi,
  ];
  roundtrip(&prefix_aligned_li);

  let map = BoundedMap {
    key_li: vec![3u16, 1, 2],
    val_li: vec!["c".to_string(), "a".into(), "b".into()],
  };
  roundtrip(&map);

  let bw = BorrowWhere {
    label: "borrowed-where",
    item_li: vec!["alpha", "beta", "alpha", "gamma"],
  };
  let bw_bytes = icode::encode(&bw);
  let bw_back: BorrowWhere<'_, &str> = icode::decode(&bw_bytes).unwrap();
  assert_eq!(bw_back, bw);

  let mid_li: Vec<MidF32> = (0..96)
    .map(|i| MidF32 {
      head: i as u8,
      x: i as f32 * 0.25,
      y: -(i as f32) * 1.5,
      tail: (i * 7) as u16,
    })
    .collect();
  roundtrip(&mid_li);
}

#[test]
fn unit_enum_opt_and_nested_batch() {
  #[derive(Clone, Copy, Encode, Decode, PartialEq, Debug)]
  #[repr(u8)]
  enum UnitKind {
    Alpha,
    Beta,
    Gamma,
    Delta,
  }
  #[derive(Encode, Decode, PartialEq, Debug)]
  struct MixedOptRow {
    kind: UnitKind,
    opt_kind: Option<UnitKind>,
    opt_id: Option<u16>,
    tag: String,
  }

  let kinds = [
    UnitKind::Alpha,
    UnitKind::Beta,
    UnitKind::Gamma,
    UnitKind::Delta,
  ];
  let opt_li: Vec<MixedOptRow> = (0..600)
    .map(|i| MixedOptRow {
      kind: kinds[i % kinds.len()],
      opt_kind: (i % 3 != 0).then(|| kinds[(i * 5) % kinds.len()]),
      opt_id: (i % 4 != 1).then_some((i * 19) as u16),
      tag: format!("slot-kind-{}", i % 10),
    })
    .collect();
  roundtrip(&opt_li);

  let nested_opt: Vec<Vec<MixedOptRow>> = (0..40)
    .map(|r| {
      (0..15)
        .map(|c| MixedOptRow {
          kind: kinds[(r + c) % kinds.len()],
          opt_kind: ((r + c) % 2 == 0).then(|| kinds[(r * 3 + c) % kinds.len()]),
          opt_id: ((r + c) % 3 == 0).then_some(((r * 31 + c) & 0xFFFF) as u16),
          tag: format!("sub-tag-{}", (r + c) % 8),
        })
        .collect()
    })
    .collect();
  roundtrip(&nested_opt);
}

#[derive(Encode)]
struct Old(u8);

#[test]
fn bound_only_encoded_and_defaulted_fields() {
  #[derive(Debug, Default, PartialEq)]
  struct Cache;
  #[derive(Debug, PartialEq, Encode, Decode)]
  struct Record<T, C>(u8, #[icode(default)] T, #[icode(skip)] C);

  let expected = Record(5, 0u8, Cache);
  assert_eq!(icode::decode(&icode::encode(&Old(5))), Ok(expected));
  roundtrip(&Record(6, 7u16, Cache));

  #[derive(Debug, PartialEq, Encode, Decode)]
  struct Batch<'__v, __IcodeBatchItem>(&'__v str, __IcodeBatchItem);
  let li = vec![Batch("first", 1u8), Batch("last", 2)];
  let raw = icode::encode(&li);
  assert_eq!(icode::decode::<Vec<Batch<'_, u8>>>(&raw).unwrap(), li);
}

#[test]
fn initializer_self_is_the_source_type() {
  struct HolderInit;

  impl HolderInit {
    const ID: u8 = 42;
  }

  #[derive(Debug, PartialEq, Decode)]
  struct Holder<T>(
    T,
    #[icode(default = Self::id())] u8,
    #[icode(skip, default = HolderInit::ID)] u8,
  );

  impl<T> Holder<T> {
    fn id() -> u8 {
      42
    }
  }

  let raw = icode::encode(&vec![Old(1), Old(2)]);
  assert_eq!(
    icode::decode::<Vec<Holder<u8>>>(&raw),
    Ok(vec![Holder(1, 42, 42), Holder(2, 42, 42)])
  );
}
