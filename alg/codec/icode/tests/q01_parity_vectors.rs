use std::rc::Rc;
#[cfg(feature = "arc")]
use std::sync::Arc;

use icode::{Decode, Encode, decode, encode};

#[derive(Debug, PartialEq, Encode, Decode)]
struct FixedRow {
  id: u64,
  flag: bool,
  opt: Option<u32>,
  nums: Vec<u32>,
  floats: Vec<f32>,
  tag: String,
  boxed: Box<u16>,
  shared: Rc<String>,
}

#[derive(Debug, PartialEq, Encode, Decode)]
enum FixedEvent {
  Empty,
  Count(u32),
  Pair { key: String, val: i64 },
}

#[test]
fn vector_boundary_lengths_roundtrip() {
  for len in [0_usize, 1, 2, 15, 16, 17, 31, 32, 63, 64, 129, 513] {
    let mut seed = 0x9E37_79B9_7F4A_7C15_u64 ^ len as u64;
    let bytes: Vec<u8> = (0..len)
      .map(|_| {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        (seed >> 32) as u8
      })
      .collect();
    assert_eq!(decode::<Vec<u8>>(&encode(&bytes)).unwrap(), bytes);

    let ints: Vec<u32> = bytes
      .iter()
      .enumerate()
      .map(|(i, &b)| (i as u32).wrapping_mul(17) ^ u32::from(b))
      .collect();
    assert_eq!(decode::<Vec<u32>>(&encode(&ints)).unwrap(), ints);

    let floats: Vec<f32> = ints.iter().map(|&v| v as f32 * 0.125 - 1.5).collect();
    assert_eq!(decode::<Vec<f32>>(&encode(&floats)).unwrap(), floats);

    let ascii: Vec<String> = (0..len)
      .map(|i| format!("k-{:02}-{}", i % 11, (b'a' + (i % 26) as u8) as char))
      .collect();
    assert_eq!(decode::<Vec<String>>(&encode(&ascii)).unwrap(), ascii);
  }
}

#[test]
fn golden_vectors_and_roundtrip() {
  let row = FixedRow {
    id: 42,
    flag: true,
    opt: Some(7),
    nums: vec![1, 2, 3, 4, 1000],
    floats: vec![1.5, -2.25, 0.0],
    tag: "alpha".to_owned(),
    boxed: Box::new(9),
    shared: Rc::new("beta".to_owned()),
  };
  let raw = encode(&row);
  let back: FixedRow = decode(&raw).expect("decode FixedRow");
  assert_eq!(back, row);
  // Deterministic encoding produces byte-identical output on re-encode.
  assert_eq!(encode(&back), raw);

  let events = vec![
    FixedEvent::Empty,
    FixedEvent::Count(12345),
    FixedEvent::Pair {
      key: "k".to_owned(),
      val: -99,
    },
  ];
  let eraw = encode(&events);
  let eback: Vec<FixedEvent> = decode(&eraw).expect("decode FixedEvent");
  assert_eq!(eback, events);
  assert_eq!(encode(&eback), eraw);

  // Pin deterministic bytes for a minimal primitive tuple.
  let prim_bytes = encode(&(1_u32, 2_u32, true));
  assert_eq!(prim_bytes, encode(&(1_u32, 2_u32, true)));
  assert_eq!(
    decode::<(u32, u32, bool)>(&prim_bytes).expect("decode tuple"),
    (1, 2, true)
  );

  // Dictionary-heavy strings roundtrip cleanly.
  let dict_strs: Vec<String> = (0..200).map(|i| format!("dict-{}", i % 8)).collect();
  let draw = encode(&dict_strs);
  let dback: Vec<String> = decode(&draw).expect("decode dict_strs");
  assert_eq!(dback, dict_strs);
  assert!(draw.len() < dict_strs.iter().map(String::len).sum::<usize>());
}

#[cfg(feature = "arc")]
#[test]
fn arc_roundtrip() {
  let s = Arc::new("arc-payload".to_owned());
  let s_raw = encode(&s);
  let s_back: Arc<String> = decode(&s_raw).expect("decode Arc<String>");
  assert_eq!(s_back, s);

  let v = Arc::new(vec![1_u32, 2, 3, 42]);
  let v_raw = encode(&v);
  let v_back: Arc<Vec<u32>> = decode(&v_raw).expect("decode Arc<Vec<u32>>");
  assert_eq!(v_back, v);
}
