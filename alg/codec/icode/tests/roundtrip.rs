mod common;
#[path = "common/rng.rs"]
mod rng;

use std::{
  borrow::Cow,
  collections::{BTreeMap, BTreeSet, VecDeque},
  net::{IpAddr, Ipv4Addr, Ipv6Addr},
  time::Duration,
};

use common::roundtrip;
use icode::{Buffer, Decode, Encode};
use rng::Rng;

macro_rules! int_case {
  ($($t:ty),+) => {$(
    for n in [0usize, 1, 7, 8, 9, 31, 100, 1000] {
      let mut r = Rng(0x9E37_79B9 ^ n as u64);
      // Full range, narrow range, constant, near max, negative-biased.
      let full: Vec<$t> = (0..n).map(|_| r.next() as $t).collect();
      let narrow: Vec<$t> = (0..n).map(|_| (r.below(300) as $t).wrapping_add(1000u64 as $t)).collect();
      let flat: Vec<$t> = vec![<$t>::MAX; n];
      let low: Vec<$t> = (0..n).map(|_| <$t>::MIN.wrapping_add(r.below(20) as $t)).collect();
      let sparse: Vec<$t> = (0..n).map(|i| if i % 17 == 0 { r.next() as $t } else { 7 as $t }).collect();
      for v in [full, narrow, flat, low, sparse] {
        roundtrip(&v);
      }
    }
  )+};
}

#[test]
fn ints() {
  int_case!(
    u8, i8, u16, i16, u32, i32, u64, i64, u128, i128, usize, isize
  );

  // Multi-plane u16/u32/u64 covering direct-RAW head shortcut and packed planes.
  let u16_mixed: Vec<u16> = (0..300)
    .map(|i| (((i * 251) & 0x0FFF) as u16) ^ 0x0400)
    .collect();
  let u32_mixed: Vec<u32> = (0..300)
    .map(|i| ((i as u32).wrapping_mul(2654435761)) & 0x00FF_FFFF)
    .collect();
  let u64_mixed: Vec<u64> = (0..300)
    .map(|i| ((i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)) & 0x00FF_FFFF_FFFF)
    .collect();
  roundtrip(&u16_mixed);
  roundtrip(&u32_mixed);
  roundtrip(&u64_mixed);
}

#[test]
fn floats() {
  let mut r = Rng(7);
  for n in [0usize, 3, 8, 50, 4097] {
    let a: Vec<f32> = (0..n)
      .map(|_| (r.below(1 << 24) as f32) / (1 << 24) as f32)
      .collect();
    let b: Vec<f32> = (0..n)
      .map(|_| f32::from_bits(r.next() as u32))
      .filter(|x| !x.is_nan())
      .collect();
    let c: Vec<f64> = (0..n).map(|_| r.below(1500) as f64 - 750.25).collect();
    let d: Vec<f64> = (0..n)
      .map(|_| f64::from_bits(r.next()))
      .filter(|x| !x.is_nan())
      .collect();
    roundtrip(&a);
    roundtrip(&b);
    roundtrip(&c);
    roundtrip(&d);
  }
  // Odd-length nested f32 slices exercising unaligned nibble cursors across calls,
  // plus dense f64 raw planes and NaN bit-exact preservation.
  let nested_f32: Vec<Vec<f32>> = [1usize, 3, 17, 33, 257, 513]
    .into_iter()
    .map(|len| (0..len).map(|i| 1.0 + (i as f32) * 0.001).collect())
    .collect();
  roundtrip(&nested_f32);

  let f64_dense: Vec<f64> = (0..300)
    .map(|i| (i as f64) * 1.125 + 0.03125 + ((i * 17) % 100) as f64 * 1e-4)
    .collect();
  roundtrip(&f64_dense);

  // NaN payloads survive bit-exactly.
  let nan = f32::from_bits(0x7FC0_1234);
  let back: Vec<f32> = icode::decode(&icode::encode(&vec![nan; 20])).unwrap();
  assert!(back.iter().all(|x| x.to_bits() == nan.to_bits()));
}

#[test]
fn bools_chars() {
  let mut r = Rng(3);
  for n in [0usize, 5, 8, 64, 1001] {
    let b: Vec<bool> = (0..n).map(|_| r.below(2) == 1).collect();
    roundtrip(&b);
    roundtrip(&vec![true; n]);
    let c: Vec<char> = (0..n)
      .map(|_| char::from_u32(r.below(0x10FFFF) as u32).unwrap_or('x'))
      .collect();
    roundtrip(&c);
  }
}

#[test]
fn strings() {
  let mut r = Rng(11);
  let pool = [
    "GET",
    "POST",
    "",
    "héllo wörld",
    "/css/font-awsome.min.css",
    "日本語テキスト",
    "a",
  ];
  for n in [0usize, 1, 7, 8, 63, 64, 65, 2000] {
    let low: Vec<String> = (0..n)
      .map(|_| pool[r.below(pool.len() as u64) as usize].to_owned())
      .collect();
    roundtrip(&low);
    let high: Vec<String> = (0..n).map(|i| format!("{i}-{}-ü", r.next())).collect();
    roundtrip(&high);
    let long: Vec<String> = (0..n).map(|i| "x".repeat(i % 300)).collect();
    roundtrip(&long);
  }
  // More than 256 distinct values after a low-cardinality prefix.
  let mixed: Vec<String> = (0..1000)
    .map(|i| {
      if i < 100 {
        "same".into()
      } else {
        i.to_string()
      }
    })
    .collect();
  roundtrip(&mixed);
  // Dictionary width tiers: Const -> Dict48, Dict8 -> Dict48, Dict16 -> Dict48, Dict48 -> DictLong -> Raw.
  let mut tiers = vec!["s".to_owned()];
  for i in 0..80usize {
    tiers.push(format!("route-{i:02}-17..32-bytes"));
  }
  tiers.push(String::new());
  tiers.push("tiny".to_owned());
  tiers.push("medium-key-16B!".to_owned());
  tiers.push("route-with-33-to-48-bytes-payload-exact-boundary".to_owned());
  roundtrip(&tiers);

  let mut d48_long = tiers.clone();
  d48_long.push("x".repeat(60));
  roundtrip(&d48_long);

  let d48_raw: Vec<String> = (0..300)
    .map(|i| format!("distinct-entry-{i:04}-payload-25..40B"))
    .collect();
  roundtrip(&d48_raw);

  // Single-value string dictionary (`k == 1`).
  for n in [0usize, 1, 7, 8, 9, 32, 63, 64, 65, 130] {
    roundtrip(&vec!["constant".to_owned(); n]);
  }

  // Dict48 >128 distinct 16..=48B strings forcing 256 -> 512 -> 1024 growth + deep probe.
  let dict_base: Vec<String> = (0..220)
    .map(|i| {
      format!(
        "route-segment-{i:04}-payload-{:0width$}",
        i * 7,
        width = 8 + (i % 14)
      )
    })
    .collect();
  let dict48_li: Vec<String> = (0..2400).map(|i| dict_base[i % 220].clone()).collect();
  roundtrip(&dict48_li);

  // Dictionary with >255B long strings and varied key lengths (<=8, 9..64, >64).
  let long_pool = [
    "short".to_owned(),
    "mid-length-9..16".to_owned(),
    "longer-key-spanning-up-to-40-bytes-abcd".to_owned(),
    "a".repeat(260),
    "b".repeat(300),
  ];
  let long_dict: Vec<String> = (0..100)
    .map(|i| long_pool[i % long_pool.len()].clone())
    .collect();
  roundtrip(&long_dict);

  // Borrowed decode matches owned bytes.
  let owned: Vec<String> = pool
    .iter()
    .map(|s| s.to_string())
    .cycle()
    .take(40)
    .collect();
  let borrowed: Vec<&str> = owned.iter().map(String::as_str).collect();
  let bytes = icode::encode(&owned);
  assert_eq!(icode::encode(&borrowed), bytes);
  let back: Vec<&str> = icode::decode(&bytes).unwrap();
  assert_eq!(back, borrowed);
}

#[test]
fn containers() {
  let mut r = Rng(5);
  let nested: Vec<Vec<u16>> = (0..300)
    .map(|i| (0..(i % 9)).map(|_| r.next() as u16).collect())
    .collect();
  roundtrip(&nested);
  let opt: Vec<Option<(u8, String)>> = (0..200)
    .map(|i| (i % 3 == 0).then(|| (i as u8, format!("v{}", i % 5))))
    .collect();
  roundtrip(&opt);
  let arr: Vec<[u32; 4]> = (0..100)
    .map(|_| [r.next() as u32, 1, 2, r.next() as u32])
    .collect();
  roundtrip(&arr);
  let map: BTreeMap<String, Vec<i32>> = (0..50).map(|i| (format!("k{i}"), vec![i, -i])).collect();
  roundtrip(&map);
  let set: BTreeSet<u64> = (0..100).map(|_| r.next()).collect();
  roundtrip(&set);
  let dq: VecDeque<i16> = (0..40).map(|i| i * -3).collect();
  roundtrip(&dq);
  roundtrip(&Box::new(42u32));
  roundtrip(&(1u8, -2i64, 3.5f32, "t".to_string(), true, ()));
  let big: Vec<Vec<u8>> = vec![vec![7; 300], vec![], vec![1; 70000]];
  roundtrip(&big);
  let boxed: Box<[u16]> = vec![10, 20, 30, 40].into_boxed_slice();
  roundtrip(&boxed);

  let res_li: Vec<Result<u32, String>> = (0..120)
    .map(|i| {
      if i % 3 == 0 {
        Ok(i)
      } else {
        Err(format!("e{i}"))
      }
    })
    .collect();
  roundtrip(&res_li);

  let dur_li: Vec<Duration> = (0..60)
    .map(|i| Duration::new(i, (i as u32) * 100_000))
    .collect();
  roundtrip(&dur_li);

  let ip_li: Vec<IpAddr> = vec![
    IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1)),
    IpAddr::V6(Ipv6Addr::LOCALHOST),
    IpAddr::V4(Ipv4Addr::new(192, 168, 1, 2)),
    IpAddr::V6(Ipv6Addr::UNSPECIFIED),
  ];
  roundtrip(&ip_li);
  roundtrip(&vec![Ipv4Addr::new(10, 0, 0, 1); 40]);
  roundtrip(&vec![Ipv6Addr::LOCALHOST; 40]);

  let cow_src = ["alpha", "beta", "alpha"].repeat(20);
  let cow_raw = icode::encode(&cow_src);
  let cow_li: Vec<Cow<'_, str>> = icode::decode(&cow_raw).unwrap();
  assert!(cow_li.iter().all(|c| matches!(c, Cow::Borrowed(_))));
  assert_eq!(icode::encode(&cow_li), cow_raw);

  let mut buf = Buffer::new();
  let b1 = buf.encode(&ip_li).to_vec();
  buf.clear();
  assert_eq!(buf.decode::<Vec<IpAddr>>(&b1).unwrap(), ip_li);
}

#[test]
fn stable_bytes() {
  // Wire format is fixed little-endian regardless of host byte order.
  assert_eq!(icode::encode(&0x0102_0304u32), [4, 3, 2, 1, 0]);
  assert_eq!(icode::encode(&-2i16), [0xFE, 0xFF, 0]);
  assert_eq!(icode::encode(&1.0f32), [0, 0, 0x80, 0x3f, 0]);
  let v: Vec<u16> = (0..10).map(|i| 0x1200 + i).collect();
  // len 10, then planar: has_base, w = 1, base 0x1200 LE, plane 0 as 4-bit pack.
  assert_eq!(
    icode::encode(&v),
    [10, 3, 0x00, 0x12, 4, 0, 0x10, 0x32, 0x54, 0x76, 0x98, 0]
  );
}

#[derive(PartialEq, Debug, icode::Encode, icode::Decode)]
struct Vec2 {
  x: f32,
  y: f32,
}

#[derive(PartialEq, Debug, icode::Encode, icode::Decode)]
struct Vec3 {
  x: f32,
  y: f32,
  z: f32,
}

#[derive(PartialEq, Debug, icode::Encode, icode::Decode)]
struct Vec4Padded {
  tag: u8,
  a: f32,
  b: f32,
  c: f32,
  d: f32,
  tail: bool,
}

#[derive(PartialEq, Debug, icode::Encode, icode::Decode)]
struct NestedItem {
  count: i8,
  slot: u8,
  id: String,
}

#[test]
fn f32_group_edge_cases() {
  // Odd-length chunks exercise Bit4 odd p3_idx parity and tail scalar cleanup for K = 2, 3, 4.
  for n in [1, 7, 17, 31, 33, 65, 127, 129, 259] {
    let v2: Vec<Vec2> = (0..n)
      .map(|i| Vec2 {
        x: i as f32 * 0.25 - 10.0,
        y: (i * 3) as f32 * 0.5,
      })
      .collect();
    roundtrip(&v2);

    let v3: Vec<Vec3> = (0..n)
      .map(|i| Vec3 {
        x: 1.0 + i as f32 * 0.125,
        y: -2.5 - (i % 7) as f32,
        z: 100.0 + i as f32 * 0.5,
      })
      .collect();
    roundtrip(&v3);

    // Mixed modes (Bit4 + Raw4) in a 4-field group inside a struct with padding & extra fields.
    let v4: Vec<Vec4Padded> = (0..n)
      .map(|i| Vec4Padded {
        tag: (i & 255) as u8,
        a: 1.0 + (i % 5) as f32 * 0.25,
        b: f32::from_bits(((i as u32).wrapping_mul(0x0103_0507) & 0x3FFF_FFFF) | 0x2000_0000),
        c: -10.0 + (i % 13) as f32,
        d: 3.5 + i as f32,
        tail: i % 2 == 0,
      })
      .collect();
    roundtrip(&v4);
  }

  // Tuples of 2, 3, and 4 f32s across Bit4 + Raw4.
  let t2: Vec<(f32, f32)> = (0..133).map(|i| (1.0 + i as f32, 2.0 + i as f32)).collect();
  let t3: Vec<(f32, f32, f32)> = (0..135)
    .map(|i| (1.0 + i as f32, 2.0, -3.5 - i as f32))
    .collect();
  let t4: Vec<(f32, f32, f32, f32)> = (0..137)
    .map(|i| (1.0, 2.0 + i as f32, 3.0, 4.0 + i as f32))
    .collect();
  let mut r = Rng(7);
  let tri_raw4: Vec<(f32, f32, f32)> = (0..300)
    .map(|i| {
      (
        f32::from_bits(r.next() as u32 & 0x7F7F_FFFF),
        (i as f32) - 100.5,
        f32::from_bits((r.next() as u32 & 0x007F_FFFF) | 0x3F80_0000),
      )
    })
    .collect();
  roundtrip(&t2);
  roundtrip(&t3);
  roundtrip(&t4);
  roundtrip(&tri_raw4);

  // Nested vectors of odd-length Vec3 segments to cross unaligned batch boundaries.
  let nested: Vec<Vec<Vec3>> = (0..40)
    .map(|row| {
      let len = (row % 7) + 1;
      (0..len)
        .map(|col| Vec3 {
          x: (row + col) as f32 * 0.5 + 1.0,
          y: -1.0 - col as f32,
          z: 8.0 + row as f32,
        })
        .collect()
    })
    .collect();
  roundtrip(&nested);

  // Nested 12-f32 struct flattening across odd lengths + PFOR escapes + raw planes.
  let mk_v = |seed: u32| -> Vec3 {
    Vec3 {
      x: if seed % 97 == 0 {
        1e25
      } else {
        (seed as f32) * 0.003 + 1.0
      },
      y: ((seed.wrapping_mul(1_664_525) ^ 0x9E37_79B9) as f32) * 1e-6,
      z: if seed % 131 == 0 {
        -1e-22
      } else {
        -(seed as f32) * 0.002 - 2.0
      },
    }
  };
  for n in [0usize, 1, 7, 15, 16, 17, 255, 256, 257, 1000] {
    let tri_li: Vec<FlatTri> = (0..n)
      .map(|i| FlatTri {
        v0: mk_v(i as u32),
        v1: mk_v((i as u32) + 100),
        v2: mk_v((i as u32) + 200),
        n: mk_v((i as u32) + 300),
      })
      .collect();
    roundtrip(&tri_li);
  }
}

#[test]
fn nested_str_state_transitions() {
  // Starts Empty with empty leading slices -> Const -> Dict8 -> Dict16 -> Dict48 -> DictLong -> Raw.
  let s_const = "a";
  let s_d8 = "short8";
  let s_d16 = "medium-len-12";
  let s_d48 = "medium-longer-string-around-thirty-bytes";
  let s_long = "very-long-string-exceeding-48-bytes-to-force-dict-long-promotion";
  let nested: Vec<Vec<String>> = vec![
    vec![],
    vec![s_const.into(), s_const.into()],
    vec![s_d8.into(), s_const.into(), s_d8.into()],
    vec![s_d16.into(), s_d8.into(), s_d16.into(), s_const.into()],
    vec![s_d48.into(), s_d16.into(), s_d48.into(), s_d8.into()],
    vec![s_long.into(), s_d48.into(), s_long.into()],
  ];
  roundtrip(&nested);

  // Force Dict16 -> Raw mid-nested-batch (>256 distinct keys).
  let spill_raw: Vec<Vec<String>> = (0..40)
    .map(|r| (0..9).map(|c| format!("unique_{r}_{c:02}")).collect())
    .collect();
  roundtrip(&spill_raw);

  // Nested Vec<Vec<NestedItem>> exercising ItemEnc::encode_slices + StrEnc::encode_nested.
  let items: Vec<Vec<NestedItem>> = (0..90)
    .map(|r| {
      (0..(r % 9) + 1)
        .map(|c| NestedItem {
          count: (c + 1) as i8,
          slot: (r % 36) as u8,
          id: format!("item_kind_{}", (r * 3 + c) % 12),
        })
        .collect()
    })
    .collect();
  roundtrip(&items);
}

#[test]
fn f32_pfor_sparse_patch() {
  // Sparse outlier exponents trigger PFOR patching across decode_to, decode_group, and decode.
  let mk = |n: usize, phase: usize| -> Vec<f32> {
    (0..n)
      .map(|i| match (i + phase) % 193 {
        0 => 1e-30,
        97 => -1e30,
        _ => (1.0 + (i as f32) * 0.001) * if i % 2 == 0 { 1.0 } else { -1.0 },
      })
      .collect()
  };

  for n in [17, 65, 259, 1031] {
    roundtrip(&mk(n, 0));
    let v3: Vec<Vec3> = mk(n, 3)
      .into_iter()
      .zip(mk(n, 17))
      .zip(mk(n, 41))
      .map(|((x, y), z)| Vec3 { x, y, z })
      .collect();
    roundtrip(&v3);
  }

  // Nested odd-length segments force unaligned p3_idx across PFOR patches in decode_group & decode.
  let nested: Vec<Vec<Vec3>> = (0..18)
    .map(|row| {
      let len = (row * 17 + 3) % 73 + 1;
      (0..len)
        .map(|col| Vec3 {
          x: if (row + col) % 61 == 0 {
            1e28
          } else {
            1.0 + col as f32 * 0.01
          },
          y: if (row + col) % 47 == 0 {
            -1e-28
          } else {
            -2.0 - col as f32 * 0.01
          },
          z: if (row + col) % 71 == 0 {
            1e-20
          } else {
            4.0 + col as f32 * 0.01
          },
        })
        .collect()
    })
    .collect();
  roundtrip(&nested);
}

#[derive(Encode, Decode, PartialEq, Debug)]
struct FlatTri {
  v0: Vec3,
  v1: Vec3,
  v2: Vec3,
  n: Vec3,
}
