mod common;

use std::{
  net::{IpAddr, Ipv4Addr, Ipv6Addr},
  time::Duration,
};

use common::roundtrip;
use icode::{Buffer, Error, decode, decode_with_limit, encode};

#[test]
fn length_limit_is_independent_of_compression() {
  assert_eq!(decode_with_limit::<()>(&[], 1 << 30), Err(Error::Len));
  let data = vec![0u8; 1_000_000];
  let raw = encode(&data);
  assert_eq!(decode::<Vec<u8>>(&raw).unwrap(), data);
  assert_eq!(
    decode_with_limit::<Vec<u8>>(&raw, data.len() - 1),
    Err(Error::Len)
  );
  let mut buf = Buffer::new();
  assert_eq!(
    buf.decode_with_limit::<Vec<u8>>(&raw, data.len()).unwrap(),
    data
  );
  assert_eq!(buf.decode_with_limit::<Vec<u8>>(&raw, 0), Err(Error::Len));
  assert_eq!(buf.decode::<Vec<u8>>(&raw).unwrap(), data);
}

#[test]
fn every_root_has_a_canonical_trailer() {
  assert_eq!(encode(&()), [0]);
  assert_eq!(encode(&42u8), [42, 0]);
  assert_eq!(decode::<()>(&[]), Err(Error::Eof));
  assert_eq!(decode::<()>(&[0, 0x80]), Err(Error::Meta));
  assert_eq!(decode::<()>(&[0, 1]), Err(Error::Trailing));
}

#[test]
fn zst_roundtrip() {
  roundtrip(&());
  roundtrip(&[(); 4]);
  roundtrip(&Vec::<()>::new());
  roundtrip(&vec![(); 17]);
  roundtrip(&((), 42u32));
  roundtrip(&vec![((), "hi".to_string()); 5]);
}

#[test]
fn option_and_tuple_drop_and_empty() {
  let opt_li: Vec<Option<String>> = (0..64)
    .map(|i| (i % 3 != 0).then(|| format!("item-{i}")))
    .collect();
  roundtrip(&opt_li);
  roundtrip(&Vec::<Option<String>>::new());

  let tup_li: Vec<(String, Vec<u8>, f32, f32)> = (0..64)
    .map(|i| (format!("k{i}"), vec![i as u8; i % 5], i as f32, -(i as f32)))
    .collect();
  roundtrip(&tup_li);
  roundtrip(&Vec::<(String, Vec<u8>, f32, f32)>::new());
}

#[test]
fn large_string_transitions_and_stack() {
  // Const run > BATCH (3000 empty strings) transitioning into Dict8 -> Dict16 -> Dict48 -> DictLong -> Raw.
  let mut li = vec![String::new(); 3000];
  for i in 0..300 {
    li.push(format!("s{}", i % 20));
  }
  for i in 0..300 {
    li.push(format!("mid-len-{:04}", i % 40));
  }
  for i in 0..300 {
    li.push(format!("long-key-payload-{:08}-tail", i % 60));
  }
  for i in 0..1100 {
    li.push(match i % 6 {
      0 => String::new(),
      1 => "a".into(),
      2 => format!("u{i:04}"),
      3 => format!("0123456789abcdef-{i:04}"),
      4 => format!("é-utf8-{}-{}", "x".repeat(40), i),
      _ => "z".repeat(90),
    });
  }
  roundtrip(&li);
}

#[test]
fn batch_builtin_tuple_decode_to() {
  let long_a = "L".repeat(64) + "_alpha_long_dictionary_entry";
  let long_b = "M".repeat(72) + "_beta_long_dictionary_entry";
  let batch_builtin_li: Vec<_> = (0..80)
    .map(|i| {
      let dur = Duration::new(i as u64, (i as u32) * 1_000);
      let res = if i % 3 == 0 {
        Err(i as u16)
      } else {
        Ok(format!("ok_{}", i % 5))
      };
      let ip = if i % 2 == 0 {
        IpAddr::V4(Ipv4Addr::new(10, 0, 0, i as u8))
      } else {
        IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, i as u16))
      };
      let ch = char::from_u32(0x4E00 + (i as u32 % 17)).unwrap();
      let s = if i % 2 == 0 {
        long_a.clone()
      } else {
        long_b.clone()
      };
      (dur, res, ip, ch, s)
    })
    .collect();
  roundtrip(&batch_builtin_li);
}

#[test]
fn cyclic_pfor_and_zero_min_planar_int() {
  // Values clustering across 252..=255 and 0..=3 should use cyclic PFOR (< raw size).
  let mut wrap_u8: Vec<u8> = (0..128)
    .map(|i| match i % 6 {
      0 => 253,
      1 => 255,
      2 => 0,
      3 => 2,
      4 => 3,
      _ => 254,
    })
    .collect();
  wrap_u8[40] = 100;
  let enc_u8 = encode(&wrap_u8);
  assert!(enc_u8.len() < wrap_u8.len());
  assert_eq!(decode::<Vec<u8>>(&enc_u8), Ok(wrap_u8));

  // Unsigned ints with min == 0 and top byte < 16 should use planar packing (< raw size).
  let zero_min: Vec<u16> = (0..128)
    .map(|i| ((i % 10) << 8) as u16 | (i as u16 & 15))
    .collect();
  let enc_u16 = encode(&zero_min);
  assert!(enc_u16.len() < zero_min.len() * 2);
  assert_eq!(decode::<Vec<u16>>(&enc_u16), Ok(zero_min));
}

#[test]
fn short_strings_and_bytes_at_every_offset() {
  let text = "0123456789abcdef".repeat(5);
  let mut buf = Buffer::new();
  for offset in 0..16 {
    for max in [8, 16, 32, 64] {
      let li: Vec<_> = (0..=max).map(|n| &text[offset..offset + n]).collect();
      let repeated = li.repeat(8);
      let raw = buf.encode(&repeated);
      assert_eq!(decode::<Vec<&str>>(raw).unwrap(), repeated);
      let bytes: Vec<_> = li.iter().map(|s| s.as_bytes()).collect();
      assert_eq!(decode::<Vec<Vec<u8>>>(buf.encode(&bytes)).unwrap(), bytes);
    }
  }
}
