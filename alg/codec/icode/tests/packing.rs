mod common;
#[path = "common/rng.rs"]
mod rng;

use common::roundtrip;
use icode::{Error, decode, encode};
use rng::Rng;

#[test]
fn every_packed_byte_at_delta_boundaries() {
  for (mode, width) in [(2, 1), (3, 2), (4, 4)] {
    let mask = (1u8 << width) - 1;
    // Include the last always-safe base, then every base where a lane might overflow.
    for base in u8::MAX - mask..=u8::MAX {
      for code in 0..=u8::MAX {
        let mut raw = vec![8, mode, base];
        raw.extend_from_slice(&[code; 4][..width]);
        raw.push(0);
        let expected = (0..8)
          .map(|i| {
            let delta = (code >> (i * width % 8)) & mask;
            base.checked_add(delta).ok_or(Error::Packing)
          })
          .collect::<Result<Vec<_>, _>>();
        assert_eq!(decode::<Vec<u8>>(&raw), expected, "{raw:?}");
      }
    }
  }
}

#[test]
fn no_carry_into_a_neighbor_or_padding() {
  assert_eq!(decode::<Vec<bool>>(&[8, 2, 255, 1, 0]), Err(Error::Packing));
  for (mode, width) in [(2, 1), (3, 2), (4, 4)] {
    // Check a lane in a full SIMD block and then the final odd lane.
    let mut raw = vec![33, mode, 255];
    raw.resize(5 + 4 * width, 0);
    raw[3] = 1;
    assert_eq!(decode::<Vec<u8>>(&raw), Err(Error::Packing));
    raw[3] = 0;
    raw[3 + 4 * width] = 1;
    assert_eq!(decode::<Vec<u8>>(&raw), Err(Error::Packing));
    raw[2] = 254;
    let mut expected = vec![254; 32];
    expected.push(255);
    assert_eq!(decode::<Vec<u8>>(&raw), Ok(expected));
  }
}

#[test]
fn only_pfor_has_a_cyclic_base() {
  // Three zero planes followed by a packed f32 exponent plane.
  let mut raw = vec![8, 1, 0, 1, 0, 1, 0, 4, 255, 1, 0, 0, 0, 0];
  assert_eq!(decode::<Vec<f32>>(&raw), Err(Error::Packing));
  raw[8] = 254;
  let mut expected = vec![f32::from_bits(254 << 23); 8];
  expected[0] = f32::INFINITY;
  assert_eq!(decode::<Vec<f32>>(&raw).expect("valid BIT4"), expected);
  raw[7] = 5;
  raw[8] = 255;
  raw.push(0);
  expected.fill(f32::INFINITY);
  expected[0] = 0.0;
  assert_eq!(decode::<Vec<f32>>(&raw), Ok(expected));
}

#[test]
fn pfor_saves_one_byte_over_raw() {
  // One outlier in the initial window, then 1014 more after it. The column
  // takes 2 header bytes + 1019 packed bytes + 2 count bytes + 1015 escapes.
  let mut value = [0u8; 2038];
  value[1] = 100;
  value[1024..].fill(100);
  let raw = encode(&value);
  assert_eq!(raw.len(), value.len() + 1);
  assert_eq!(decode::<[u8; 2038]>(&raw), Ok(value));
}

#[test]
fn pfor_escape_outside_direct_window() {
  for base in 0..=u8::MAX {
    for delta in 0..=u8::MAX {
      let value = base.wrapping_add(delta);
      let raw = [8, 5, base, 15, 0, 0, 0, 1, value, 0];
      let got = decode::<Vec<u8>>(&raw);
      if delta < 15 {
        assert_eq!(got, Err(Error::Packing));
      } else {
        let mut expected = [base; 8];
        expected[0] = value;
        assert_eq!(got.unwrap(), expected);
      }
    }
  }
}

#[test]
fn float_pfor_escape_window() {
  // Exercise both sparse and dense exponent patches.
  for n in [8usize, 258] {
    let mut raw = if n == 8 {
      vec![8]
    } else {
      let mut len = vec![255];
      len.extend((n as u64).to_le_bytes());
      len
    };
    raw.extend([1, 0, 1, 0, 1, 0, 5, 250]);
    raw.resize(raw.len() + n / 2, 0xff);
    if n == 8 {
      raw.push(8);
    } else {
      raw.extend([0x82, 2]);
    }
    raw.resize(raw.len() + n, 9);
    raw.push(0);
    assert_eq!(
      decode::<Vec<f32>>(&raw).unwrap(),
      vec![f32::from_bits(9 << 23); n]
    );
    let last = raw.len() - 2;
    raw[last] = 8;
    assert_eq!(decode::<Vec<f32>>(&raw), Err(Error::Packing));
  }
}

#[test]
fn non_canonical_packed_trailing_bits_and_esc_varint() {
  // PFOR overlong esc_n varint must return Error::Packing, truncated must return Error::Eof.
  let mut pfor_overlong = vec![8, 5, 0, 0, 0, 0, 0, 0x81, 0x00, 0];
  assert_eq!(decode::<Vec<u8>>(&pfor_overlong), Err(Error::Packing));
  pfor_overlong.remove(8);
  assert_eq!(decode::<Vec<u8>>(&pfor_overlong), Err(Error::Eof));

  // n = 9: BIT1 uses 1 bit of byte 1, BIT2 uses 2 bits of byte 2, BIT4/PFOR use low nibble of byte 4.
  for mut raw in [
    vec![9, 2, 0, 0, 0x02],             // BIT1 unused bit
    vec![9, 3, 0, 0, 0, 0x04],          // BIT2 unused bit
    vec![9, 4, 0, 0, 0, 0, 0, 0x10],    // BIT4 unused high nibble
    vec![9, 5, 0, 0, 0, 0, 0, 0x10, 0], // PFOR unused high nibble
  ] {
    raw.push(0);
    assert_eq!(decode::<Vec<u8>>(&raw), Err(Error::Packing));
  }

  // Bool Option::Some count fast-path (BIT1 base = 0, n = 9).
  let mut opt_bool = vec![9, 2, 0, 0, 0x02];
  opt_bool.extend_from_slice(&[0u8; 9]);
  opt_bool.push(0);
  assert_eq!(decode::<Vec<Option<u8>>>(&opt_bool), Err(Error::Packing));

  // Float fast-path BIT4 and PFOR on plane 3 (n = 9, planes 0..2 CONST 0).
  let f32_bit4 = [9, 1, 0, 1, 0, 1, 0, 4, 0, 0, 0, 0, 0, 0x10, 0];
  assert_eq!(decode::<Vec<f32>>(&f32_bit4), Err(Error::Packing));

  let f32_pfor = [9, 1, 0, 1, 0, 1, 0, 5, 0, 0, 0, 0, 0, 0x10, 0, 0];
  assert_eq!(decode::<Vec<f32>>(&f32_pfor), Err(Error::Packing));
}

#[test]
fn u8_packing_lengths_and_spans() {
  // Every length 0..=70 for u8 byte packing modes (BIT1/BIT2/BIT4/PFOR/CONST/RAW).
  for n in 0..=70usize {
    for span in [1u8, 2, 4, 15, 240] {
      let mut r = Rng(100 + n as u64 + u64::from(span));
      let v: Vec<u8> = (0..n)
        .map(|i| {
          if span == 240 && i % 20 == 0 {
            245
          } else {
            10 + (r.below(u64::from(span)) as u8)
          }
        })
        .collect();
      roundtrip(&v);
    }
  }
}
