//! `VectorFloat32` wire layout and TiKV distance kernels.

use core::mem::size_of;

use anydb_tuple::{Error, VectorFloat32, VectorFloat32Ref};

type TestResult = Result<(), Error>;

const DIM_LEN: usize = size_of::<u32>();
const ELEMENT_LEN: usize = size_of::<f32>();

#[test]
fn layout_matches_tikv() -> TestResult {
  let vector = VectorFloat32::from_f32(&[1.0, 2.0])?;
  let mut encoded = Vec::new();
  vector.encode(&mut encoded);
  assert_eq!(encoded, vec![2, 0, 0, 0, 0, 0, 128, 63, 0, 0, 0, 64]);
  assert_eq!(vector.encoded_len(), encoded.len());

  let empty = VectorFloat32::from_f32(&[])?;
  let mut encoded_empty = Vec::new();
  empty.encode(&mut encoded_empty);
  assert_eq!(encoded_empty, vec![0, 0, 0, 0]);

  let mut cursor = encoded.as_slice();
  let decoded = VectorFloat32Ref::decode(&mut cursor)?;
  assert_eq!(decoded.dim(), 2);
  assert_eq!(decoded.as_raw(), &encoded[DIM_LEN..]);
  assert!(cursor.is_empty());

  let empty_raw: &[u8] = &[];
  let mut empty_cursor = empty_raw;
  assert!(matches!(
    VectorFloat32Ref::decode(&mut empty_cursor),
    Err(Error::UnexpectedEof("vector dimension"))
  ));
  assert_eq!(empty_cursor, empty_raw);
  Ok(())
}

#[test]
fn wire_payload_length_must_align_to_element_width() {
  // The wire header announces whole elements, so a payload whose byte length
  // is not a multiple of four is truncated at decode time instead of being
  // read unaligned.
  for len in [1_usize, 2, 3, 5, 6, 7] {
    let dim = u32::try_from(len.div_ceil(ELEMENT_LEN)).expect("dimension fits u32");
    let mut raw = vec![0_u8; DIM_LEN + len];
    raw[..DIM_LEN].copy_from_slice(&dim.to_le_bytes());
    let mut cursor = raw.as_slice();
    assert!(matches!(
      VectorFloat32Ref::decode(&mut cursor),
      Err(Error::UnexpectedEof("vector payload"))
    ));
    assert_eq!(cursor, raw.as_slice());
  }

  let vector = VectorFloat32::from_f32(&[1.0, 2.0]).expect("valid vector");
  let mut encoded = Vec::new();
  vector.encode(&mut encoded);
  let mut cursor = encoded.as_slice();
  let decoded = VectorFloat32Ref::decode(&mut cursor).expect("valid vector");
  assert_eq!(decoded.dim(), 2);
  assert_eq!(decoded.as_raw(), &encoded[DIM_LEN..]);
  assert!(cursor.is_empty());
}

#[test]
fn rejects_non_finite_on_decode() {
  let mut raw = vec![1, 0, 0, 0];
  raw.extend_from_slice(&f32::NAN.to_le_bytes());
  assert!(matches!(
    VectorFloat32Ref::decode(&mut raw.as_slice()),
    Err(Error::VectorNotFinite(0))
  ));

  let mut raw = vec![1, 0, 0, 0];
  raw.extend_from_slice(&f32::INFINITY.to_le_bytes());
  assert!(VectorFloat32Ref::decode(&mut raw.as_slice()).is_err());

  let mut raw = vec![1, 0, 0, 0];
  raw.extend_from_slice(&f32::NEG_INFINITY.to_le_bytes());
  assert!(VectorFloat32Ref::decode(&mut raw.as_slice()).is_err());
}

#[test]
fn distance_kernel_matches_tikv() -> TestResult {
  let left = VectorFloat32Ref::from_f32(&[1.0, 2.0])?;
  let right = VectorFloat32Ref::from_f32(&[4.0, 6.0])?;

  assert_eq!(left.l1_distance(right)?, 7.0);
  let l2 = left.l2_distance(right)?;
  assert_eq!(l2, 5.0);
  assert_eq!(l2.powi(2), 25.0);
  assert_eq!(left.inner_product(right)?, 16.0);
  assert_eq!(left.negative_inner_product(right)?, -16.0);
  assert!((left.l2_norm() - 5.0_f64.sqrt()).abs() < f64::EPSILON);
  assert_eq!(left.dim(), 2);
  Ok(())
}

#[test]
fn cosine_distance_and_zero_vector() -> TestResult {
  let x = VectorFloat32Ref::from_f32(&[1.0, 0.0])?;
  let y = VectorFloat32Ref::from_f32(&[0.0, 1.0])?;
  assert_eq!(x.cosine_distance(y)?, 1.0);

  let zero = VectorFloat32Ref::from_f32(&[0.0, 0.0])?;
  assert!(x.cosine_distance(zero)?.is_nan());
  assert!(zero.cosine_distance(zero)?.is_nan());
  Ok(())
}

#[test]
fn borrowed_decode_round_trip_preserves_the_wire_payload() -> TestResult {
  let vector = VectorFloat32::from_f32(&[1.0, 2.0])?;
  let mut encoded = Vec::new();
  vector.encode(&mut encoded);

  let mut cursor = encoded.as_slice();
  let decoded = VectorFloat32Ref::decode(&mut cursor)?;
  assert!(cursor.is_empty());
  assert_eq!(decoded.as_raw().len() + DIM_LEN, vector.encoded_len());
  assert_eq!(decoded.as_raw(), &encoded[DIM_LEN..]);
  Ok(())
}

#[test]
fn vector_decode_keeps_the_cursor_on_failure() {
  let mut raw = Vec::new();
  raw.extend_from_slice(&1_u32.to_le_bytes());
  raw.extend_from_slice(&f32::NAN.to_le_bytes());
  let mut cursor = raw.as_slice();
  assert!(VectorFloat32Ref::decode(&mut cursor).is_err());
  assert_eq!(cursor, raw.as_slice());
}

#[test]
fn dimension_mismatch_is_rejected() -> TestResult {
  let left = VectorFloat32Ref::from_f32(&[1.0])?;
  let right = VectorFloat32Ref::from_f32(&[1.0, 2.0])?;
  assert!(matches!(
    left.l2_distance(right),
    Err(Error::VectorDimMismatch { left: 1, right: 2 })
  ));
  Ok(())
}
