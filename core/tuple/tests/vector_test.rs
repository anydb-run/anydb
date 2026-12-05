//! `VectorFloat32` wire layout and TiKV distance kernels.

use anydb_tuple::{Error, VectorFloat32, VectorFloat32Ref};

type TestResult = Result<(), Error>;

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
  assert_eq!(decoded.as_raw(), vector.as_ref().as_raw());
  assert!(cursor.is_empty());

  let empty_raw: &[u8] = &[];
  let mut empty_cursor = empty_raw;
  let empty_ref = VectorFloat32Ref::decode(&mut empty_cursor)?;
  assert!(empty_ref.is_empty());
  Ok(())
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

  assert!(VectorFloat32Ref::new(&[1, 2, 3]).is_err());
}

#[test]
fn distance_kernel_matches_tikv() -> TestResult {
  let left = VectorFloat32::from_f32(&[1.0, 2.0])?;
  let right = VectorFloat32::from_f32(&[4.0, 6.0])?;
  let left = left.as_ref();
  let right = right.as_ref();

  assert_eq!(left.l1_distance(right)?, 7.0);
  assert_eq!(left.l2_distance(right)?, 5.0);
  assert_eq!(left.l2_squared_distance(right)?, 25.0);
  assert_eq!(left.inner_product(right)?, 16.0);
  assert_eq!(left.negative_inner_product(right)?, -16.0);
  assert!((left.l2_norm() - 5.0_f64.sqrt()).abs() < f64::EPSILON);
  assert_eq!(left.dim(), 2);
  Ok(())
}

#[test]
fn cosine_distance_and_zero_vector() -> TestResult {
  let x = VectorFloat32::from_f32(&[1.0, 0.0])?;
  let y = VectorFloat32::from_f32(&[0.0, 1.0])?;
  assert_eq!(x.as_ref().cosine_distance(y.as_ref())?, 1.0);

  let zero = VectorFloat32::from_f32(&[0.0, 0.0])?;
  assert!(x.as_ref().cosine_distance(zero.as_ref())?.is_nan());
  assert!(zero.as_ref().cosine_distance(zero.as_ref())?.is_nan());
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
  let left = VectorFloat32::from_f32(&[1.0])?;
  let right = VectorFloat32::from_f32(&[1.0, 2.0])?;
  assert!(matches!(
    left.as_ref().l2_distance(right.as_ref()),
    Err(Error::VectorDimMismatch { left: 1, right: 2 })
  ));
  Ok(())
}
