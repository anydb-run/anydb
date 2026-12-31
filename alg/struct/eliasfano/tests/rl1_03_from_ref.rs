use eliasfano::{EliasFano, EliasFanoRef};

#[test]
fn elias_fano_from_ref_preserves_exact_representation() {
  let empty = EliasFano::from_sorted(&[]).unwrap();
  let empty_bytes = empty.to_bytes();
  let empty_from_ref = EliasFano::from(EliasFanoRef::from_bytes(&empty_bytes).unwrap());
  assert_eq!(empty_from_ref, empty);

  let flat = vec![42u64; 300];
  let flat_ef = EliasFano::from_sorted(&flat).unwrap();
  let flat_bytes = flat_ef.to_bytes();
  let flat_from_ref = EliasFano::from(EliasFanoRef::from_bytes(&flat_bytes).unwrap());
  assert_eq!(flat_from_ref, flat_ef);

  assert_eq!(flat_from_ref.next_geq(42), Some((0, 42)));

  let mut seq = Vec::with_capacity(5_000);
  let mut acc = 7u64;
  for i in 0..5_000usize {
    acc += ((i * 17 + 3) % 29) as u64;
    seq.push(acc);
  }
  let owned = EliasFano::from_sorted(&seq).unwrap();
  let bytes = owned.to_bytes();
  let mut padded = vec![0xA5u8; bytes.len() + 7];
  padded[3..3 + bytes.len()].copy_from_slice(&bytes);
  let view = EliasFanoRef::from_bytes(&padded[3..3 + bytes.len()]).unwrap();
  let materialized = EliasFano::from(view);
  assert_eq!(materialized, owned);
  assert_eq!(materialized.iter().collect::<Vec<_>>(), seq);
  for (idx, &v) in seq.iter().enumerate().step_by(31) {
    assert_eq!(materialized.get(idx), Some(v));
    assert_eq!(materialized.next_geq(v), owned.next_geq(v));
  }
}
