use anydb_base::Tso;

/// Bitmask extracting the 18-bit logical counter.
const TSO_LOGICAL_MASK: u64 = (1_u64 << 18) - 1;

#[test]
fn tso_composes_and_extracts_component() {
  assert_eq!(Tso::ZERO.get(), 0);

  let physical_ms = 1_760_000_000_123_u64;
  let logical = 42_u64;
  let tso = Tso::compose(physical_ms, logical).unwrap();
  assert_eq!(tso.physical_ms(), physical_ms);
  assert_eq!(tso.logical(), logical);

  let encoded = tso.to_be_bytes();
  let decoded = Tso::from_be_bytes(&encoded).unwrap();
  assert_eq!(decoded, tso);

  let next = Tso::compose(physical_ms, logical + 1).unwrap();
  assert!(tso < next);
  assert!(encoded < next.to_be_bytes());
}

#[test]
fn tso_rejects_out_of_range_component_and_length() {
  assert!(Tso::compose(1, TSO_LOGICAL_MASK + 1).is_err());
  assert!(Tso::compose(u64::MAX, 0).is_err());
  assert!(Tso::from_be_bytes(&[0; 7]).is_err());
  assert!(Tso::from_be_bytes(&[0; 9]).is_err());
}
