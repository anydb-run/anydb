use anydb_base::{
  Error, TSO_LOGICAL_BIT, TSO_LOGICAL_MASK, Tso, hlc_to_tso, hlc_to_tso_u64, tso_to_hlc,
  tso_to_hlc_u64,
};
use anydb_spi_type::HlcTs;

#[test]
fn tso_composes_and_orders() {
  assert_eq!(Tso::ZERO.get(), 0);

  let physical_ms = 1_760_000_000_123_u64;
  let logical = 42_u64;
  let tso = Tso::compose(physical_ms, logical).unwrap();
  assert_eq!(tso.get(), (physical_ms << TSO_LOGICAL_BIT) | logical);

  let encoded = tso.to_be_bytes();
  let decoded = Tso::from_be_bytes(&encoded).unwrap();
  assert_eq!(decoded, tso);

  let next = Tso::compose(physical_ms, logical + 1).unwrap();
  assert!(tso < next);
  assert!(encoded < next.to_be_bytes());
}

#[test]
fn tso_rejects_out_of_range_component_and_length() {
  assert!(matches!(
    Tso::compose(1, TSO_LOGICAL_MASK + 1),
    Err(Error::Tso(_))
  ));
  assert!(matches!(Tso::compose(u64::MAX, 0), Err(Error::Tso(_))));
  assert!(matches!(Tso::from_be_bytes(&[0; 7]), Err(Error::Tso(_))));
  assert!(matches!(Tso::from_be_bytes(&[0; 9]), Err(Error::Tso(_))));
}

#[test]
fn tso_exposes_the_physical_millisecond() {
  let physical_ms = 1_760_000_000_123_u64;
  let tso = Tso::compose(physical_ms, 17).unwrap();
  assert_eq!(tso.physical_ms(), physical_ms);
  assert_eq!(anydb_base::tso_physical_ms(tso.get()), physical_ms);
  assert_eq!(anydb_base::tso_physical_ms(Tso::ZERO.get()), 0);
}

#[test]
fn hlc_tso_round_trip_and_logical_boundaries() {
  for logical in [0_u32, ((1_u32 << 18) - 1)] {
    let hlc = HlcTs::new(1_760_000_000_123, logical);
    let tso = hlc_to_tso(hlc).expect("logical within 18 bits must succeed");
    assert_eq!(tso_to_hlc(tso), hlc);
    let raw = hlc_to_tso_u64(hlc).expect("u64 logical within 18 bits must succeed");
    assert_eq!(raw, tso.get());
    assert_eq!(tso_to_hlc_u64(raw), hlc);
  }

  let overflow = HlcTs::new(1_760_000_000_123, 1_u32 << 18);
  assert!(matches!(hlc_to_tso(overflow), Err(Error::Tso(_))));
  assert!(matches!(hlc_to_tso_u64(overflow), Err(Error::Tso(_))));
}
