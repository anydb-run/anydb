//! Integration tests for locality placement hints, read consistency, and fault-domain types.

use anydb_spi_type::{
  DcId, Jurisdiction, LinkScope, Locality, LocationHint, RackId, ReadConsistency, RegionId, TypeErr,
};

fn explicit_region_round_trip(region: u16) -> bool {
  match LocationHint::from_raw_parts(7, region) {
    Ok(LocationHint::Region(id)) => id.0 == region,
    _ => false,
  }
}

fn bounded_staleness_round_trip(max_stale_ms: u32) -> bool {
  match ReadConsistency::from_raw_parts(1, max_stale_ms) {
    Ok(ReadConsistency::BoundedStaleness { max_stale_ms: got }) => got == max_stale_ms,
    _ => false,
  }
}

const AUTO_PARTS: (u8, u16) = LocationHint::Auto.to_raw_parts();
const REGION_PARTS: (u8, u16) = LocationHint::Region(RegionId(42)).to_raw_parts();
const STRONG_PARTS: (u8, u32) = ReadConsistency::Strong.to_raw_parts();
const STALE_PARTS: (u8, u32) = ReadConsistency::BoundedStaleness {
  max_stale_ms: 1_500,
}
.to_raw_parts();

const _: () = assert!(AUTO_PARTS.0 == 0 && AUTO_PARTS.1 == 0);
const _: () = assert!(REGION_PARTS.0 == 7 && REGION_PARTS.1 == 42);
const _: () = assert!(STRONG_PARTS.0 == 0 && STRONG_PARTS.1 == 0);
const _: () = assert!(STALE_PARTS.0 == 1 && STALE_PARTS.1 == 1_500);

#[test]
fn location_hint_defaults_and_ordering() {
  assert!(explicit_region_round_trip(9));
  assert!(bounded_staleness_round_trip(250));
  assert_eq!(LocationHint::default(), LocationHint::Auto);

  let ordered = [
    LocationHint::Auto,
    LocationHint::Wnam,
    LocationHint::Enam,
    LocationHint::Weur,
    LocationHint::Eeur,
    LocationHint::Apac,
    LocationHint::Oc,
    LocationHint::Region(RegionId(0)),
  ];
  for pair in ordered.windows(2) {
    assert!(
      pair[0] < pair[1],
      "expected strict discriminant ordering for {:?} < {:?}",
      pair[0],
      pair[1]
    );
  }
  assert!(LocationHint::Oc < LocationHint::Region(RegionId(0)));
  assert_eq!(
    LocationHint::Region(RegionId(1)),
    LocationHint::Region(RegionId(1))
  );
  assert_ne!(
    LocationHint::Region(RegionId(1)),
    LocationHint::Region(RegionId(2))
  );
}

#[test]
fn location_hint_exact_tags_and_round_trip() {
  let named = [
    (LocationHint::Auto, 0_u8),
    (LocationHint::Wnam, 1),
    (LocationHint::Enam, 2),
    (LocationHint::Weur, 3),
    (LocationHint::Eeur, 4),
    (LocationHint::Apac, 5),
    (LocationHint::Oc, 6),
  ];
  for (hint, tag) in named {
    assert_eq!(hint.to_raw_parts(), (tag, 0));
    assert_eq!(LocationHint::from_raw_parts(tag, 0), Ok(hint));
    // Region payload is ignored for named hints so decoding stays total.
    assert_eq!(LocationHint::from_raw_parts(tag, 77), Ok(hint));
  }

  let explicit = LocationHint::Region(RegionId(0x1234));
  assert_eq!(explicit.to_raw_parts(), (7, 0x1234));
  assert_eq!(LocationHint::from_raw_parts(7, 0x1234), Ok(explicit));
  assert_eq!(
    LocationHint::from_raw_parts(7, 0),
    Ok(LocationHint::Region(RegionId(0)))
  );
  assert_eq!(
    LocationHint::from_raw_parts(7, u16::MAX),
    Ok(LocationHint::Region(RegionId(u16::MAX)))
  );
}

#[test]
fn location_hint_rejects_unknown_tags() {
  for tag in [8_u8, 9, 64, 255] {
    assert_eq!(
      LocationHint::from_raw_parts(tag, 1),
      Err(TypeErr::InvalidTag(tag))
    );
  }
}

#[test]
fn read_consistency_defaults_ordering_and_tags() {
  assert_eq!(ReadConsistency::default(), ReadConsistency::Strong);

  assert_eq!(ReadConsistency::Strong.to_raw_parts(), (0, 0));
  assert_eq!(
    ReadConsistency::BoundedStaleness { max_stale_ms: 0 }.to_raw_parts(),
    (1, 0)
  );
  assert_eq!(
    ReadConsistency::BoundedStaleness {
      max_stale_ms: 5_000
    }
    .to_raw_parts(),
    (1, 5_000)
  );
  assert_eq!(ReadConsistency::LocalCache.to_raw_parts(), (2, 0));

  assert!(
    ReadConsistency::Strong
      < ReadConsistency::BoundedStaleness {
        max_stale_ms: u32::MAX
      }
  );
  assert!(
    ReadConsistency::BoundedStaleness {
      max_stale_ms: u32::MAX
    } < ReadConsistency::LocalCache
  );
}

#[test]
fn read_consistency_round_trip_and_invalid_tags() {
  assert_eq!(
    ReadConsistency::from_raw_parts(0, 0),
    Ok(ReadConsistency::Strong)
  );
  assert_eq!(
    ReadConsistency::from_raw_parts(0, 99),
    Ok(ReadConsistency::Strong)
  );
  assert_eq!(
    ReadConsistency::from_raw_parts(1, 250),
    Ok(ReadConsistency::BoundedStaleness { max_stale_ms: 250 })
  );
  assert_eq!(
    ReadConsistency::from_raw_parts(1, u32::MAX),
    Ok(ReadConsistency::BoundedStaleness {
      max_stale_ms: u32::MAX
    })
  );
  assert_eq!(
    ReadConsistency::from_raw_parts(2, 0),
    Ok(ReadConsistency::LocalCache)
  );

  for tag in [3_u8, 4, 128, 255] {
    assert_eq!(
      ReadConsistency::from_raw_parts(tag, 10),
      Err(TypeErr::InvalidTag(tag))
    );
  }
}

#[test]
fn locality_and_jurisdiction_sanity() {
  assert_eq!(Jurisdiction::default(), Jurisdiction::Global);
  assert_eq!(Jurisdiction::Custom(9).to_raw_parts(), (4, 9));
  assert_eq!(
    Jurisdiction::from_raw_parts(4, 9),
    Ok(Jurisdiction::Custom(9))
  );
  assert_eq!(
    Jurisdiction::from_raw_parts(5, 0),
    Err(TypeErr::InvalidTag(5))
  );

  let near = Locality::new(RegionId(1), DcId(2), RackId(3), Jurisdiction::Global);
  let other_rack = Locality::new(RegionId(1), DcId(2), RackId(4), Jurisdiction::Global);
  let other_dc = Locality::new(RegionId(1), DcId(5), RackId(3), Jurisdiction::Global);
  let other_region = Locality::new(RegionId(6), DcId(2), RackId(3), Jurisdiction::Global);

  assert_eq!(near.scope_to(&near), LinkScope::SameRack);
  assert_eq!(near.scope_to(&other_rack), LinkScope::SameDc);
  assert_eq!(near.scope_to(&other_dc), LinkScope::SameRegion);
  assert_eq!(near.scope_to(&other_region), LinkScope::CrossRegion);

  assert_eq!(near.to_raw_parts(), (1, 2, 3, 0, 0));
  assert_eq!(Locality::from_raw_parts(1, 2, 3, 0, 0), Ok(near));
}
