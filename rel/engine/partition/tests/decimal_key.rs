//! Canonical decimal keys: normalization, hashing and total-order transitivity.

use core::cmp::Ordering;

use anydb_base::{ColId, SqlDecimal};
use anydb_partition::{
  BoundValue, DecimalKey, Error as PartError, HASH_ALGO_PG_V1, HASH_LAYOUT_PG_V1, PartBound,
  PartValue, Partition, PartitionDirectory, PartitionMeta, PartitionScheme, PartitionStrategy,
  SchemeCfg, ValueKind, durable_hash_value,
};
use ihash::{HashMap, HashMapExt};

#[test]
fn normalization_makes_equal_values_hash_identically() {
  assert_eq!(DecimalKey::new(150, 2), DecimalKey::new(15, 1));
  assert_eq!(DecimalKey::new(0, 7), DecimalKey::new(0, 0));
  assert_eq!(DecimalKey::new(-1_200, 3), DecimalKey::new(-12, 1));
  let mut map: HashMap<DecimalKey, u8> = HashMap::new();
  map.insert(DecimalKey::new(150, 2), 1);
  assert_eq!(
    map.get(&DecimalKey::new(15, 1)),
    Some(&1),
    "equal decimals share one hash"
  );
}

#[test]
fn order_widens_only_the_coarser_scale() {
  let one_half = DecimalKey::new(15, 1);
  let one_fifty_five = DecimalKey::new(155, 2);
  let one_fifty_five_five = DecimalKey::new(1_555, 3);
  assert!(one_half < one_fifty_five);
  assert!(one_fifty_five < one_fifty_five_five);
  assert!(one_half < one_fifty_five_five);
  assert_eq!(
    DecimalKey::new(150, 2).cmp(&DecimalKey::new(15, 1)),
    Ordering::Equal
  );

  let neg_half = DecimalKey::new(-15, 1);
  let neg_fifty_five = DecimalKey::new(-155, 2);
  let neg_fifty_five_five = DecimalKey::new(-1_555, 3);
  assert!(neg_fifty_five_five < neg_fifty_five);
  assert!(neg_fifty_five < neg_half);
  assert!(neg_fifty_five_five < neg_half);
}

#[test]
fn overflow_fallback_keeps_the_order_total() {
  let max = DecimalKey::new(i128::MAX, 1);
  let tiny = DecimalKey::new(1, 40);
  let zero = DecimalKey::new(0, 0);
  assert!(max > DecimalKey::new(1, 0));
  assert!(tiny > zero);
  assert!(DecimalKey::new(i128::MAX, 40) < DecimalKey::new(1, 0));
  assert!(DecimalKey::new(2, 40) < DecimalKey::new(i128::MAX, 0));
}

#[test]
fn order_is_transitive_over_mixed_signs_and_scales() {
  let value_li = [
    DecimalKey::new(0, 0),
    DecimalKey::new(1, 0),
    DecimalKey::new(15, 1),
    DecimalKey::new(155, 2),
    DecimalKey::new(1_555, 3),
    DecimalKey::new(-1, 0),
    DecimalKey::new(-15, 1),
    DecimalKey::new(-155, 2),
    DecimalKey::new(i128::MAX, 1),
    DecimalKey::new(1, 40),
  ];
  for first in &value_li {
    for second in &value_li {
      assert_eq!(
        first.cmp(second),
        second.cmp(first).reverse(),
        "ordering is antisymmetric"
      );
      for third in &value_li {
        if first <= second && second <= third {
          assert!(first <= third, "ordering is transitive");
        }
      }
    }
  }
}

#[test]
fn gv7_28_arbitrary_precision_and_non_finite_order_and_hashing() {
  let neg_inf = DecimalKey::try_from_sql_decimal(&SqlDecimal::NegInfinity).expect("-Inf");
  let neg_big = " -1000000000000000000000000000000000000000.00"
    .trim()
    .parse::<DecimalKey>()
    .expect("neg big");
  let neg_small = DecimalKey::new(-15, 1);
  let zero = DecimalKey::new(0, 0);
  let zero_big = "0.00000000000000000000000000000000000000000"
    .parse::<DecimalKey>()
    .expect("zero big");
  let pos_small = DecimalKey::new(15, 1);
  let pos_big = "1000000000000000000000000000000000000000"
    .parse::<DecimalKey>()
    .expect("pos big");
  let pos_big_trailing = "1000000000000000000000000000000000000000.000"
    .parse::<DecimalKey>()
    .expect("pos big trailing");
  let pos_big_plus_one = "1000000000000000000000000000000000000001"
    .parse::<DecimalKey>()
    .expect("pos big + 1");
  let pos_inf = DecimalKey::try_from_sql_decimal(&SqlDecimal::Infinity).expect("Inf");
  let nan = DecimalKey::try_from_sql_decimal(&SqlDecimal::NaN).expect("NaN");

  assert_eq!(zero, zero_big);
  assert_eq!(pos_big, pos_big_trailing);
  assert_eq!(nan, DecimalKey::nan());
  assert!(!neg_inf.is_finite() && neg_inf.is_infinite() && !neg_inf.is_nan());
  assert!(!pos_inf.is_finite() && pos_inf.is_infinite() && !pos_inf.is_nan());
  assert!(!nan.is_finite() && !nan.is_infinite() && nan.is_nan());
  assert!(pos_big.is_finite());

  let mut map: HashMap<DecimalKey, u8> = HashMap::new();
  map.insert(pos_big.clone(), 1);
  assert_eq!(map.get(&pos_big_trailing), Some(&1));

  let ordered = [
    neg_inf.clone(),
    neg_big.clone(),
    neg_small,
    zero,
    pos_small,
    pos_big.clone(),
    pos_big_plus_one,
    pos_inf.clone(),
    nan.clone(),
  ];
  for (i, left) in ordered.iter().enumerate() {
    for (j, right) in ordered.iter().enumerate() {
      assert_eq!(left.cmp(right), i.cmp(&j), "pos {i} vs {j}");
    }
  }

  // Durable v1 partition hashes match for normalized big decimals and separate
  // special values from finite payloads.
  let h_big = durable_hash_value(
    &[PartValue::Decimal(pos_big)],
    HASH_ALGO_PG_V1,
    HASH_LAYOUT_PG_V1,
  )
  .expect("hash big");
  let h_big_trailing = durable_hash_value(
    &[PartValue::Decimal(pos_big_trailing)],
    HASH_ALGO_PG_V1,
    HASH_LAYOUT_PG_V1,
  )
  .expect("hash big trailing");
  assert_eq!(h_big, h_big_trailing);

  let h_neg_inf = durable_hash_value(
    &[PartValue::Decimal(neg_inf)],
    HASH_ALGO_PG_V1,
    HASH_LAYOUT_PG_V1,
  )
  .expect("hash -Inf");
  let h_pos_inf = durable_hash_value(
    &[PartValue::Decimal(pos_inf)],
    HASH_ALGO_PG_V1,
    HASH_LAYOUT_PG_V1,
  )
  .expect("hash +Inf");
  let h_nan = durable_hash_value(
    &[PartValue::Decimal(nan)],
    HASH_ALGO_PG_V1,
    HASH_LAYOUT_PG_V1,
  )
  .expect("hash NaN");
  let h_neg_big = durable_hash_value(
    &[PartValue::Decimal(neg_big)],
    HASH_ALGO_PG_V1,
    HASH_LAYOUT_PG_V1,
  )
  .expect("hash neg big");
  assert_ne!(h_neg_inf, h_pos_inf);
  assert_ne!(h_pos_inf, h_nan);
  assert_ne!(h_neg_inf, h_nan);
  assert_ne!(h_big, h_neg_big);

  // Roundtrip back to SqlDecimal preserves special and >38-digit values.
  assert_eq!(
    DecimalKey::neg_infinity()
      .try_to_sql_decimal()
      .expect("-Inf"),
    SqlDecimal::NegInfinity
  );
  assert_eq!(
    DecimalKey::infinity().try_to_sql_decimal().expect("Inf"),
    SqlDecimal::Infinity
  );
  assert_eq!(
    DecimalKey::nan().try_to_sql_decimal().expect("NaN"),
    SqlDecimal::NaN
  );
  let big_sql = "123456789012345678901234567890123456789012345.6789"
    .parse::<SqlDecimal>()
    .expect("big sql");
  let big_key = DecimalKey::try_from_sql_decimal(&big_sql).expect("big key");
  assert_eq!(
    big_key.try_to_sql_decimal().expect("big roundtrip"),
    big_sql
  );
}

#[test]
fn gv7_28_extreme_scale_preserves_total_order_and_range_routing() {
  let neg_big = "-1e39".parse::<DecimalKey>().expect("-1e39");
  let neg_one = DecimalKey::new(-1, 0);
  let neg_tiny_20k = DecimalKey::new(-1, 20_000);
  let neg_tiny_40k = DecimalKey::new(-1, 40_000);
  let zero = DecimalKey::new(0, 0);
  let pos_tiny_max = DecimalKey::new(1, u32::MAX);
  let pos_tiny_40k = DecimalKey::new(1, 40_000);
  let pos_tiny_20k = DecimalKey::new(1, 20_000);
  let pos_one = DecimalKey::new(1, 0);
  let pos_big = "1e39".parse::<DecimalKey>().expect("1e39");

  // Scale exceeding `i16::MAX` rejects `try_to_sql_decimal` explicitly instead
  // of silently degrading to `SqlDecimal::NaN`.
  assert!(matches!(
    pos_tiny_40k.try_to_sql_decimal(),
    Err(PartError::InvalidBound(_))
  ));
  assert!(pos_tiny_20k.try_to_sql_decimal().is_ok());

  let ordered = [
    DecimalKey::neg_infinity(),
    neg_big.clone(),
    neg_one,
    neg_tiny_20k,
    neg_tiny_40k,
    zero.clone(),
    pos_tiny_max,
    pos_tiny_40k.clone(),
    pos_tiny_20k,
    pos_one.clone(),
    pos_big.clone(),
    DecimalKey::infinity(),
    DecimalKey::nan(),
  ];
  for (i, left) in ordered.iter().enumerate() {
    for (j, right) in ordered.iter().enumerate() {
      assert_eq!(left.cmp(right), i.cmp(&j), "pos {i} vs {j}");
    }
  }
  for first in &ordered {
    for second in &ordered {
      for third in &ordered {
        if first <= second && second <= third {
          assert!(first <= third, "Ord transitivity violated");
        }
      }
    }
  }

  // Range partition routing stays consistent across extreme scales and `Big` bounds.
  let scheme = PartitionScheme::new(
    SchemeCfg::new("p_dec", 1, 1, vec![ColId::new(1)], PartitionStrategy::Range)
      .with_key_kind_li(vec![ValueKind::Decimal]),
    vec![
      Partition::new(
        PartitionMeta::new("p_low", 11, 101),
        PartBound::Range {
          lower: vec![BoundValue::Min],
          upper: vec![BoundValue::Value(PartValue::Decimal(pos_one.clone()))],
        },
      ),
      Partition::new(
        PartitionMeta::new("p_mid", 12, 102),
        PartBound::Range {
          lower: vec![BoundValue::Value(PartValue::Decimal(pos_one))],
          upper: vec![BoundValue::Value(PartValue::Decimal(pos_big.clone()))],
        },
      ),
      Partition::new(
        PartitionMeta::new("p_hi", 13, 103),
        PartBound::Range {
          lower: vec![BoundValue::Value(PartValue::Decimal(pos_big.clone()))],
          upper: vec![BoundValue::Max],
        },
      ),
    ],
  )
  .expect("scheme");
  let dir = PartitionDirectory::new(scheme);
  assert_eq!(
    dir
      .route(&[vec![PartValue::Decimal(pos_tiny_40k)]])
      .expect("route 1e-40000")
      .phys_table_id,
    101
  );
  assert_eq!(
    dir
      .route(&[vec![PartValue::Decimal(zero)]])
      .expect("route 0")
      .phys_table_id,
    101
  );
  assert_eq!(
    dir
      .route(&[vec![PartValue::Decimal(pos_big)]])
      .expect("route 1e39")
      .phys_table_id,
    103
  );
}

#[test]
fn small_vs_big_base100_order_parity_covers_exponents_and_signs() {
  let ordered = [
    "-1e100".parse::<DecimalKey>().expect("-1e100"),
    "-1e39".parse::<DecimalKey>().expect("-1e39"),
    DecimalKey::new(-10_i128.pow(31), 0),
    DecimalKey::new(-10_i128.pow(30), 0),
    DecimalKey::new(-100_i128, 0),
    DecimalKey::new(-15_i128, 1),
    DecimalKey::new(-1_i128, u32::MAX),
    DecimalKey::new(0, 0),
    DecimalKey::new(1_i128, u32::MAX),
    DecimalKey::new(15_i128, 1),
    DecimalKey::new(100_i128, 0),
    DecimalKey::new(10_i128.pow(30), 0),
    DecimalKey::new(10_i128.pow(31), 0),
    "1e39".parse::<DecimalKey>().expect("1e39"),
    "1e100".parse::<DecimalKey>().expect("1e100"),
  ];
  for (i, left) in ordered.iter().enumerate() {
    for (j, right) in ordered.iter().enumerate() {
      assert_eq!(left.cmp(right), i.cmp(&j), "pos {i} vs {j}");
    }
  }
}
