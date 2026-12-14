//! Canonical decimal keys: normalization, hashing and total-order transitivity.

use core::cmp::Ordering;

use anydb_partition::DecimalKey;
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
  for &first in &value_li {
    for &second in &value_li {
      assert_eq!(
        first.cmp(&second),
        second.cmp(&first).reverse(),
        "ordering is antisymmetric"
      );
      for &third in &value_li {
        if first <= second && second <= third {
          assert!(first <= third, "ordering is transitive");
        }
      }
    }
  }
}
