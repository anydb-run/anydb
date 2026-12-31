//! Integration tests for the bounded singleflight table.

use hio_dns::{JoinRole, Singleflight};

#[test]
fn singleflight_respects_max_keys_ceiling() {
  let sf = Singleflight::<u32, ()>::with_max_keys(2);
  assert!(matches!(sf.join(1), JoinRole::Lead(_)));
  assert!(matches!(sf.join(2), JoinRole::Lead(_)));
  assert!(matches!(sf.join(1), JoinRole::Wait(_)));
  assert!(matches!(sf.join(3), JoinRole::Lead(_)));
  assert_eq!(sf.len(), 2);
  assert!(!sf.contains_key(&3));

  let zero = Singleflight::<u32, ()>::with_max_keys(0);
  assert!(matches!(zero.join(1), JoinRole::Lead(_)));
  assert_eq!(zero.len(), 0);
  assert!(zero.is_empty());
}
