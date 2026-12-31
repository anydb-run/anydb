//! One Bind quota covers separate arrays and scalar values in either order.

use anydb_pg_proto::{NumericBudget, ProtoError};
use anydb_spi_type::SqlType;

const ONE: [u8; 10] = [0, 1, 0, 0, 0, 0, 0, 0, 0, 1];
const HUGE: [u8; 10] = [0, 1, 127, 255, 0, 0, 0, 0, 3, 232];

fn array(value: &[u8]) -> Vec<u8> {
  let mut raw = Vec::new();
  for word in [1_i32, 1, 1700, 2, 1, -1, value.len() as i32] {
    raw.extend_from_slice(&word.to_be_bytes());
  }
  raw.extend_from_slice(value);
  raw
}

#[test]
fn ur7_14_bind_array_and_scalar_share_one_limit() {
  let resolve = |_| Some(SqlType::Numeric);
  let mut quota = NumericBudget::new(131073);
  let first = quota.decode_array(&array(&HUGE), resolve).unwrap();
  assert!(first.as_ref().is_null(0));
  assert_eq!(first.as_ref().raw_elem_slice(1).unwrap().len(), 131072);
  assert!(matches!(
    quota.decode_array(&array(&HUGE), resolve),
    Err(ProtoError::LengthLimit {
      what: "numeric array bytes",
      len: 262144
    })
  ));
  assert_eq!(quota.decode_scalar(&ONE).unwrap().to_string(), "1");
  assert!(matches!(
    quota.decode_scalar(&ONE),
    Err(ProtoError::LengthLimit {
      what: "numeric bytes",
      len: 131074
    })
  ));

  let mut quota = NumericBudget::new(1);
  assert!(matches!(
    quota.decode_scalar(&ONE[..7]),
    Err(ProtoError::Eof { .. })
  ));
  quota.decode_scalar(&ONE).unwrap();
  assert!(matches!(
    quota.decode_array(&array(&ONE), resolve),
    Err(ProtoError::LengthLimit {
      what: "numeric array bytes",
      len: 2
    })
  ));
}
