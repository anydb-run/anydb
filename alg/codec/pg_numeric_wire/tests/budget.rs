//! Shared expansion limits on binary scalar decoding.

use pg_numeric_wire::{Numeric, Special, error::Error};

#[test]
fn budget_charges_exact_text_before_scalar_expansion() {
  let mut wire = Vec::new();
  Numeric::write_i128(&mut wire, -1, 3).unwrap();
  let mut remaining = 6 + 3;
  assert_eq!(
    Numeric::decode_with_budget(&wire, &mut remaining),
    Ok(Numeric::Small(-1, 3))
  );
  assert_eq!(remaining, 3);
  wire.clear();
  Special::NaN.write(&mut wire);
  assert_eq!(
    Numeric::decode_with_budget(&wire, &mut remaining),
    Ok(Numeric::Special(Special::NaN))
  );
  assert_eq!(remaining, 0);

  wire.clear();
  Numeric::write_coefficient(&mut wire, "1", -131071).unwrap();
  remaining = 131071;
  assert_eq!(
    Numeric::decode_with_budget(&wire, &mut remaining),
    Err(Error::TextLimit(131072))
  );
  assert_eq!(remaining, 131071);
  remaining += 1;
  assert_eq!(
    Numeric::decode_with_budget(&wire, &mut remaining),
    Numeric::decode(&wire)
  );
  assert_eq!(remaining, 0);
  assert_eq!(
    Numeric::decode_with_budget(&wire[..7], &mut remaining),
    Err(Error::Length { need: 8, got: 7 })
  );
}
