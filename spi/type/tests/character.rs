//! Catalog and SQL assignment boundaries for bounded character types.

use std::error;

use anydb_spi_type::{CharacterWidth, TypeErr};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn width_round_trip_and_assignment() -> TestResult {
  for limit in [1, 255, 65_536, 10_485_760] {
    let width = CharacterWidth::new(limit).ok_or_else(|| format!("invalid width: {limit}"))?;
    assert_eq!(width.typmod(), limit + 4);
    assert_eq!(CharacterWidth::from_typmod(width.typmod()), Some(width));
  }
  for invalid in [i32::MIN, -1, 0, 10_485_761, i32::MAX] {
    assert_eq!(CharacterWidth::new(invalid), None);
  }
  // Catalog literals pass through `clamped`, which never rejects a literal.
  assert_eq!(CharacterWidth::clamped(255).get(), 255);
  assert_eq!(CharacterWidth::clamped(0).get(), 1);
  assert_eq!(CharacterWidth::clamped(i32::MAX).get(), CharacterWidth::MAX);
  let width = CharacterWidth::new(2).ok_or("invalid width: 2")?;
  assert_eq!(width.assign("树🌳"), Ok("树🌳"));
  assert_eq!(width.assign("树🌳   "), Ok("树🌳"));
  assert_eq!(width.assign("a   "), Ok("a "));
  for text in ["树🌳\t", "树🌳　", "树🌳 x", "ab🌳"] {
    assert_eq!(width.assign(text), Err(TypeErr::StringTooLong(2)));
  }
  Ok(())
}

#[test]
fn fixed_width_assignment_and_borrowed_casts() -> TestResult {
  let width = CharacterWidth::new(2).ok_or("valid width")?;
  let text = "树🌳长";
  assert_eq!(width.truncate(text).as_ptr(), text.as_ptr());
  assert_eq!(width.cast_fixed(text).as_ptr(), text.as_ptr());
  assert_eq!(width.cast_fixed(text), "树🌳");
  assert_eq!(
    width
      .assign_fixed("树")
      .map_err(|err| format!("pad: {err}"))?,
    "树 "
  );
  assert_eq!(
    width
      .assign_fixed("树🌳   ")
      .map_err(|err| format!("trim: {err}"))?,
    "树🌳"
  );
  assert!(width.assign_fixed("树🌳\t").is_err());
  Ok(())
}
