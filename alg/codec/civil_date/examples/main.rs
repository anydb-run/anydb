use std::error::Error;

use civil_date::{
  civil_from_days, days_from_civil, days_in_month, format_rfc2822_utc, is_leap_year,
  parse_rfc2822_ms,
};

fn main() -> Result<(), Box<dyn Error>> {
  let days = days_from_civil(2024, 2, 29);
  assert_eq!(civil_from_days(days), (2024, 2, 29));
  assert!(is_leap_year(2000));
  assert!(!is_leap_year(1900));
  assert_eq!(days_in_month(2024, 2), 29);
  assert_eq!(days_in_month(2023, 2), 28);

  let epoch_ms = (days as u64) * 86_400_000 + 45_296_000;
  let mut formatted = String::new();
  format_rfc2822_utc(epoch_ms, &mut formatted)?;
  assert_eq!(formatted, "Thu, 29 Feb 2024 12:34:56 +0000");
  assert_eq!(parse_rfc2822_ms(&formatted), Some(epoch_ms));

  // Invalid calendar dates such as Feb 30 are rejected.
  assert_eq!(parse_rfc2822_ms("Fri, 30 Feb 2024 12:00:00 +0000"), None);

  println!("days={days} rfc2822={formatted}");
  Ok(())
}
