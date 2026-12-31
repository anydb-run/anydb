# civil_date

Zero-dependency `#![no_std]` proleptic Gregorian calendar conversion and optional RFC 2822 / RFC 5322 UTC date codec.

## Capabilities

- Const pure-integer Gregorian conversion (`days_from_civil`, `civil_from_days`) with exact round-trip across negative years, leap centuries, and `i32` day-count bounds.
- Leap-year and month-length helpers (`is_leap_year`, `days_in_month`) following proleptic Gregorian rules.
- Optional zero-allocation `rfc2822` feature (`format_rfc2822_utc` via `core::fmt::Write`, `parse_rfc2822_ms`) validating real month lengths and rejecting impossible dates such as February 30.

## Usage

```rust
use civil_date::{
  civil_from_days, days_from_civil, days_in_month, format_rfc2822_utc, is_leap_year,
  parse_rfc2822_ms,
};

let days = days_from_civil(2024, 2, 29);
assert_eq!(civil_from_days(days), (2024, 2, 29));
assert!(is_leap_year(2000) && !is_leap_year(1900));
assert_eq!(days_in_month(2024, 2), 29);

let ms = (days as u64) * 86_400_000;
let mut buf = String::new();
format_rfc2822_utc(ms, &mut buf).ok();
assert_eq!(parse_rfc2822_ms(&buf), Some(ms));
```
