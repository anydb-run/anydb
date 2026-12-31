use hio_http_base::range::{
  RangeError, format_content_range, format_unsatisfied_content_range, parse_byte_range,
  parse_copy_source_range,
};

#[test]
fn parse_byte_range_covers_closed_suffix_and_open_bounds() {
  assert_eq!(parse_byte_range("bytes=0-9", 100), Ok((0, 9)));
  assert_eq!(parse_byte_range(" bytes=10- ", 100), Ok((10, 99)));
  assert_eq!(parse_byte_range("bytes=10-999", 100), Ok((10, 99)));
  assert_eq!(parse_byte_range("bytes=-20", 100), Ok((80, 99)));
  assert_eq!(parse_byte_range("bytes=-200", 100), Ok((0, 99)));
}

#[test]
fn parse_byte_range_rejects_invalid_headers() {
  assert_eq!(
    parse_byte_range("items=0-1", 10),
    Err(RangeError::UnsupportedUnit)
  );
  assert_eq!(
    parse_byte_range("bytes=0-1,4-5", 10),
    Err(RangeError::MultiRange)
  );
  assert_eq!(parse_byte_range("bytes=1", 10), Err(RangeError::Malformed));
  assert_eq!(
    parse_byte_range("bytes=0-0", 0),
    Err(RangeError::EmptyObject)
  );
  assert_eq!(
    parse_byte_range("bytes=-x", 10),
    Err(RangeError::InvalidSuffix)
  );
  assert_eq!(
    parse_byte_range("bytes=-0", 10),
    Err(RangeError::ZeroSuffix)
  );
  assert_eq!(
    parse_byte_range("bytes=x-1", 10),
    Err(RangeError::InvalidStart)
  );
  assert_eq!(
    parse_byte_range("bytes=10-", 10),
    Err(RangeError::StartOutOfBounds)
  );
  assert_eq!(
    parse_byte_range("bytes=1-x", 10),
    Err(RangeError::InvalidEnd)
  );
  assert_eq!(
    parse_byte_range("bytes=8-3", 10),
    Err(RangeError::EndBeforeStart)
  );
}

#[test]
fn parse_copy_source_range_requires_closed_in_bounds_interval() {
  assert_eq!(parse_copy_source_range("bytes=2-5", 10), Ok((2, 5)));
  assert_eq!(
    parse_copy_source_range("items=2-5", 10),
    Err(RangeError::UnsupportedUnit)
  );
  assert_eq!(
    parse_copy_source_range("bytes=2", 10),
    Err(RangeError::Malformed)
  );
  assert_eq!(
    parse_copy_source_range("bytes=-5", 10),
    Err(RangeError::InvalidStart)
  );
  assert_eq!(
    parse_copy_source_range("bytes=2-", 10),
    Err(RangeError::InvalidEnd)
  );
  assert_eq!(
    parse_copy_source_range("bytes=5-2", 10),
    Err(RangeError::EndBeforeStart)
  );
  assert_eq!(
    parse_copy_source_range("bytes=2-10", 10),
    Err(RangeError::EndOutOfBounds)
  );
}

#[test]
fn format_content_range_matches_rfc9110_wire_text() {
  let mut out = String::new();
  assert!(format_content_range(100, 199, 65536, &mut out).is_ok());
  assert_eq!(out, "bytes 100-199/65536");

  let mut unsatisfied = String::new();
  assert!(format_unsatisfied_content_range(0, &mut unsatisfied).is_ok());
  assert_eq!(unsatisfied, "bytes */0");
}
