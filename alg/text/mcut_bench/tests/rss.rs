// Exercise the binary's private OS boundary without exporting it from the library.
include!("../src/alloc.rs");

#[cfg(unix)]
#[test]
fn check_rss_before_unit_conversion() -> io::Result<()> {
  assert_eq!(rss_kb(-1).unwrap_err().kind(), io::ErrorKind::InvalidData);
  assert_eq!(rss_kb(0)?, 0);
  #[cfg(target_vendor = "apple")]
  assert_eq!(rss_kb(2047)?, 1);
  #[cfg(not(target_vendor = "apple"))]
  assert_eq!(rss_kb(2047)?, 2047);
  Ok(())
}

#[cfg(unix)]
#[test]
fn preserve_getrusage_error() -> io::Result<()> {
  max_rss_kb()?;
  let err = read_rss(c_int::MAX).unwrap_err();
  assert_eq!(err.raw_os_error(), Some(libc::EINVAL));
  Ok(())
}

#[cfg(not(unix))]
#[test]
fn reject_unavailable_rss() {
  assert_eq!(max_rss_kb().unwrap_err().kind(), io::ErrorKind::Unsupported);
}
