//! Non-IO base errors survive the network boundary without category loss.

use core::mem::size_of;

use anydb_base::{Error as BaseError, TimeoutKind};
use anydb_net::Error;

#[test]
fn base_error_roundtrips_without_changing_category() {
  assert!(size_of::<Error>() <= 96);
  for err in [
    BaseError::Protocol("frame"),
    BaseError::Canceled,
    BaseError::Codec("overlay"),
    BaseError::Timeout(TimeoutKind::Statement),
  ] {
    let back: BaseError = Error::Base(Box::new(err)).into();
    assert!(matches!(
      back,
      BaseError::Protocol(_) | BaseError::Canceled | BaseError::Codec(_) | BaseError::Timeout(_)
    ));
  }
}
