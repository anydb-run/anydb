//! Codec error size and cross-crate error mapping.

use core::mem::size_of;

use anydb_base::Error as BaseError;
use anydb_tuple::Error;

const _: () = assert!(size_of::<Error>() <= 32);

#[test]
fn temporal_maps_to_invalid_parameter() {
  assert!(matches!(
    BaseError::from(Error::Temporal("day")),
    BaseError::InvalidParameter(_)
  ));
}
