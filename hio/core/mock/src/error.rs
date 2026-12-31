//! Shared constructor for the fixed error values of the mock backend.

use std::io;

use hio_trait::IoError;

/// Builds one fixed error value from a kind and a static message.
///
/// Every module routes its error construction through this single constructor,
/// so the `IoError` conversion stays identical everywhere. [`IoError`] carries
/// only the kind and an OS code, so the text stays compile-time documentation
/// for the caller and the conversion performs no allocation.
#[inline]
pub(crate) fn err(kind: io::ErrorKind, _msg: &'static str) -> IoError {
  IoError::from(kind)
}
