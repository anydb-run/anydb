//! Static adapter from a store's pinned direct-transfer duplicate to an HTTP file body.

use std::fs::File;

use anydb_spi_obj::{ObjStreamStore, PinnedSource};

/// Duplicate type produced by the store's pinned direct-transfer source.
pub type DirectFileDuplicate<O> = <<O as ObjStreamStore>::PinnedFile as PinnedSource>::Duplicate;

/// Adapter converting a duplicated pinned source into a response file body.
pub trait DirectFileBody {
  /// Returns the file body handle, or `None` to fall back to streaming.
  fn into_direct_file(self) -> Option<File>;
}

impl DirectFileBody for () {
  #[inline]
  fn into_direct_file(self) -> Option<File> {
    None
  }
}

impl DirectFileBody for File {
  #[inline]
  fn into_direct_file(self) -> Option<File> {
    Some(self)
  }
}
