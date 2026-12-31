//! Helper for the best-effort `FS_NOCOW_FL` hint delegated to `hio_fs`.

use crate::HioFile as File;

/// Sets `FS_NOCOW_FL` on a newly created empty file when supported.
pub(crate) fn try_set_nocow(file: &File) {
  #[cfg(unix)]
  {
    use std::os::fd::AsRawFd;

    use hio_fs::try_set_nocow_fd;
    let _ = try_set_nocow_fd(file.as_raw_fd());
  }
  #[cfg(not(unix))]
  {
    let _ = file;
  }
}
