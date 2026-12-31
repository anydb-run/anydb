//! Single-pass bulk directory scan and volume capability simulation ([`FsBulkDirDriver`]).

use hio_trait::{BulkDirEntry, FsBulkDirDriver, IoResult, PathView, VolumeInfo};

use crate::driver::{MockDriver, OpData};

impl FsBulkDirDriver for MockDriver {
  async fn fs_read_dir_bulk(&self, path: PathView<'_>) -> IoResult<Vec<BulkDirEntry>> {
    self
      .future_plain(OpData::ReadDirBulk {
        path: path.to_path_buf(),
      })
      .await?
      .into_bulk_entry()
  }

  async fn fs_volume_info(&self, path: PathView<'_>) -> IoResult<VolumeInfo> {
    self
      .future_plain(OpData::VolumeInfo {
        path: path.to_path_buf(),
      })
      .await?
      .into_vol_info()
  }
}

impl MockDriver {
  /// Toggles whether simulated metadata reports non-`None` `birthtime_ns`.
  pub fn set_birth_time_supported(&self, supported: bool) {
    self
      .inner()
      .borrow_mut()
      .fs
      .set_birth_time_supported(supported);
  }

  /// Replaces volume capabilities returned by `fs_volume_info`.
  pub fn set_volume_info(&self, info: VolumeInfo) {
    self.inner().borrow_mut().fs.set_volume_info(info);
  }
}
