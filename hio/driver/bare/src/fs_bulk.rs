//! Bulk directory enumeration and volume capabilities over a board hook.
//!
//! The board walks its read-only FAT32, GPT or NVMe layer directly, so a scan
//! needs no block descriptor and no result buffer: the hook appends fully
//! formed [`BulkDirEntry`] values into a driver-owned vector. A board that
//! mounted no volume hook reports [`BareError::Unsupported`].

use alloc::vec::Vec;

use hio_trait::{BulkDirEntry, FsBulkDirDriver, IoResult, PathView, VolumeInfo};

use crate::{driver::BareDriver, error::BareError};

impl FsBulkDirDriver for BareDriver {
  async fn fs_read_dir_bulk(&self, path: PathView<'_>) -> IoResult<Vec<BulkDirEntry>> {
    let Some(hook) = self.ext_hook().blk_vol else {
      return Err(BareError::Unsupported.into());
    };
    let mut out_li = Vec::new();
    hook.read_dir_bulk(path.as_bytes(), &mut out_li)?;
    Ok(out_li)
  }

  async fn fs_volume_info(&self, path: PathView<'_>) -> IoResult<VolumeInfo> {
    let Some(hook) = self.ext_hook().blk_vol else {
      return Err(BareError::Unsupported.into());
    };
    hook.volume_info(path.as_bytes())
  }
}
