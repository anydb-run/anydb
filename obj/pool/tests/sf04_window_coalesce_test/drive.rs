use std::{cell::RefCell, rc::Rc};

use anydb_mock_obj::MemVolStore;
use anydb_spi_obj::{UnsupportedPinned, VolKind, VolResult, VolStore};

pub(super) const VOL_ALIGN: u64 = 4096;

#[derive(Clone)]
pub(super) struct CountVol {
  inner: MemVolStore,
  pub(super) read_spans: Rc<RefCell<Vec<(u64, usize)>>>,
}

impl CountVol {
  pub(super) fn new(inner: MemVolStore) -> Self {
    Self {
      inner,
      read_spans: Rc::new(RefCell::new(Vec::new())),
    }
  }

  pub(super) fn reset(&self) {
    self.read_spans.borrow_mut().clear();
  }

  /// Flips one bit in the volume page holding `abs_off` without disturbing counters.
  pub(super) async fn flip_bit(&self, abs_off: u64) {
    let page_start = abs_off / VOL_ALIGN * VOL_ALIGN;
    let mut page = vec![0_u8; VOL_ALIGN as usize];
    let got = self.inner.read_at(page_start, &mut page).await.unwrap();
    assert_eq!(got, page.len());
    page[(abs_off - page_start) as usize] ^= 0x01;
    let wrote = self.inner.write_at(page_start, &page).await.unwrap();
    assert_eq!(wrote, page.len());
    self.inner.flush().await.unwrap();
  }
}

impl VolStore for CountVol {
  type PinnedFile = UnsupportedPinned;

  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    let got = self.inner.read_at(offset, buf).await?;
    self.read_spans.borrow_mut().push((offset, got));
    Ok(got)
  }

  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    self.inner.write_at(offset, data).await
  }

  async fn flush(&self) -> VolResult<()> {
    self.inner.flush().await
  }

  async fn discard(&self, offset: u64, len: u64) -> VolResult<()> {
    self.inner.discard(offset, len).await
  }

  fn capacity_byte(&self) -> u64 {
    self.inner.capacity_byte()
  }

  async fn refresh_capacity(&self) -> VolResult<u64> {
    self.inner.refresh_capacity().await
  }

  fn align_byte(&self) -> u32 {
    self.inner.align_byte()
  }

  fn vol_kind(&self) -> VolKind {
    self.inner.vol_kind()
  }
}
