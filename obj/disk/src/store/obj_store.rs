//! Read-only and mutating `ObjStore` trait surface for `DiskObjStore`.

use anydb_spi_obj::{
  Checksum, DeleteCond, ListPage, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjData, ObjErr, ObjKey,
  ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec, ReadPage, ReadPageReq, VolStore,
};
use anydb_spi_type::Epoch;

use crate::{cfg::SyncPolicy, seg_io::read_frame_header_at, store::DiskObjStore};

impl<V: VolStore> ObjStore for DiskObjStore<V> {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if data.len() > MAX_SMALL_OBJ_BYTE {
      return Err(ObjErr::PayloadTooLarge {
        limit: MAX_SMALL_OBJ_BYTE,
        actual: data.len(),
      });
    }
    let checksum = Checksum::compute(self.cfg.checksum_alg, data);
    if self.cfg.sync_policy == SyncPolicy::Buffered {
      Box::pin(self.put_inner(key, data, cond, checksum)).await
    } else {
      Box::pin(self.put_sync_group(key, data, cond, checksum)).await
    }
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    Box::pin(async {
      let (entry, pin) = self
        .catalog_entry_pinned(key)
        .await?
        .ok_or(ObjErr::NotFound)?;
      let data = self.read_entry_slice(key, &entry, None, &pin).await?;
      Ok(ObjData {
        meta: entry.into_meta(key.clone()),
        data,
      })
    })
    .await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    Box::pin(async {
      let (entry, pin) = self
        .catalog_entry_pinned(key)
        .await?
        .ok_or(ObjErr::NotFound)?;
      let (start, end) = range.resolve(entry.size_byte)?;
      let start_usize = usize::try_from(start).map_err(|_| ObjErr::InvalidRange)?;
      let end_usize = usize::try_from(end).map_err(|_| ObjErr::InvalidRange)?;
      self
        .read_entry_slice(key, &entry, Some((start_usize, end_usize)), &pin)
        .await
    })
    .await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    Box::pin(async {
      let (entry, _pin) = self
        .catalog_entry_pinned(key)
        .await?
        .ok_or(ObjErr::NotFound)?;
      let seg_id = entry.vol_id - 1;
      let seg_bytes = self.vol_meta.borrow().seg_bytes;
      let hdr = read_frame_header_at(&self.vol, seg_id, seg_bytes, entry.offset).await?;
      let hdr_codec = hdr.codec_kind().map_err(|_| ObjErr::Corrupt {
        expected: u32::from(entry.codec.tag()),
        actual: u32::from(hdr.codec),
      })?;
      if hdr_codec != entry.codec
        || u64::from(hdr.raw_len.get()) != entry.size_byte
        || hdr.stored_len.get() != entry.stored_len
        || hdr.key_len.get() != entry.key_len
      {
        return Err(ObjErr::Corrupt {
          expected: entry.size_byte as u32,
          actual: hdr.raw_len.get(),
        });
      }
      Ok(entry.into_meta(key.clone()))
    })
    .await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    if self.cfg.sync_policy == SyncPolicy::Buffered {
      Box::pin(self.delete_inner(key, cond)).await
    } else {
      Box::pin(self.delete_sync_group(key, cond)).await
    }
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    Box::pin(self.read_catalog_page(req)).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    let (page, _) = Box::pin(self.list_page_with_stats(req)).await?;
    Ok(page)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    if self.cfg.sync_policy == SyncPolicy::Buffered {
      Box::pin(async {
        let _guard = self.acquire_write_lock_and_refresh().await?;
        self.fence_epoch_locked(scope, epoch).await
      })
      .await
    } else {
      Box::pin(self.fence_sync_group(scope, epoch)).await
    }
  }
}
