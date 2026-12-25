//! Streaming `ObjStreamStore` implementation for [`DiskObjStore`].

use core::future::Future;

use anydb_spi_obj::{
  ChecksumHasher, MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, StreamGetReq, StreamPutInit, VolStore,
};

use crate::{
  catalog::{CATALOG_DIR, CATALOG_LOCK_FILE},
  cfg::acquire_lock_file,
  store::{DiskObjStore, map_io},
};

impl<V: VolStore> DiskObjStore<V> {
  async fn check_stream_put_cond(&self, key: &ObjKey, cond: &PutCond) -> ObjResult<()> {
    let _cat_gate = self.catalog_gate.lock().await;
    let lock_path = self.cfg.root.join(CATALOG_DIR).join(CATALOG_LOCK_FILE);
    let _guard = acquire_lock_file(&lock_path, map_io).await?;
    self.refresh_catalog_locked().await?;
    let _ = self.check_put_cond_locked(key, cond).await?;
    Ok(())
  }
}

impl<V: VolStore> ObjStreamStore for DiskObjStore<V> {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    Box::pin(async move {
      init.validate()?;
      self.check_stream_put_cond(&init.key, &init.cond).await?;
      let mut buf = Vec::new();
      let mut hasher = ChecksumHasher::new(init.checksum_alg);
      while let Some(chunk) = next_chunk().await? {
        if chunk.len() > init.chunk_byte {
          return Err(ObjErr::InvalidArg(
            format!(
              "chunk length {} exceeds chunk_byte {}",
              chunk.len(),
              init.chunk_byte
            )
            .into(),
          ));
        }
        let next_total = buf.len().saturating_add(chunk.len());
        if next_total > MAX_SMALL_OBJ_BYTE {
          return Err(ObjErr::PayloadTooLarge {
            limit: MAX_SMALL_OBJ_BYTE,
            actual: next_total,
          });
        }
        hasher.update(&chunk);
        buf.extend_from_slice(&chunk);
      }
      let digest = hasher.finalize();
      self.put_inner(&init.key, &buf, init.cond, digest).await
    })
    .await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, mut on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    Box::pin(async move {
      req.validate()?;
      let bytes = match req.range {
        Some(range) => self.range_read(&req.key, range).await?,
        None => self.get(&req.key).await?.data,
      };
      let mut total = 0_u64;
      for chunk in bytes.chunks(req.chunk_byte) {
        total = total.saturating_add(chunk.len() as u64);
        on_chunk(chunk.to_vec()).await?;
      }
      Ok(total)
    })
    .await
  }
}
