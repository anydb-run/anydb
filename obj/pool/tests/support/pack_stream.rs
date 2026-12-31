//! Delegate the streaming part of a recording drive to its in-memory backend.

macro_rules! impl_pack_stream {
  ($drive:ty) => {
    impl anydb_spi_obj::ObjStreamStore for $drive {
      type PinnedFile = anydb_spi_obj::UnsupportedPinned;

      async fn put_stream<F, Fut>(
        &self,
        init: anydb_spi_obj::StreamPutInit,
        next_chunk: F,
      ) -> anydb_spi_obj::ObjResult<anydb_spi_obj::ObjMeta>
      where
        F: FnMut() -> Fut,
        Fut: Future<Output = anydb_spi_obj::ObjResult<Option<Vec<u8>>>>,
      {
        anydb_spi_obj::ObjStreamStore::put_stream(&self.inner, init, next_chunk).await
      }

      async fn get_stream<F, Fut>(
        &self,
        req: anydb_spi_obj::StreamGetReq,
        on_chunk: F,
      ) -> anydb_spi_obj::ObjResult<u64>
      where
        F: FnMut(Vec<u8>) -> Fut,
        Fut: Future<Output = anydb_spi_obj::ObjResult<()>>,
      {
        anydb_spi_obj::ObjStreamStore::get_stream(&self.inner, req, on_chunk).await
      }
    }
  };
}

pub(super) use impl_pack_stream;
