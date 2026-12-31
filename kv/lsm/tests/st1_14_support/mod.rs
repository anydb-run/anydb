//! Shared streaming upload helper for `ST1_14` integration tests.

use core::cell::Cell;

use anydb_spi_obj::{ObjKey, ObjMeta, ObjResult, ObjStreamStore, PutCond, StreamPutInit};

/// Uploads an arbitrary-size object in bounded chunks so large SSTs respect the unary cap.
pub async fn put_bytes_stream<O: ObjStreamStore>(
  obj: &O,
  key: ObjKey,
  cond: PutCond,
  bytes: &[u8],
) -> ObjResult<ObjMeta> {
  let init = StreamPutInit::new(key, cond);
  let chunk_byte = init.chunk_byte;
  let off = Cell::new(0_usize);
  obj
    .put_stream(init, || {
      let start = off.get();
      let end = start.saturating_add(chunk_byte).min(bytes.len());
      let chunk = (start < bytes.len()).then(|| {
        off.set(end);
        bytes[start..end].to_vec()
      });
      async move { Ok(chunk) }
    })
    .await
}
