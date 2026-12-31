// Lazy range-read session for one point lookup.

use core::cell::OnceCell;

use anydb_spi_obj::{ObjKey, ObjReadSession, ObjResult, ObjStore, RangeSpec};
use hio_sync::Mutex;

/// Lazily opens and caches one [`ObjReadSession`] across all range reads of a point lookup.
pub(crate) struct SstReadSession<'a, O> {
  obj: &'a O,
  obj_key: &'a ObjKey,
  session: OnceCell<ObjReadSession>,
  opening: Mutex<()>,
}

impl<'a, O: ObjStore> SstReadSession<'a, O> {
  /// Creates a lazy read session wrapper bound to `obj` and `obj_key`.
  #[inline]
  pub(crate) const fn new(obj: &'a O, obj_key: &'a ObjKey) -> Self {
    Self {
      obj,
      obj_key,
      session: OnceCell::new(),
      opening: Mutex::new(()),
    }
  }

  /// Performs `range_read` reusing a cached [`ObjReadSession`] opened on the first miss.
  pub(crate) async fn range_read(&self, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let session = match self.session.get() {
      Some(session) => session,
      None => self.open().await?,
    };
    self.obj.range_read_with_session(session, range).await
  }

  async fn open(&self) -> ObjResult<&ObjReadSession> {
    // Serialize only the cold path. A failed or cancelled open leaves the cell empty.
    let _guard = self.opening.lock().await;
    if let Some(session) = self.session.get() {
      return Ok(session);
    }
    let session = self.obj.open_read_session(self.obj_key).await?;
    Ok(self.session.get_or_init(|| session))
  }
}
