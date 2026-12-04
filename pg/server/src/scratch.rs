//! Reusable per-session buffers for the extended query wire path.
//!
//! Decoding a `Parse` or `Bind` frame borrows the inbound buffer, so the only
//! per-message heap work left is converting the borrowed values into the slice
//! shape the executor accepts. Every vector here keeps its allocation for the
//! life of the session; parameter payloads are recycled through a free list, so
//! a steady pipeline performs no heap work once the buffers reached their
//! working set.

use anydb_base::Oid;
use anydb_pg_proto::FormatCode;

/// Buffers reused by `Parse`, `Bind` and `Describe` dispatch.
#[derive(Debug, Default)]
pub(crate) struct WireScratch {
  /// Parameter OIDs of the last `Parse`, as raw wire values.
  param_oid_li: Vec<u32>,
  /// Parameter formats of the last `Bind`.
  param_format_li: Vec<i16>,
  /// Result formats of the last `Bind`.
  result_format_li: Vec<i16>,
  /// Parameter value slots of the last `Bind`; stale slots keep their buffer.
  param_val_li: Vec<Option<Vec<u8>>>,
  /// Number of live entries at the front of `param_val_li`.
  param_val_live: usize,
  /// Recycled value buffers serving a later non-NULL parameter.
  free_val_li: Vec<Vec<u8>>,
  /// Result OIDs of the last `Describe`.
  oid_li: Vec<Oid>,
}

impl WireScratch {
  /// Creates an empty buffer set.
  #[must_use]
  pub(crate) fn new() -> Self {
    Self::default()
  }

  /// Refills the raw parameter OIDs of a `Parse` message.
  pub(crate) fn load_param_oid(&mut self, src: &[Oid]) {
    self.param_oid_li.clear();
    self.param_oid_li.extend(src.iter().map(|oid| oid.get()));
  }

  /// Raw parameter OIDs of the last `Parse`.
  #[inline]
  pub(crate) fn param_oid(&self) -> &[u32] {
    &self.param_oid_li
  }

  /// Refills both format lists of a `Bind` message.
  pub(crate) fn load_format(&mut self, param: &[FormatCode], result: &[FormatCode]) {
    self.param_format_li.clear();
    self
      .param_format_li
      .extend(param.iter().map(|code| code.as_i16()));
    self.result_format_li.clear();
    self
      .result_format_li
      .extend(result.iter().map(|code| code.as_i16()));
  }

  /// Parameter formats of the last `Bind`.
  #[inline]
  pub(crate) fn param_format(&self) -> &[i16] {
    &self.param_format_li
  }

  /// Result formats of the last `Bind`.
  #[inline]
  pub(crate) fn result_format(&self) -> &[i16] {
    &self.result_format_li
  }

  /// Refills the parameter value slots of a `Bind` message.
  ///
  /// A slot that held a value keeps its buffer; a slot that becomes SQL NULL
  /// hands its buffer to the free list for the next non-NULL parameter.
  pub(crate) fn load_value(&mut self, src: &[Option<&[u8]>]) {
    for (idx, raw) in src.iter().enumerate() {
      if idx == self.param_val_li.len() {
        self.param_val_li.push(None);
      }
      match raw {
        Some(bytes) => {
          let mut buf = match self.param_val_li[idx].take() {
            Some(buf) => buf,
            None => self.free_val_li.pop().unwrap_or_default(),
          };
          buf.clear();
          buf.extend_from_slice(bytes);
          self.param_val_li[idx] = Some(buf);
        }
        None => {
          if let Some(buf) = self.param_val_li[idx].take() {
            self.free_val_li.push(buf);
          }
        }
      }
    }
    self.param_val_live = src.len();
  }

  /// Parameter values of the last `Bind`.
  #[inline]
  pub(crate) fn param_value(&self) -> &[Option<Vec<u8>>] {
    &self.param_val_li[..self.param_val_live]
  }

  /// Refills the result OIDs returned by a `Describe`.
  pub(crate) fn load_oid(&mut self, src: &[u32]) {
    self.oid_li.clear();
    self.oid_li.extend(src.iter().map(|raw| Oid::new(*raw)));
  }

  /// Result OIDs of the last `Describe`.
  #[inline]
  pub(crate) fn oid(&self) -> &[Oid] {
    &self.oid_li
  }
}
