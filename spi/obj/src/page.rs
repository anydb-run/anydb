//! Bounded catalog scans and version-bound payload batches.

use crate::{ListCursor, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjData, ObjErr, ObjKey, ObjResult};

const MAX_KEY_BYTE: usize = 256 * 1024;

/// A catalog page scans one ordered prefix or reads one batch of immutable payload keys.
#[derive(Debug, Clone, Copy)]
pub enum ReadPageReq<'a> {
  /// Same exclusive cursor as `list_page`. A full byte budget may end a page early.
  Scan(&'a ListPageReq),
  /// Returns all present keys in request order. Missing keys are omitted. Never paginated.
  KeyList(&'a [ObjKey]),
}

impl ReadPageReq<'_> {
  /// Bound both catalog work and response framing.
  pub const MAX_ITEM: usize = 256;

  /// Returns the bounded scan limit or validates the entire key batch.
  pub fn limit(self) -> ObjResult<usize> {
    match self {
      Self::Scan(req) => {
        if req.prefix.len() > MAX_KEY_BYTE
          || req
            .start_after
            .as_ref()
            .is_some_and(|c| c.as_str().len() > MAX_KEY_BYTE)
        {
          return Err(ObjErr::InvalidArg("catalog scan key too long".into()));
        }
        Ok(req.limit.min(Self::MAX_ITEM))
      }
      Self::KeyList(keys) if keys.len() <= Self::MAX_ITEM => {
        let mut bytes = 0usize;
        for key in keys {
          bytes = bytes.saturating_add(key.as_str().len());
          if bytes > MAX_KEY_BYTE {
            return Err(ObjErr::PayloadTooLarge {
              limit: MAX_KEY_BYTE,
              actual: bytes,
            });
          }
        }
        Ok(keys.len())
      }
      Self::KeyList(_) => Err(ObjErr::InvalidArg("too many batch keys".into())),
    }
  }
}

/// One catalog pass with each object's payload and metadata from the same generation.
#[derive(Debug, Default)]
pub struct ReadPage {
  /// Ordered rows. Key batches skip only absent keys.
  pub item_li: Vec<ObjData>,
  /// Set only for a truncated scan. The next request starts strictly after this key.
  pub next_cursor: Option<ListCursor>,
}

/// Byte budget shared by physical scans and replicated catalog assembly.
#[derive(Debug, Default)]
pub struct PageBudget {
  data_byte: usize,
  key_byte: usize,
}

impl PageBudget {
  /// Charges a row before loading it. A single oversized row is an error, never an empty page.
  pub fn reserve(&mut self, key: &ObjKey, size: u64) -> ObjResult<bool> {
    let len = usize::try_from(size).unwrap_or(usize::MAX);
    if key.as_str().len() > MAX_KEY_BYTE {
      return Err(ObjErr::PayloadTooLarge {
        limit: MAX_KEY_BYTE,
        actual: key.as_str().len(),
      });
    }
    if len > MAX_SMALL_OBJ_BYTE {
      return Err(ObjErr::PayloadTooLarge {
        limit: MAX_SMALL_OBJ_BYTE,
        actual: len,
      });
    }
    if self.data_byte + len > MAX_SMALL_OBJ_BYTE
      || self.key_byte + key.as_str().len() > MAX_KEY_BYTE
    {
      return Ok(false);
    }
    self.data_byte += len;
    self.key_byte += key.as_str().len();
    Ok(true)
  }
}
