//! UTF-16 encoding of a Windows path.
//!
//! The file layer, the child-process spawner and the directory watches all hand
//! paths to the kernel as UTF-16, so the encoder lives here instead of in one of
//! them. `lib.rs` enables this module when any of those layers is selected.

#[cfg(any(feature = "fs", feature = "watch"))]
use core::mem::size_of;
use core::ops::Deref;

#[cfg(any(feature = "fs", feature = "watch"))]
use hio_trait::PathOwned;
use hio_trait::{IoError, IoResult, PathView, wtf8_decode_at};

/// Message returned for a path carrying an interior NUL unit.
const TXT_PATH_NUL: &str = "path contains an interior NUL unit";

/// UTF-16 units a path keeps on the stack before it moves to the heap.
///
/// `MAX_PATH` is 260 units including the terminator, so every ordinary file
/// name of at most 259 units stays inline and a kernel call of it allocates
/// nothing for the encoded name.
const WIDE_INLINE_LEN: usize = 260;

/// NUL-terminated UTF-16 form of one path.
///
/// The conversion runs before any future is built, so the path lifetime never
/// reaches the returned value. A name that fits [`WIDE_INLINE_LEN`] units stays
/// inline, because the value travels into an offload job or a kernel call as one
/// argument and a heap buffer would cost an allocation per call for no benefit.
pub(crate) struct WidePath {
  /// Inline storage of a name that fits, terminated by one NUL unit.
  inline: [u16; WIDE_INLINE_LEN],
  /// Length of the path in units, terminator included.
  len: usize,
  /// Heap storage of a name too long for `inline`.
  owned: Option<Box<[u16]>>,
}

impl WidePath {
  /// Encodes platform path bytes with their terminating NUL unit.
  ///
  /// Windows stores an `OsStr` as WTF-8, the exact form a [`PathView`] borrows,
  /// so the bytes decode in place and no owned standard path is built.
  pub(crate) fn from_encoded(src: &[u8]) -> IoResult<Self> {
    let mut this = Self {
      inline: [0; WIDE_INLINE_LEN],
      len: 0,
      owned: None,
    };
    let mut i = 0;
    while i < src.len() {
      let (head, tail) = wtf8_decode_at(src, &mut i);
      if head == 0 {
        return Err(IoError::invalid_input(TXT_PATH_NUL));
      }
      // The last slot is reserved for the terminator, so a name that fills the
      // whole buffer takes the owned form as well.
      let need = 1 + usize::from(tail.is_some());
      if this.len + need + 1 > WIDE_INLINE_LEN {
        // Continue from the current byte offset instead of decoding the already
        // accepted prefix again.
        let mut wide = Vec::with_capacity(src.len());
        wide.extend_from_slice(&this.inline[..this.len]);
        wide.push(head);
        if let Some(unit) = tail {
          wide.push(unit);
        }
        while i < src.len() {
          let (head, tail) = wtf8_decode_at(src, &mut i);
          if head == 0 {
            return Err(IoError::invalid_input(TXT_PATH_NUL));
          }
          wide.push(head);
          if let Some(unit) = tail {
            wide.push(unit);
          }
        }
        wide.push(0);
        let len = wide.len();
        return Ok(Self {
          inline: [0; WIDE_INLINE_LEN],
          len,
          owned: Some(wide.into_boxed_slice()),
        });
      }
      this.inline[this.len] = head;
      this.len += 1;
      if let Some(unit) = tail {
        this.inline[this.len] = unit;
        this.len += 1;
      }
    }
    this.inline[this.len] = 0;
    this.len += 1;
    Ok(this)
  }

  /// Units of the path without the terminating NUL.
  ///
  /// A caller that builds its own NUL-separated block appends the terminator
  /// itself instead of copying the encoded name into a second vector.
  #[cfg(feature = "proc")]
  #[inline]
  pub(crate) fn body(&self) -> &[u16] {
    let end = self.len - 1;
    match &self.owned {
      Some(wide) => &wide[..end],
      None => &self.inline[..end],
    }
  }
}

impl Deref for WidePath {
  type Target = [u16];

  #[inline]
  fn deref(&self) -> &[u16] {
    match &self.owned {
      Some(wide) => &wide[..self.len],
      None => &self.inline[..self.len],
    }
  }
}

/// Encodes a borrowed byte path without copying it into a `PathBuf`.
///
/// A [`PathView`] already holds the WTF-8 bytes Windows uses, so the encoding
/// stays on the stack for every name that fits [`WIDE_INLINE_LEN`].
pub(crate) fn path_view_to_wide(path: PathView<'_>) -> IoResult<WidePath> {
  WidePath::from_encoded(path.as_bytes())
}

/// Decodes the UTF-16LE units of `byte_li` into the owned path form.
///
/// Every pair of bytes is decoded from its little-endian form, so the result is
/// exact at any alignment; a trailing odd byte is dropped. The WTF-8 result is
/// built directly, so a name costs one allocation instead of an `OsString` plus
/// a copy into a second buffer.
#[cfg(any(feature = "fs", feature = "watch"))]
pub(crate) fn name_of_wide(byte_li: &[u8]) -> PathOwned {
  let mut out = Vec::with_capacity(byte_li.len());
  let units = byte_li
    .as_chunks::<{ size_of::<u16>() }>()
    .0
    .iter()
    .map(|pair| u16::from_le_bytes(*pair));
  push_wtf8(&mut out, units);
  PathOwned::new(out)
}

/// Appends the WTF-8 form of UTF-16 `unit_li` to `out`.
#[cfg(any(feature = "fs", feature = "watch"))]
fn push_wtf8(out: &mut Vec<u8>, unit_li: impl Iterator<Item = u16>) {
  let mut unit_li = unit_li.peekable();
  while let Some(unit) = unit_li.next() {
    let cp = match unit {
      0xD800..=0xDBFF => match unit_li.peek().copied() {
        Some(low) if (0xDC00..=0xDFFF).contains(&low) => {
          unit_li.next();
          0x10000 + ((unit as u32 - 0xD800) << 10) + (low as u32 - 0xDC00)
        }
        // An unpaired high surrogate is preserved as a three-byte sequence.
        _ => unit as u32,
      },
      _ => unit as u32,
    };
    if cp < 0x80 {
      out.push(cp as u8);
    } else if cp < 0x800 {
      out.push(0xC0 | (cp >> 6) as u8);
      out.push(0x80 | (cp & 0x3F) as u8);
    } else if cp < 0x10000 {
      out.push(0xE0 | (cp >> 12) as u8);
      out.push(0x80 | ((cp >> 6) & 0x3F) as u8);
      out.push(0x80 | (cp & 0x3F) as u8);
    } else {
      out.push(0xF0 | (cp >> 18) as u8);
      out.push(0x80 | ((cp >> 12) & 0x3F) as u8);
      out.push(0x80 | ((cp >> 6) & 0x3F) as u8);
      out.push(0x80 | (cp & 0x3F) as u8);
    }
  }
}
