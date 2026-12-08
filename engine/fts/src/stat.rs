//! Compact BM25 document statistics derived from one stored `tsvector`.
//!
//! A scorer needs the document length and one term frequency per lexeme, not
//! the full position lists. The row keeps only those counters, so a ranking
//! pass reads a few dozen bytes instead of the whole vector.

use core::str::from_utf8;

use anydb_fts_core::TsVector;

use crate::error::{Error, Result};

/// Document length and term frequencies of one indexed document.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DocStat {
  /// Total number of indexed positions.
  pub doc_len: u32,
  /// Lexeme to its position count, in vector order.
  pub term_li: Vec<(String, u32)>,
}

impl DocStat {
  /// Derives the statistics of one tokenized vector.
  pub fn from_vector(vector: &TsVector) -> Self {
    let mut term_li: Vec<(String, u32)> = Vec::with_capacity(vector.lexeme_li().len());
    let mut doc_len = 0_u32;
    for lexeme in vector.lexeme_li() {
      // A lexeme without positions still contributes one token to the
      // document length, and its frequency must use the same count.
      let freq = u32::try_from(lexeme.position_cnt())
        .unwrap_or(u32::MAX)
        .max(1);
      doc_len = doc_len.saturating_add(freq);
      // Lexemes are sorted by text, so only the previous entry can repeat.
      match term_li.last_mut() {
        Some((text, slot)) if text.as_str() == lexeme.text() => {
          *slot = slot.saturating_add(freq);
        }
        _ => term_li.push((lexeme.text().to_owned(), freq)),
      }
    }
    Self { doc_len, term_li }
  }

  /// Frequency of one lexeme, or zero when the document does not contain it.
  pub fn term_freq(&self, term: &str) -> u32 {
    self
      .term_li
      .binary_search_by(|(text, _)| text.as_str().cmp(term))
      .ok()
      .and_then(|index| self.term_li.get(index))
      .map_or(0, |(_, freq)| *freq)
  }

  /// Encodes the row as `u32_le(doc_len) | u32_le(pair_cnt) | pairs`.
  pub fn encode(&self) -> Result<Vec<u8>> {
    let pair_cnt =
      u32::try_from(self.term_li.len()).map_err(|_| Error::CorruptRow("term count"))?;
    let mut out = Vec::with_capacity(8 + self.term_li.len().saturating_mul(8));
    out.extend_from_slice(&self.doc_len.to_le_bytes());
    out.extend_from_slice(&pair_cnt.to_le_bytes());
    for (text, freq) in &self.term_li {
      let len = u16::try_from(text.len()).map_err(|_| Error::CorruptRow("term length"))?;
      out.extend_from_slice(&len.to_le_bytes());
      out.extend_from_slice(text.as_bytes());
      out.extend_from_slice(&freq.to_le_bytes());
    }
    Ok(out)
  }

  /// Decodes one encoded row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let doc_len = read_u32(raw.get(..4)).ok_or(Error::CorruptRow("doc stat length"))?;
    let pair_cnt = read_u32(raw.get(4..8)).ok_or(Error::CorruptRow("doc stat term count"))?;
    let mut rest = raw.get(8..).ok_or(Error::CorruptRow("doc stat body"))?;
    let capacity = usize::try_from(pair_cnt).unwrap_or(0).min(rest.len() / 6);
    let mut term_li = Vec::with_capacity(capacity);
    for _ in 0..pair_cnt {
      let len_raw = rest
        .get(..2)
        .and_then(|slice| <[u8; 2]>::try_from(slice).ok())
        .ok_or(Error::CorruptRow("doc stat term length"))?;
      let len = usize::from(u16::from_le_bytes(len_raw));
      let text_raw = rest
        .get(2..2 + len)
        .ok_or(Error::CorruptRow("doc stat term"))?;
      let text = from_utf8(text_raw).map_err(|_| Error::CorruptRow("doc stat term"))?;
      let freq_raw = rest
        .get(2 + len..6 + len)
        .and_then(|slice| <[u8; 4]>::try_from(slice).ok())
        .ok_or(Error::CorruptRow("doc stat frequency"))?;
      term_li.push((text.to_owned(), u32::from_le_bytes(freq_raw)));
      rest = rest
        .get(6 + len..)
        .ok_or(Error::CorruptRow("doc stat trailing bytes"))?;
    }
    if !rest.is_empty() {
      return Err(Error::CorruptRow("doc stat trailing bytes"));
    }
    Ok(Self { doc_len, term_li })
  }
}

/// Reads one little-endian `u32`.
fn read_u32(raw: Option<&[u8]>) -> Option<u32> {
  raw
    .and_then(|slice| <[u8; 4]>::try_from(slice).ok())
    .map(u32::from_le_bytes)
}
