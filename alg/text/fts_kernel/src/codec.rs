//! Binary codec and bounds-checked slice reader for [`TsVector`].

use core::str::from_utf8;

use anydb_alg_base::varint::{MAX_VARINT_LEN, decode_var_u64, push_var_u64};
use hipstr::LocalHipStr;
use smallvec::SmallVec;

use crate::{
  budget::{MAX_DEPTH_ERR, MAX_NODE_ERR, MAX_QUERY_DEPTH, MAX_QUERY_NODE},
  error::TsError,
  query::{TsQuery, WeightMask},
  vector::{
    POSITION_MAX, TsLexeme, TsVector, WEIGHT_A, WEIGHT_D, pack_pos_tag, unpack_pos,
    unpack_weight_from_tag, unpack_weight_tag,
  },
};

/// Largest length stored inline in a 4-bit header nibble.
const NIBBLE_MAX: u8 = 14;
/// Nibble value marking a length whose remainder follows as a varint.
const NIBBLE_ESCAPE: u8 = 15;
/// Mask extracting the lower 4-bit nibble of a header byte.
const NIBBLE_MASK: u8 = 0x0f;

/// Binary node opcodes for pre-order [`TsQuery`] serialization.
const QUERY_OP_LEXEME: u8 = 0x01;
const QUERY_OP_PREFIX: u8 = 0x02;
const QUERY_OP_WEIGHTED: u8 = 0x03;
const QUERY_OP_AND: u8 = 0x04;
const QUERY_OP_OR: u8 = 0x05;
const QUERY_OP_NOT: u8 = 0x06;
const QUERY_OP_PHRASE: u8 = 0x07;
const QUERY_OP_PHRASE_RANGE: u8 = 0x08;

/// Bounds-checked cursor over an immutable byte slice.
#[derive(Debug, Clone, Copy)]
struct SliceReader<'a> {
  data: &'a [u8],
  pos: usize,
}

impl<'a> SliceReader<'a> {
  /// Creates a reader positioned at the start of `data`.
  #[inline]
  const fn new(data: &'a [u8]) -> Self {
    Self { data, pos: 0 }
  }

  /// Bytes remaining after the current cursor position.
  #[inline]
  const fn remaining(&self) -> usize {
    self.data.len().saturating_sub(self.pos)
  }

  /// Reads the next `len` bytes, rejecting overflow or truncation.
  #[inline]
  fn take(&mut self, len: usize, err: &'static str) -> Result<&'a [u8], TsError> {
    let end = self.pos.checked_add(len).ok_or(TsError::Corrupt(err))?;
    let raw = self.data.get(self.pos..end).ok_or(TsError::Corrupt(err))?;
    self.pos = end;
    Ok(raw)
  }

  /// Reads one byte.
  #[inline]
  fn u8(&mut self, err: &'static str) -> Result<u8, TsError> {
    self
      .take(1, err)?
      .first()
      .copied()
      .ok_or(TsError::Corrupt(err))
  }

  /// Reads one canonical unsigned LEB128 varint.
  #[inline]
  fn var_u64(&mut self, err: &'static str) -> Result<u64, TsError> {
    let raw = self.data.get(self.pos..).ok_or(TsError::Corrupt(err))?;
    let (value, used) = decode_var_u64(raw).map_err(|_| TsError::Corrupt(err))?;
    self.pos = self.pos.checked_add(used).ok_or(TsError::Corrupt(err))?;
    Ok(value)
  }

  /// Reads one canonical unsigned LEB128 varint that must fit `usize`.
  #[inline]
  fn var_usize(&mut self, err: &'static str) -> Result<usize, TsError> {
    usize::try_from(self.var_u64(err)?).map_err(|_| TsError::Corrupt(err))
  }
}

/// Maps a length to its 4-bit header nibble, using [`NIBBLE_ESCAPE`] on overflow.
#[inline]
const fn length_nibble(len: usize) -> u8 {
  if len <= NIBBLE_MAX as usize {
    len as u8
  } else {
    NIBBLE_ESCAPE
  }
}

/// Converts an escaped nibble length to its varint payload `len - 15`.
#[inline]
fn escaped_len(len: usize) -> Result<u64, TsError> {
  let len = u64::try_from(len).map_err(|_| TsError::Overflow("lexeme length"))?;
  Ok(len.saturating_sub(u64::from(NIBBLE_ESCAPE)))
}

/// Reads a nibble-coded length, consuming a trailing varint when escaped.
#[inline]
fn read_nibble_len(
  reader: &mut SliceReader<'_>,
  nibble: u8,
  err: &'static str,
) -> Result<usize, TsError> {
  if nibble != NIBBLE_ESCAPE {
    return Ok(usize::from(nibble));
  }
  let tail = reader.var_usize(err)?;
  tail
    .checked_add(usize::from(NIBBLE_ESCAPE))
    .ok_or(TsError::Corrupt(err))
}

/// Encodes `vector` into its compact stored representation.
pub(crate) fn encode_vector(vector: &TsVector) -> Result<Vec<u8>, TsError> {
  let lexeme_li = vector.lexeme_li();
  let lexeme_cnt = u64::try_from(lexeme_li.len()).map_err(|_| TsError::Overflow("lexeme count"))?;
  let mut out = Vec::with_capacity(MAX_VARINT_LEN + lexeme_li.len() * 8);
  push_var_u64(&mut out, lexeme_cnt);
  let mut prev_bytes: &[u8] = &[];
  for lexeme in lexeme_li {
    let text = lexeme.text();
    if text.is_empty() {
      return Err(TsError::Corrupt("empty tsvector lexeme"));
    }
    let text_bytes = text.as_bytes();
    if prev_bytes >= text_bytes {
      return Err(TsError::Corrupt("unsorted tsvector lexeme"));
    }
    let shared_prefix_len = prev_bytes
      .iter()
      .zip(text_bytes)
      .take_while(|(left, right)| left == right)
      .count();
    let suffix_raw = &text_bytes[shared_prefix_len..];
    let shared_nibble = length_nibble(shared_prefix_len);
    let suffix_nibble = length_nibble(suffix_raw.len());
    out.push((shared_nibble << 4) | suffix_nibble);
    if shared_nibble == NIBBLE_ESCAPE {
      push_var_u64(&mut out, escaped_len(shared_prefix_len)?);
    }
    if suffix_nibble == NIBBLE_ESCAPE {
      push_var_u64(&mut out, escaped_len(suffix_raw.len())?);
    }
    out.extend_from_slice(suffix_raw);
    let pos_cnt =
      u64::try_from(lexeme.position_cnt()).map_err(|_| TsError::Overflow("position count"))?;
    push_var_u64(&mut out, pos_cnt);
    if pos_cnt == 0 {
      let weight = lexeme.weight();
      if !matches!(weight, WEIGHT_A..=WEIGHT_D) {
        return Err(TsError::Corrupt("invalid tsvector weight"));
      }
      out.push(weight);
    } else {
      let mut prev_pos = 0_u16;
      for &word in lexeme.pos_word_raw_li() {
        let position = unpack_pos(word);
        if position == 0 || position > POSITION_MAX || position <= prev_pos {
          return Err(TsError::Corrupt("tsvector position out of range"));
        }
        let delta = u64::from(position - prev_pos);
        let tag = u64::from(unpack_weight_tag(word));
        push_var_u64(&mut out, (delta << 2) | tag);
        prev_pos = position;
      }
    }
    prev_bytes = text_bytes;
  }
  Ok(out)
}

/// Decodes a [`TsVector`] from its compact stored representation.
pub(crate) fn decode_vector(raw: &[u8]) -> Result<TsVector, TsError> {
  if raw.is_empty() {
    return Err(TsError::Corrupt("empty tsvector"));
  }
  let mut reader = SliceReader::new(raw);
  let lexeme_cnt = reader.var_usize("tsvector count")?;
  let mut lexeme_li: Vec<TsLexeme> = Vec::with_capacity(lexeme_cnt.min(reader.remaining() / 4));
  let mut text_buf: Vec<u8> = Vec::new();
  for idx in 0..lexeme_cnt {
    let header = reader.u8("tsvector lexeme length")?;
    let shared_prefix_len = read_nibble_len(&mut reader, header >> 4, "tsvector shared prefix")?;
    let suffix_len = read_nibble_len(&mut reader, header & NIBBLE_MASK, "tsvector suffix length")?;
    if shared_prefix_len > text_buf.len() {
      return Err(TsError::Corrupt("tsvector shared prefix"));
    }
    if shared_prefix_len == 0 && suffix_len == 0 {
      return Err(TsError::Corrupt("empty tsvector lexeme"));
    }
    let suffix_raw = reader.take(suffix_len, "tsvector lexeme body")?;
    if idx != 0 && &text_buf[shared_prefix_len..] >= suffix_raw {
      return Err(TsError::Corrupt("unsorted tsvector lexeme"));
    }
    text_buf.truncate(shared_prefix_len);
    text_buf.extend_from_slice(suffix_raw);
    let text = from_utf8(&text_buf).map_err(|_| TsError::Corrupt("tsvector text"))?;
    let pos_cnt = reader.var_usize("tsvector position count")?;
    if pos_cnt > usize::from(POSITION_MAX) || pos_cnt > reader.remaining() {
      return Err(TsError::Corrupt("tsvector positions"));
    }
    let lexeme = if pos_cnt == 0 {
      let weight = reader.u8("tsvector weight")?;
      if !matches!(weight, WEIGHT_A..=WEIGHT_D) {
        return Err(TsError::Corrupt("invalid tsvector weight"));
      }
      TsLexeme::from_decoded(
        LocalHipStr::from(text),
        SmallVec::new(),
        weight,
        WeightMask::from_weight(weight),
      )
    } else {
      let mut pos_word_li: SmallVec<[u16; 8]> = SmallVec::with_capacity(pos_cnt);
      let mut prev_pos = 0_u16;
      let mut best_weight = WEIGHT_D;
      let mut weight_mask = WeightMask::NONE;
      for _ in 0..pos_cnt {
        let encoded = reader.var_u64("tsvector position")?;
        let delta = encoded >> 2;
        let tag = (encoded & 0b11) as u8;
        if delta == 0 {
          return Err(TsError::Corrupt("tsvector position out of range"));
        }
        let next = u64::from(prev_pos)
          .checked_add(delta)
          .ok_or(TsError::Corrupt("tsvector position out of range"))?;
        if next > u64::from(POSITION_MAX) {
          return Err(TsError::Corrupt("tsvector position out of range"));
        }
        let position = next as u16;
        let weight = unpack_weight_from_tag(tag);
        best_weight = best_weight.min(weight);
        weight_mask = weight_mask | WeightMask::from_weight(weight);
        pos_word_li.push(pack_pos_tag(position, tag));
        prev_pos = position;
      }
      TsLexeme::from_decoded(
        LocalHipStr::from(text),
        pos_word_li,
        best_weight,
        weight_mask,
      )
    };
    lexeme_li.push(lexeme);
  }
  if reader.remaining() != 0 {
    return Err(TsError::Corrupt("trailing tsvector bytes"));
  }
  Ok(TsVector::from_decoded(lexeme_li))
}

/// Explicit stack step for iterative pre-order [`TsQuery`] encoding.
enum QueryEncStep<'a> {
  Node(&'a TsQuery),
  Gap(u16),
}

/// Encodes `query` iteratively in compact pre-order binary form.
pub(crate) fn encode_query(query: &TsQuery) -> Vec<u8> {
  let mut out = Vec::with_capacity(64);
  let mut stack = vec![QueryEncStep::Node(query)];
  while let Some(step) = stack.pop() {
    let node = match step {
      QueryEncStep::Gap(gap) => {
        push_var_u64(&mut out, u64::from(gap));
        continue;
      }
      QueryEncStep::Node(node) => node,
    };
    match node {
      TsQuery::Lexeme(text) => {
        out.push(QUERY_OP_LEXEME);
        push_var_u64(&mut out, text.len() as u64);
        out.extend_from_slice(text.as_bytes());
      }
      TsQuery::Prefix(text) => {
        out.push(QUERY_OP_PREFIX);
        push_var_u64(&mut out, text.len() as u64);
        out.extend_from_slice(text.as_bytes());
      }
      TsQuery::Weighted { query, weight_mask } => {
        out.push(QUERY_OP_WEIGHTED);
        out.push(weight_mask.0 & WeightMask::ALL.0);
        stack.push(QueryEncStep::Node(query));
      }
      TsQuery::And(item_li) => {
        out.push(QUERY_OP_AND);
        push_var_u64(&mut out, item_li.len() as u64);
        for item in item_li.iter().rev() {
          stack.push(QueryEncStep::Node(item));
        }
      }
      TsQuery::Or(item_li) => {
        out.push(QUERY_OP_OR);
        push_var_u64(&mut out, item_li.len() as u64);
        for item in item_li.iter().rev() {
          stack.push(QueryEncStep::Node(item));
        }
      }
      TsQuery::Not(inner) => {
        out.push(QUERY_OP_NOT);
        stack.push(QueryEncStep::Node(inner));
      }
      TsQuery::Phrase(item_li) => {
        out.push(QUERY_OP_PHRASE);
        push_var_u64(&mut out, item_li.len() as u64);
        for (item, gap) in item_li.iter().rev() {
          stack.push(QueryEncStep::Node(item));
          stack.push(QueryEncStep::Gap(*gap));
        }
      }
      TsQuery::PhraseRange {
        left,
        right,
        max_dist,
        ordered,
      } => {
        out.push(QUERY_OP_PHRASE_RANGE);
        out.push(u8::from(*ordered));
        push_var_u64(&mut out, u64::from(*max_dist));
        stack.push(QueryEncStep::Node(right));
        stack.push(QueryEncStep::Node(left));
      }
    }
  }
  out
}

/// Parent continuation awaiting decoded child nodes in [`decode_query`].
enum QueryDecFrame {
  Weighted {
    weight_mask: WeightMask,
  },
  And {
    remaining: usize,
    item_li: Vec<TsQuery>,
  },
  Or {
    remaining: usize,
    item_li: Vec<TsQuery>,
  },
  Not,
  Phrase {
    remaining: usize,
    pending_gap: u16,
    item_li: Vec<(TsQuery, u16)>,
  },
  PhraseRange {
    max_dist: u16,
    ordered: bool,
    left: Option<TsQuery>,
  },
}

/// Charges `child_cnt` nodes against [`MAX_QUERY_NODE`] before allocating.
#[inline]
fn charge_query_children(promised_nodes: &mut usize, child_cnt: usize) -> Result<(), TsError> {
  let next = promised_nodes
    .checked_add(child_cnt)
    .ok_or(TsError::Corrupt(MAX_NODE_ERR))?;
  if next > MAX_QUERY_NODE {
    return Err(TsError::Corrupt(MAX_NODE_ERR));
  }
  *promised_nodes = next;
  Ok(())
}

/// Folds a completed child node into open frames, returning the root when complete
/// or `None` when the decoder must read the next child from `reader`.
fn fold_decoded_node(
  mut node: TsQuery,
  frames: &mut Vec<QueryDecFrame>,
  reader: &mut SliceReader<'_>,
) -> Result<Option<TsQuery>, TsError> {
  while let Some(top) = frames.last_mut() {
    match top {
      QueryDecFrame::Weighted { .. } => {
        let Some(QueryDecFrame::Weighted { weight_mask }) = frames.pop() else {
          return Err(TsError::Internal("missing weighted frame"));
        };
        node = TsQuery::Weighted {
          query: Box::new(node),
          weight_mask,
        };
      }
      QueryDecFrame::Not => {
        frames.pop();
        node = TsQuery::Not(Box::new(node));
      }
      QueryDecFrame::And { remaining, item_li } => {
        item_li.push(node);
        *remaining -= 1;
        if *remaining > 0 {
          return Ok(None);
        }
        let Some(QueryDecFrame::And { item_li, .. }) = frames.pop() else {
          return Err(TsError::Internal("missing and frame"));
        };
        node = TsQuery::And(item_li);
      }
      QueryDecFrame::Or { remaining, item_li } => {
        item_li.push(node);
        *remaining -= 1;
        if *remaining > 0 {
          return Ok(None);
        }
        let Some(QueryDecFrame::Or { item_li, .. }) = frames.pop() else {
          return Err(TsError::Internal("missing or frame"));
        };
        node = TsQuery::Or(item_li);
      }
      QueryDecFrame::Phrase {
        remaining,
        pending_gap,
        item_li,
      } => {
        item_li.push((node, *pending_gap));
        *remaining -= 1;
        if *remaining > 0 {
          let gap_raw = reader.var_u64("tsquery phrase gap")?;
          *pending_gap = u16::try_from(gap_raw)
            .map_err(|_| TsError::Corrupt("tsquery phrase gap out of range"))?;
          return Ok(None);
        }
        let Some(QueryDecFrame::Phrase { item_li, .. }) = frames.pop() else {
          return Err(TsError::Internal("missing phrase frame"));
        };
        node = TsQuery::Phrase(item_li);
      }
      QueryDecFrame::PhraseRange { left, .. } => {
        if left.is_none() {
          *left = Some(node);
          return Ok(None);
        }
        let Some(QueryDecFrame::PhraseRange {
          max_dist,
          ordered,
          left: Some(left_node),
        }) = frames.pop()
        else {
          return Err(TsError::Internal("missing phrase range frame"));
        };
        node = TsQuery::PhraseRange {
          left: Box::new(left_node),
          right: Box::new(node),
          max_dist,
          ordered,
        };
      }
    }
  }
  Ok(Some(node))
}

/// Decodes a [`TsQuery`] iteratively from its compact pre-order binary form.
pub(crate) fn decode_query(raw: &[u8]) -> Result<TsQuery, TsError> {
  if raw.is_empty() {
    return Err(TsError::Corrupt("empty tsquery"));
  }
  let mut reader = SliceReader::new(raw);
  let mut frames: Vec<QueryDecFrame> = Vec::new();
  let mut promised_nodes = 1_usize;

  loop {
    let depth = frames.len() + 1;
    if depth > MAX_QUERY_DEPTH {
      return Err(TsError::Corrupt(MAX_DEPTH_ERR));
    }
    let op = reader.u8("tsquery opcode")?;
    let leaf = match op {
      QUERY_OP_LEXEME | QUERY_OP_PREFIX => {
        let len = reader.var_usize("tsquery lexeme length")?;
        let text_raw = reader.take(len, "tsquery lexeme body")?;
        let text = from_utf8(text_raw).map_err(|_| TsError::Corrupt("tsquery text"))?;
        let owned = LocalHipStr::from(text);
        if op == QUERY_OP_LEXEME {
          TsQuery::Lexeme(owned)
        } else {
          TsQuery::Prefix(owned)
        }
      }
      QUERY_OP_WEIGHTED => {
        let mask_raw = reader.u8("tsquery weight mask")?;
        if mask_raw > WeightMask::ALL.0 {
          return Err(TsError::Corrupt("tsquery weight mask"));
        }
        let weight_mask = WeightMask(mask_raw);
        charge_query_children(&mut promised_nodes, 1)?;
        frames.push(QueryDecFrame::Weighted { weight_mask });
        continue;
      }
      QUERY_OP_NOT => {
        charge_query_children(&mut promised_nodes, 1)?;
        frames.push(QueryDecFrame::Not);
        continue;
      }
      QUERY_OP_AND | QUERY_OP_OR => {
        let cnt = reader.var_usize("tsquery child count")?;
        if cnt > reader.remaining() {
          return Err(TsError::Corrupt("tsquery child count"));
        }
        charge_query_children(&mut promised_nodes, cnt)?;
        if cnt == 0 {
          if op == QUERY_OP_AND {
            TsQuery::And(Vec::new())
          } else {
            TsQuery::Or(Vec::new())
          }
        } else if op == QUERY_OP_AND {
          frames.push(QueryDecFrame::And {
            remaining: cnt,
            item_li: Vec::with_capacity(cnt),
          });
          continue;
        } else {
          frames.push(QueryDecFrame::Or {
            remaining: cnt,
            item_li: Vec::with_capacity(cnt),
          });
          continue;
        }
      }
      QUERY_OP_PHRASE => {
        let cnt = reader.var_usize("tsquery phrase count")?;
        if cnt > reader.remaining() / 2 {
          return Err(TsError::Corrupt("tsquery phrase count"));
        }
        charge_query_children(&mut promised_nodes, cnt)?;
        if cnt == 0 {
          TsQuery::Phrase(Vec::new())
        } else {
          let gap_raw = reader.var_u64("tsquery phrase gap")?;
          if gap_raw != 0 {
            return Err(TsError::Corrupt("tsquery phrase initial gap"));
          }
          frames.push(QueryDecFrame::Phrase {
            remaining: cnt,
            pending_gap: 0,
            item_li: Vec::with_capacity(cnt),
          });
          continue;
        }
      }
      QUERY_OP_PHRASE_RANGE => {
        let flags = reader.u8("tsquery phrase range flags")?;
        if flags > 1 {
          return Err(TsError::Corrupt("tsquery phrase range flags"));
        }
        let max_dist_raw = reader.var_u64("tsquery phrase range distance")?;
        let max_dist = u16::try_from(max_dist_raw)
          .map_err(|_| TsError::Corrupt("tsquery phrase range distance"))?;
        charge_query_children(&mut promised_nodes, 2)?;
        frames.push(QueryDecFrame::PhraseRange {
          max_dist,
          ordered: flags == 1,
          left: None,
        });
        continue;
      }
      _ => return Err(TsError::Corrupt("unknown tsquery opcode")),
    };

    if let Some(root) = fold_decoded_node(leaf, &mut frames, &mut reader)? {
      if reader.remaining() != 0 {
        return Err(TsError::Corrupt("trailing tsquery bytes"));
      }
      return Ok(root);
    }
  }
}
