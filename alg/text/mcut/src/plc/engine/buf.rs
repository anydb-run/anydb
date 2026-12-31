use crate::plc::{
  feature::{CharType, MAX_WORD_CHAR, pack_type4},
  simd::fill_bias,
};

pub(super) const HISTORY: usize = 24;
pub(super) const STEP: usize = 64;
pub(super) const AHEAD: usize = 40;
pub(super) const BUF_LEN: usize = HISTORY + STEP + AHEAD;
pub(super) const HAN_BASE: usize = 1;
pub(super) const HAN_BUF_LEN: usize = HAN_BASE + STEP + AHEAD;
pub(super) const MAX_OOV_SEARCH_LEN: usize = 24;

pub(super) const HAN4_IDX: usize =
  pack_type4(CharType::Han, CharType::Han, CharType::Han, CharType::Han);
pub(super) const HAN_START_IDX: usize =
  pack_type4(CharType::Other, CharType::Han, CharType::Han, CharType::Han);
pub(super) const HAN_END_IDX: usize =
  pack_type4(CharType::Han, CharType::Han, CharType::Han, CharType::Other);
pub(super) const HAN_PAIR_IDX: usize = pack_type4(
  CharType::Other,
  CharType::Han,
  CharType::Han,
  CharType::Other,
);

// Keep AHEAD past max FusedTrie/UserDict lookahead and HISTORY >= OOV Search window.
const _: () = assert!(AHEAD > MAX_WORD_CHAR + 1);
const _: () = assert!(HISTORY >= MAX_OOV_SEARCH_LEN);

pub(super) struct BlockBuf {
  pub score: [i16; BUF_LEN],
  pub lock: [u8; BUF_LEN],
  pub byte_off: [usize; BUF_LEN],
  pub char_id: [u16; BUF_LEN],
  pub ch: [char; BUF_LEN],
  pub kind: [CharType; BUF_LEN],
  pub dict2_mask: u128,
  pub dict3_mask: u128,
}

impl BlockBuf {
  pub fn new(bias: i16) -> Self {
    let mut score = [0i16; BUF_LEN];
    fill_bias(&mut score[HISTORY..BUF_LEN], bias);
    Self {
      score,
      lock: [0; BUF_LEN],
      byte_off: [0; BUF_LEN],
      char_id: [0; BUF_LEN],
      ch: ['\0'; BUF_LEN],
      kind: [CharType::Other; BUF_LEN],
      dict2_mask: 0,
      dict3_mask: 0,
    }
  }

  /// Shifts unconsumed tail at `step` back to index `0` and refills fresh horizon with `bias`.
  pub fn shift(&mut self, step: usize, bias: i16) {
    let keep = BUF_LEN - step;
    self.score.copy_within(step..BUF_LEN, 0);
    self.lock.copy_within(step..BUF_LEN, 0);
    self.byte_off.copy_within(step..BUF_LEN, 0);
    self.char_id.copy_within(step..BUF_LEN, 0);
    self.ch.copy_within(step..BUF_LEN, 0);
    self.kind.copy_within(step..BUF_LEN, 0);
    self.dict2_mask >>= step;
    self.dict3_mask >>= step;

    fill_bias(&mut self.score[keep..BUF_LEN], bias);
    self.lock[keep..BUF_LEN].fill(0);
    self.char_id[keep..BUF_LEN].fill(0);
    self.kind[keep..BUF_LEN].fill(CharType::Other);
  }
}

#[derive(Clone, Copy)]
pub(super) struct Span {
  pub start_byte: usize,
  pub end_byte: usize,
  pub start_char: usize,
  pub end_char: usize,
  pub end_buf_idx: usize,
}

#[derive(Clone, Copy)]
pub(super) struct CutState {
  pub start_char: usize,
  pub start_byte: usize,
  pub search: bool,
}

#[derive(Clone, Copy)]
pub(super) struct Boundary {
  pub buf_idx: usize,
  pub global_idx: usize,
}

#[derive(Clone, Copy)]
pub(super) struct HanWindow {
  pub start: usize,
  pub end: usize,
  pub zero_pos: usize,
  pub safe_wrap: bool,
}

#[derive(Clone, Copy)]
pub(super) struct MaskSub {
  pub start_buf: usize,
  pub width: usize,
  pub mask: u128,
}

#[derive(Clone, Copy)]
pub(super) struct SubwordSpan {
  pub start_byte: usize,
  pub end_byte: usize,
  pub char_len: usize,
}

#[inline(always)]
pub(super) fn slice_step_i16(slice: &[i16], start: usize) -> Option<&[i16; STEP]> {
  slice
    .get(start..)
    .and_then(|s| s.as_chunks::<STEP>().0.first())
}

#[inline(always)]
pub(super) fn slice_step_i16_mut(slice: &mut [i16], start: usize) -> Option<&mut [i16; STEP]> {
  slice
    .get_mut(start..)
    .and_then(|s| s.as_chunks_mut::<STEP>().0.first_mut())
}

#[inline(always)]
pub(super) fn slice_step_u8(slice: &[u8], start: usize) -> Option<&[u8; STEP]> {
  slice
    .get(start..)
    .and_then(|s| s.as_chunks::<STEP>().0.first())
}
