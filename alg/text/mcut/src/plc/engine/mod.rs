mod buf;
mod han;

use buf::{
  BUF_LEN, BlockBuf, Boundary, CutState, HAN4_IDX, HISTORY, HanWindow, MAX_OOV_SEARCH_LEN, MaskSub,
  STEP, Span, SubwordSpan, slice_step_i16, slice_step_i16_mut, slice_step_u8,
};

use crate::{
  cut::{Cut, LangCut},
  format::{Model, UserDict, fst::WordFst, header::DICT_WEIGHT_LEN, trie::FusedTrie},
  i18n::Lang,
  mode::{CutMode, CutOption},
  plc::{
    feature::{CharType, MAX_WORD_CHAR, char_type, char_type_non_ascii, dict_slot, pack_type4},
    simd::{LOCK_FORBID, LOCK_FORCE, add_const_64, split_mask_64, split_mask_prefix_unlocked},
    tcc::next_tcc_end,
  },
  script,
  token::Token,
};

/// Pointwise Linear Classification (PLC) segmenter operating in O(1) stack space
/// with `fearless_simd` block evaluation, pure-Han fast path, and SWAR SwissTable trie.
#[derive(Clone, Copy, Debug)]
pub struct PlcSegmenter<'a> {
  model: Model<'a>,
  user_dict: Option<UserDict<'a>>,
}

impl<'a> PlcSegmenter<'a> {
  /// Creates a segmenter backed by `model` and an optional [`UserDict`].
  pub const fn new(model: Model<'a>, user_dict: Option<UserDict<'a>>) -> Self {
    Self { model, user_dict }
  }

  /// Borrowed zero-copy model.
  pub const fn model(&self) -> Model<'a> {
    self.model
  }

  /// Cuts `text` with streaming callback emission.
  pub fn cut_stream<'t, F: FnMut(Token<'t>)>(&self, text: &'t str, mode: CutMode, mut emit: F) {
    if text.is_empty() {
      return;
    }
    match mode {
      CutMode::Precise => self.cut_plc(text, false, &mut emit),
      CutMode::Search => self.cut_plc(text, true, &mut emit),
      CutMode::Full => self.cut_full(text, &mut emit),
    }
  }

  fn cut_plc<'t, F: FnMut(Token<'t>)>(&self, text: &'t str, search: bool, emit: &mut F) {
    let model_empty = self.model.is_empty();
    let bias = self.model.bias();
    let trie = self.model.trie();
    let type_lut = self.model.type_lut();
    let use_tcc = self.model.use_tcc();
    let active_ud = self.user_dict.filter(|ud| !ud.is_empty());
    let unlocked = !use_tcc && active_ud.is_none();
    let need_ch = active_ud.is_some() || model_empty;
    let byte_li = text.as_bytes();
    let mut byte_pos = 0usize;

    let mut buf = BlockBuf::new(bias);
    let mut state = CutState {
      start_char: 0,
      start_byte: 0,
      search,
    };
    let mut tcc_end_byte = 0usize;
    let mut user_end_char = 0usize;
    let mut block_global_base = 0usize;
    let mut valid_end = HISTORY;
    let mut scored_end = HISTORY;
    let mut first_block = true;
    let mut char_count = 0usize;

    loop {
      while valid_end < BUF_LEN && byte_pos < byte_li.len() {
        let b0 = byte_li[byte_pos];
        buf.byte_off[valid_end] = byte_pos;
        if b0 < 0x80 {
          let ch = b0 as char;
          if need_ch {
            buf.ch[valid_end] = ch;
          }
          buf.kind[valid_end] = char_type(ch);
          buf.char_id[valid_end] = trie.char_id_bmp(u32::from(b0));
          byte_pos += 1;
        } else if (0xE0..=0xEF).contains(&b0) && byte_pos + 3 <= byte_li.len() {
          let b1 = byte_li[byte_pos + 1];
          let b2 = byte_li[byte_pos + 2];
          let u = decode_utf8_3([b0, b1, b2]);
          buf.char_id[valid_end] = trie.char_id_bmp(u);
          let is_han_range = (0xE5..=0xE9).contains(&b0) || (b0 == 0xE4 && b1 >= 0xB8);
          if is_han_range {
            buf.kind[valid_end] = CharType::Han;
            if need_ch {
              buf.ch[valid_end] = char::from_u32(u).unwrap_or('\0');
            }
          } else {
            let ch = char::from_u32(u).unwrap_or('\0');
            if need_ch {
              buf.ch[valid_end] = ch;
            }
            buf.kind[valid_end] = char_type_non_ascii(ch, u);
          }
          byte_pos += 3;
        } else {
          let Some(ch) = text[byte_pos..].chars().next() else {
            break;
          };
          if need_ch {
            buf.ch[valid_end] = ch;
          }
          buf.kind[valid_end] = char_type(ch);
          buf.char_id[valid_end] = trie.char_id(ch);
          byte_pos += ch.len_utf8();
        }
        valid_end += 1;
        char_count += 1;
      }

      if first_block && valid_end == HISTORY {
        return;
      }

      let at_eof = byte_pos >= byte_li.len();
      if at_eof && valid_end < BUF_LEN {
        buf.char_id[valid_end..BUF_LEN].fill(0);
        buf.kind[valid_end..BUF_LEN].fill(CharType::Other);
      }

      let score_limit = (HISTORY + STEP + 1).min(valid_end);
      for p in scored_end..score_limit {
        let p_global = block_global_base + (p - HISTORY);
        let char_byte = buf.byte_off[p];

        if use_tcc {
          if char_byte < tcc_end_byte {
            buf.lock[p] |= LOCK_FORBID;
          } else {
            tcc_end_byte = next_tcc_end(text, char_byte);
          }
        }

        if !model_empty {
          if search {
            let hit = score_position::<false, true>(
              &self.model,
              &buf.char_id,
              &mut buf.score,
              p,
              p_global > 0,
            );
            buf.dict2_mask |= u128::from(hit & 1) << p;
            buf.dict3_mask |= u128::from(hit >> 1) << p;
          } else {
            score_position::<false, false>(
              &self.model,
              &buf.char_id,
              &mut buf.score,
              p,
              p_global > 0,
            );
          }
        }

        if let Some(ud) = active_ud
          && p_global >= user_end_char
        {
          let mut best_len = 0usize;
          ud.fst()
            .for_each_prefix_char(text, char_byte, buf.ch[p], |_, len| {
              if len <= MAX_WORD_CHAR && len > best_len {
                best_len = len;
              }
            });
          if best_len > 0 {
            if p_global > 0 {
              buf.lock[p] |= LOCK_FORCE;
            }
            buf.lock[p + best_len] |= LOCK_FORCE;
            for slot in &mut buf.lock[(p + 1)..(p + best_len)] {
              *slot |= LOCK_FORBID;
            }
            user_end_char = p_global + best_len;
          }
        }
      }
      scored_end = score_limit;

      let eval_start = if first_block { HISTORY + 1 } else { HISTORY };
      let eval_end = (HISTORY + STEP).min(valid_end);
      let is_done = at_eof && eval_end == valid_end;

      if eval_start < eval_end {
        if !model_empty {
          let all_han = buf.kind[(eval_start - 2)..=eval_end]
            .iter()
            .all(|&k| k == CharType::Han);
          if all_han {
            if let Some(win) = slice_step_i16_mut(&mut buf.score, HISTORY) {
              add_const_64(win, type_lut.get(HAN4_IDX));
            }
          } else {
            for b in eval_start..eval_end {
              let t0 = buf.kind[b - 2];
              let t1 = buf.kind[b - 1];
              let t2 = buf.kind[b];
              let t3 = buf.kind[b + 1];
              add_score(&mut buf.score, b, type_lut.get(pack_type4(t0, t1, t2, t3)));
            }
          }

          let mut split_mask = if let Some(score_win) = slice_step_i16(&buf.score, HISTORY) {
            if unlocked {
              split_mask_prefix_unlocked(score_win, eval_start - HISTORY, eval_end - HISTORY)
            } else if let Some(lock_win) = slice_step_u8(&buf.lock, HISTORY) {
              split_mask_64(
                score_win,
                lock_win,
                eval_start - HISTORY,
                eval_end - HISTORY,
              )
            } else {
              0
            }
          } else {
            0
          };
          if unlocked && !search {
            while split_mask != 0 {
              let rel = split_mask.trailing_zeros() as usize;
              split_mask &= split_mask - 1;
              let b = HISTORY + rel;
              let tok_end_byte = buf.byte_off[b];
              emit(Token::word(text, state.start_byte, tok_end_byte));
              state.start_char = block_global_base + rel;
              state.start_byte = tok_end_byte;
            }
          } else {
            while split_mask != 0 {
              let rel = split_mask.trailing_zeros() as usize;
              split_mask &= split_mask - 1;
              let boundary = Boundary {
                buf_idx: HISTORY + rel,
                global_idx: block_global_base + rel,
              };
              self.emit_boundary(text, boundary, &mut state, &buf, emit);
            }
          }
        } else {
          for b in eval_start..eval_end {
            if self.should_split_empty(buf.lock[b], buf.ch[b - 1], buf.ch[b]) {
              let boundary = Boundary {
                buf_idx: b,
                global_idx: block_global_base + (b - HISTORY),
              };
              self.emit_boundary(text, boundary, &mut state, &buf, emit);
            }
          }
        }
      }

      if is_done {
        let span = Span {
          start_byte: state.start_byte,
          end_byte: text.len(),
          start_char: state.start_char,
          end_char: char_count,
          end_buf_idx: valid_end,
        };
        self.emit_token(text, span, state.search, &buf, emit);
        break;
      }

      buf.shift(STEP, bias);
      valid_end -= STEP;
      scored_end -= STEP;
      block_global_base += STEP;
      first_block = false;
    }
  }

  #[inline]
  fn emit_boundary<'t, F: FnMut(Token<'t>)>(
    &self,
    text: &'t str,
    boundary: Boundary,
    state: &mut CutState,
    buf: &BlockBuf,
    emit: &mut F,
  ) {
    let tok_end_byte = buf.byte_off[boundary.buf_idx];
    let span = Span {
      start_byte: state.start_byte,
      end_byte: tok_end_byte,
      start_char: state.start_char,
      end_char: boundary.global_idx,
      end_buf_idx: boundary.buf_idx,
    };
    self.emit_token(text, span, state.search, buf, emit);
    state.start_char = boundary.global_idx;
    state.start_byte = tok_end_byte;
  }

  #[inline]
  fn should_split_empty(&self, lock: u8, prev_ch: char, curr_ch: char) -> bool {
    if (lock & LOCK_FORBID) != 0 {
      return false;
    }
    if (lock & LOCK_FORCE) != 0 {
      return true;
    }
    if self.model.use_tcc() {
      return true;
    }
    if self.model.lang() == Lang::Ja {
      return script::is_fine_boundary(prev_ch, curr_ch);
    }
    true
  }

  fn emit_token<'t, F: FnMut(Token<'t>)>(
    &self,
    text: &'t str,
    span: Span,
    search: bool,
    buf: &BlockBuf,
    emit: &mut F,
  ) {
    let char_len = span.end_char - span.start_char;
    if !search || char_len <= 2 {
      emit(Token::word(text, span.start_byte, span.end_byte));
      return;
    }

    let trie = self.model.trie();
    let user_fst = self
      .user_dict
      .filter(|ud| !ud.is_empty())
      .map(|ud| ud.fst());
    let mut emitted_sub = 0usize;

    if !self.model.is_empty() && char_len <= span.end_buf_idx && user_fst.is_none() {
      let start_buf = span.end_buf_idx - char_len;
      let m2 = (buf.dict2_mask >> start_buf) & low_mask_u128(char_len - 1);
      let m3 = if char_len >= 4 {
        (buf.dict3_mask >> start_buf) & low_mask_u128(char_len - 2)
      } else {
        0
      };
      if (m2 | m3) != 0 {
        emitted_sub = 1;
        emit_mask_subword(
          text,
          MaskSub {
            start_buf,
            width: 2,
            mask: m2,
          },
          &span,
          buf,
          emit,
        );
        emit_mask_subword(
          text,
          MaskSub {
            start_buf,
            width: 3,
            mask: m3,
          },
          &span,
          buf,
          emit,
        );
      }
    } else {
      emitted_sub = emit_trie_subword(
        text,
        SubwordSpan {
          start_byte: span.start_byte,
          end_byte: span.end_byte,
          char_len,
        },
        trie,
        user_fst,
        emit,
      );
    }

    if emitted_sub == 0 && char_len <= MAX_OOV_SEARCH_LEN && !self.model.is_empty() {
      let threshold = self.model.search_threshold();
      let mut sub_start_byte = span.start_byte;
      let start_buf_idx = span.end_buf_idx - char_len;
      for slot in (start_buf_idx + 1)..span.end_buf_idx {
        if (buf.lock[slot] & LOCK_FORBID) == 0 && buf.score[slot] > threshold {
          let split_byte = buf.byte_off[slot];
          emit(Token::word(text, sub_start_byte, split_byte));
          sub_start_byte = split_byte;
        }
      }
      if sub_start_byte > span.start_byte {
        emit(Token::word(text, sub_start_byte, span.end_byte));
      }
    }

    emit(Token::word(text, span.start_byte, span.end_byte));
  }

  fn cut_full<'t, F: FnMut(Token<'t>)>(&self, text: &'t str, emit: &mut F) {
    let trie = self.model.trie();
    let user_fst = self.user_dict.map(|ud| ud.fst());
    let use_tcc = self.model.use_tcc();
    let is_ja = self.model.lang() == Lang::Ja;
    let mut pos = 0usize;
    let mut oov_start: Option<usize> = None;
    let mut oov_prev_ch = '\0';

    while pos < text.len() {
      let mut any = false;
      let prev_oov = oov_start;

      trie.for_each_word_prefix(text, pos, |end, _| {
        if let Some(os) = oov_start.take() {
          emit(Token::word(text, os, pos));
        }
        emit(Token::word(text, pos, end));
        any = true;
      });
      if let Some(ufst) = user_fst {
        ufst.for_each_prefix(text, pos, |end, _| {
          if let Some(os) = oov_start.take() {
            emit(Token::word(text, os, pos));
          }
          if !trie.contains(&text[pos..end]) {
            emit(Token::word(text, pos, end));
          }
          any = true;
        });
      }

      if !any {
        if use_tcc {
          let end = next_tcc_end(text, pos);
          emit(Token::word(text, pos, end));
          pos = end;
          continue;
        }
        if is_ja {
          let Some(curr_ch) = text[pos..].chars().next() else {
            break;
          };
          if let Some(os) = prev_oov {
            if script::is_fine_boundary(oov_prev_ch, curr_ch) {
              emit(Token::word(text, os, pos));
              oov_start = Some(pos);
            }
          } else {
            oov_start = Some(pos);
          }
          oov_prev_ch = curr_ch;
        } else {
          let end = script::next_char(text, pos);
          emit(Token::word(text, pos, end));
          pos = end;
          continue;
        }
      }
      pos = script::next_char(text, pos);
    }

    if let Some(os) = oov_start {
      emit(Token::word(text, os, text.len()));
    }
  }
}

/// Proves that no partial sum at any boundary can overflow `i16` when using wrapping adds:
/// sums exact worst-case magnitude of initial bias+type, uni/bi/tri (`9 * 128`), and every
/// overlapping dictionary match across `2..=max_word_char`.
#[inline]
const fn is_wrap_safe(
  init_max: u32,
  max_word_char: usize,
  dict_weight: &[i8; DICT_WEIGHT_LEN],
) -> bool {
  let mut bound = init_max + 9 * 128;
  let mut len = 2usize;
  while len <= max_word_char {
    let b1 = dict_slot(1, len) * 3;
    let b2 = dict_slot(2, len) * 3;
    let max_l = max_u8(
      dict_weight[b1].unsigned_abs(),
      dict_weight[b2].unsigned_abs(),
    ) as u32;
    let max_r = max_u8(
      dict_weight[b1 + 1].unsigned_abs(),
      dict_weight[b2 + 1].unsigned_abs(),
    ) as u32;
    let max_m = max_u8(
      dict_weight[b1 + 2].unsigned_abs(),
      dict_weight[b2 + 2].unsigned_abs(),
    ) as u32;
    bound += max_l + max_r + ((len as u32) - 1) * max_m;
    len += 1;
  }
  bound <= i16::MAX as u32
}

#[inline(always)]
const fn max_u8(a: u8, b: u8) -> u8 {
  if a > b { a } else { b }
}

#[inline(always)]
fn add_delta<const WRAP: bool>(val: i16, delta: i16) -> i16 {
  if WRAP {
    val.wrapping_add(delta)
  } else {
    val.saturating_add(delta)
  }
}

#[inline(always)]
fn add_score(score: &mut [i16], pos: usize, delta: i16) {
  score[pos] = score[pos].saturating_add(delta);
}

#[inline(always)]
pub(super) const fn decode_utf8_3([b0, b1, b2]: [u8; 3]) -> u32 {
  (((b0 & 0x0F) as u32) << 12) | (((b1 & 0x3F) as u32) << 6) | ((b2 & 0x3F) as u32)
}

#[inline(always)]
fn score_han_window<const TRACK_SUB: bool>(
  model: Model<'_>,
  char_id: &[u16],
  score: &mut [i16],
  win: HanWindow,
  on_hit: impl FnMut(usize, u8),
) {
  #[inline(always)]
  fn run<const WRAP: bool, const TRACK_SUB: bool>(
    model: Model<'_>,
    char_id: &[u16],
    score: &mut [i16],
    win: HanWindow,
    mut on_hit: impl FnMut(usize, u8),
  ) {
    for p in win.start..win.end {
      let hit = score_position::<WRAP, TRACK_SUB>(&model, char_id, score, p, p != win.zero_pos);
      if TRACK_SUB {
        on_hit(p, hit);
      }
    }
  }

  if win.safe_wrap {
    run::<true, TRACK_SUB>(model, char_id, score, win, on_hit);
  } else {
    run::<false, TRACK_SUB>(model, char_id, score, win, on_hit);
  }
}

#[inline(always)]
fn emit_mask_subword<'t, F: FnMut(Token<'t>)>(
  text: &'t str,
  mut sub: MaskSub,
  span: &Span,
  buf: &BlockBuf,
  emit: &mut F,
) {
  while sub.mask != 0 {
    let rel = sub.mask.trailing_zeros() as usize;
    sub.mask &= sub.mask - 1;
    let s_slot = sub.start_buf + rel;
    let e_slot = s_slot + sub.width;
    let sub_end = if e_slot == span.end_buf_idx {
      span.end_byte
    } else {
      buf.byte_off[e_slot]
    };
    emit(Token::word(text, buf.byte_off[s_slot], sub_end));
  }
}

#[inline(always)]
pub(super) const fn low_mask_u64(bits: usize) -> u64 {
  if bits >= 64 {
    u64::MAX
  } else {
    (1u64 << bits) - 1
  }
}

#[inline(always)]
pub(super) const fn low_mask_u128(bits: usize) -> u128 {
  if bits >= 128 {
    u128::MAX
  } else {
    (1u128 << bits) - 1
  }
}

fn emit_trie_subword<'t, F: FnMut(Token<'t>)>(
  text: &'t str,
  span: SubwordSpan,
  trie: &FusedTrie<'_>,
  user_fst: Option<WordFst<'_>>,
  emit: &mut F,
) -> usize {
  let tok_slice = &text[span.start_byte..span.end_byte];
  let mut emitted_sub = 0usize;
  let max_width = 3usize.min(span.char_len - 1);
  for width in 2..=max_width {
    let mut pos_ring = [0usize; 4];
    for (idx, (off, ch)) in tok_slice.char_indices().enumerate() {
      pos_ring[idx & 3] = off;
      if idx + 1 >= width {
        let sub_start = pos_ring[(idx + 1 - width) & 3];
        let sub_end = off + ch.len_utf8();
        let sub = &tok_slice[sub_start..sub_end];
        if trie.contains(sub) || user_fst.is_some_and(|fst| fst.contains(sub)) {
          emit(Token::word(
            text,
            span.start_byte + sub_start,
            span.start_byte + sub_end,
          ));
          emitted_sub += 1;
        }
      }
    }
  }
  emitted_sub
}

#[inline(always)]
fn score_position<const WRAP: bool, const TRACK_SUB: bool>(
  model: &Model<'_>,
  char_id: &[u16],
  score: &mut [i16],
  p: usize,
  has_prev: bool,
) -> u8 {
  let trie = model.trie();
  let max_word_char = model.max_word_char();
  let dict_weight = model.dict_weight();
  let id0 = char_id[p];
  if id0 == 0 {
    return 0;
  }

  let uni_w = trie.root_weight(id0);
  let Some(win) = score.get_mut((p - 1)..(p + 3)) else {
    return 0;
  };
  win[0] = add_delta::<WRAP>(win[0], i16::from(uni_w[0]));
  win[1] = add_delta::<WRAP>(win[1], i16::from(uni_w[1]));
  win[2] = add_delta::<WRAP>(win[2], i16::from(uni_w[2]));
  win[3] = add_delta::<WRAP>(win[3], i16::from(uni_w[3]));

  let id1 = char_id[p + 1];
  if id1 == 0 {
    return 0;
  }
  let Some(mut slot) = trie.probe_slot(u32::from(id0), id1) else {
    return 0;
  };
  win[1] = add_delta::<WRAP>(win[1], i16::from(slot.weight[0]));
  win[2] = add_delta::<WRAP>(win[2], i16::from(slot.weight[1]));
  win[3] = add_delta::<WRAP>(win[3], i16::from(slot.weight[2]));

  let mut sub_hit = 0u8;
  if slot.word_tier != 0 {
    if TRACK_SUB {
      sub_hit |= 1;
    }
    if max_word_char >= 2 {
      let base = dict_slot(slot.word_tier, 2) * 3;
      if has_prev {
        win[1] = add_delta::<WRAP>(win[1], i16::from(dict_weight[base]));
      }
      win[3] = add_delta::<WRAP>(win[3], i16::from(dict_weight[base + 1]));
      win[2] = add_delta::<WRAP>(win[2], i16::from(dict_weight[base + 2]));
    }
  }
  if slot.child_id == 0 {
    return sub_hit;
  }

  let id2 = char_id[p + 2];
  if id2 == 0 || !FusedTrie::child_may_have_child(slot.bloom12, slot.bloom8, id2) {
    return sub_hit;
  }
  let Some(next_slot) = trie.probe_slot(slot.child_id, id2) else {
    return sub_hit;
  };
  slot = next_slot;
  win[2] = add_delta::<WRAP>(win[2], i16::from(slot.weight[0]));
  win[3] = add_delta::<WRAP>(win[3], i16::from(slot.weight[1]));
  if slot.word_tier != 0 {
    if TRACK_SUB {
      sub_hit |= 2;
    }
    if max_word_char >= 3 {
      apply_dict_score::<WRAP>(score, p, has_prev, 3, slot.word_tier, dict_weight);
    }
  }

  let mut len = 3usize;
  while slot.child_id != 0 && len < max_word_char {
    let next_id = char_id[p + len];
    if next_id == 0 || !FusedTrie::child_may_have_child(slot.bloom12, slot.bloom8, next_id) {
      break;
    }
    let Some(deep_slot) = trie.probe_slot(slot.child_id, next_id) else {
      break;
    };
    slot = deep_slot;
    len += 1;
    if slot.word_tier != 0 {
      apply_dict_score::<WRAP>(score, p, has_prev, len, slot.word_tier, dict_weight);
    }
  }
  sub_hit
}

#[inline(always)]
fn apply_dict_score<const WRAP: bool>(
  score: &mut [i16],
  p: usize,
  has_prev: bool,
  len: usize,
  word_tier: u8,
  dict_weight: &[i8; DICT_WEIGHT_LEN],
) {
  let base = dict_slot(word_tier, len) * 3;
  if has_prev {
    score[p] = add_delta::<WRAP>(score[p], i16::from(dict_weight[base]));
  }
  score[p + len] = add_delta::<WRAP>(score[p + len], i16::from(dict_weight[base + 1]));
  let mid = i16::from(dict_weight[base + 2]);
  for item in &mut score[(p + 1)..(p + len)] {
    *item = add_delta::<WRAP>(*item, mid);
  }
}

impl Cut for PlcSegmenter<'_> {
  fn cut_opt<'a, F: FnMut(Token<'a>)>(&self, text: &'a str, opt: CutOption, emit: F) {
    self.cut_stream(text, opt.mode, emit);
  }
}

impl LangCut for PlcSegmenter<'_> {
  #[inline]
  fn matches(&self, _ch: char) -> bool {
    true
  }

  fn cut_run<'t, F: FnMut(Token<'t>)>(&self, run: &'t str, mode: CutMode, emit: F) {
    let seg = Self::new(self.model, self.user_dict);
    seg.cut_stream(run, mode, emit);
  }
}
