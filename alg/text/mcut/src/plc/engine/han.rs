use super::{
  PlcSegmenter,
  buf::{
    BUF_LEN, HAN_BASE, HAN_BUF_LEN, HAN_END_IDX, HAN_PAIR_IDX, HAN_START_IDX, HAN4_IDX, HISTORY,
    HanWindow, MAX_OOV_SEARCH_LEN, STEP, SubwordSpan, slice_step_i16,
  },
  decode_utf8_3, emit_trie_subword, is_wrap_safe, low_mask_u64, low_mask_u128, score_han_window,
};
use crate::{
  format::{Model, trie::FusedTrie},
  plc::simd::{fill_bias, split_mask_prefix_unlocked},
  token::Token,
};

impl PlcSegmenter<'_> {
  /// Ultra-lean path for runs already verified to be pure 3-byte BMP Han (`U+4E00..=U+9FFF`).
  pub(crate) fn cut_han_stream<'t, F: FnMut(Token<'t>)>(
    &self,
    text: &'t str,
    search: bool,
    emit: &mut F,
  ) {
    let byte_li = text.as_bytes();
    if byte_li.is_empty() {
      return;
    }
    if self.user_dict.is_some()
      || self.model.use_tcc()
      || self.model.is_empty()
      || !self.model.trie().has_direct_han_lut()
      || !byte_li.len().is_multiple_of(3)
    {
      self.cut_plc(text, search, emit);
      return;
    }

    let char_count = byte_li.len() / 3;
    if char_count <= 1 {
      emit(Token::word(text, 0, byte_li.len()));
      return;
    }

    if char_count <= STEP {
      if search {
        self.cut_han_short::<true, F>(text, char_count, emit);
      } else {
        self.cut_han_short::<false, F>(text, char_count, emit);
      }
    } else if search {
      self.cut_han_search_long(text, char_count, emit);
    } else {
      self.cut_han_stream_long(text, char_count, emit);
    }
  }

  /// Stack-minimal single-block path for pure-Han clauses `<= 64` chars (~95% of Chinese runs).
  fn cut_han_short<'t, const SEARCH: bool, F: FnMut(Token<'t>)>(
    &self,
    text: &'t str,
    char_count: usize,
    emit: &mut F,
  ) {
    let bias = self.model.bias();
    let max_word_char = self.model.max_word_char();
    let dict_weight = self.model.dict_weight();
    let search_threshold = self.model.search_threshold();
    let trie = self.model.trie();
    let type_lut = self.model.type_lut();

    let mut char_id = [0u16; STEP + 8];
    let mut score = [0i16; HAN_BASE + STEP + 2];

    let (tri_li, _) = text.as_bytes().as_chunks::<3>();
    for (slot, &tri) in char_id[HAN_BASE..HAN_BASE + char_count]
      .iter_mut()
      .zip(tri_li)
    {
      *slot = trie.char_id_han(decode_utf8_3(tri));
    }

    let init_max = if char_count == 2 {
      let v = bias.saturating_add(type_lut.get(HAN_PAIR_IDX));
      score[HAN_BASE + 1] = v;
      u32::from(v.unsigned_abs())
    } else {
      let han4_bias = bias.saturating_add(type_lut.get(HAN4_IDX));
      let start_bias = bias.saturating_add(type_lut.get(HAN_START_IDX));
      let end_bias = bias.saturating_add(type_lut.get(HAN_END_IDX));
      score[HAN_BASE + 1] = start_bias;
      score[(HAN_BASE + 2)..(HAN_BASE + char_count - 1)].fill(han4_bias);
      score[HAN_BASE + char_count - 1] = end_bias;
      max_abs3(han4_bias, start_bias, end_bias)
    };

    let mut dict2_mask = 0u64;
    let mut dict3_mask = 0u64;
    let safe_wrap = is_wrap_safe(init_max, max_word_char, dict_weight);
    score_han_window::<SEARCH>(
      self.model,
      &char_id,
      &mut score,
      HanWindow {
        start: HAN_BASE,
        end: HAN_BASE + char_count,
        zero_pos: HAN_BASE,
        safe_wrap,
      },
      |p, hit| {
        let rel = p - HAN_BASE;
        dict2_mask |= u64::from(hit & 1) << rel;
        dict3_mask |= u64::from(hit >> 1) << rel;
      },
    );

    let mut split_mask = slice_step_i16(&score, HAN_BASE)
      .map_or(0, |win| split_mask_prefix_unlocked(win, 1, char_count));
    let mut start_char = 0usize;
    let ctx = HanSearchCtx {
      dict2_mask: u128::from(dict2_mask),
      dict3_mask: u128::from(dict3_mask),
      score: &score,
      score_base: HAN_BASE,
      search_threshold,
      trie,
    };
    while split_mask != 0 {
      let rel = split_mask.trailing_zeros() as usize;
      split_mask &= split_mask - 1;
      if SEARCH {
        emit_han_search_u64(text, start_char, rel, &ctx, emit);
      } else {
        emit(Token::word(text, start_char * 3, rel * 3));
      }
      start_char = rel;
    }
    if SEARCH {
      emit_han_search_u64(text, start_char, char_count, &ctx, emit);
    } else {
      emit(Token::word(text, start_char * 3, text.len()));
    }
  }

  /// Streaming pure-Han path for long punctuation-free Han runs `> 64` chars (~420B stack).
  fn cut_han_stream_long<'t, F: FnMut(Token<'t>)>(
    &self,
    text: &'t str,
    total_char: usize,
    emit: &mut F,
  ) {
    let trie = self.model.trie();
    let (han4_bias, start_bias, end_bias, safe_wrap) = han_long_setup(self.model);
    let last_boundary = total_char - 1;

    let mut score = [0i16; HAN_BUF_LEN];
    fill_bias(&mut score[HAN_BASE..HAN_BUF_LEN], han4_bias);
    score[HAN_BASE + 1] = start_bias;
    if last_boundary < HAN_BUF_LEN - HAN_BASE {
      score[HAN_BASE + last_boundary] = end_bias;
    }
    let mut char_id = [0u16; HAN_BUF_LEN];

    let (tri_li, _) = text.as_bytes().as_chunks::<3>();
    let mut loaded_char = 0usize;
    let mut valid_end = HAN_BASE;
    let mut scored_end = HAN_BASE;
    let mut block_global_base = 0usize;
    let mut start_byte = 0usize;
    let mut first_block = true;

    loop {
      fill_han_char_id(trie, tri_li, &mut char_id, &mut valid_end, &mut loaded_char);

      let at_eof = loaded_char >= total_char;
      if at_eof && valid_end < HAN_BUF_LEN {
        char_id[valid_end..HAN_BUF_LEN].fill(0);
      }

      let score_limit = (HAN_BASE + STEP + 1).min(valid_end);
      score_han_window::<false>(
        self.model,
        &char_id,
        &mut score,
        HanWindow {
          start: scored_end,
          end: score_limit,
          zero_pos: if block_global_base == 0 { HAN_BASE } else { 0 },
          safe_wrap,
        },
        |_, _| {},
      );
      scored_end = score_limit;

      let eval_start = if first_block { HAN_BASE + 1 } else { HAN_BASE };
      let eval_end = (HAN_BASE + STEP).min(valid_end);
      let is_done = at_eof && eval_end == valid_end;

      if eval_start < eval_end
        && let Some(score_win) = slice_step_i16(&score, HAN_BASE)
      {
        let mut split_mask =
          split_mask_prefix_unlocked(score_win, eval_start - HAN_BASE, eval_end - HAN_BASE);
        while split_mask != 0 {
          let rel = split_mask.trailing_zeros() as usize;
          split_mask &= split_mask - 1;
          let tok_end = (block_global_base + rel) * 3;
          emit(Token::word(text, start_byte, tok_end));
          start_byte = tok_end;
        }
      }

      if is_done {
        emit(Token::word(text, start_byte, text.len()));
        break;
      }

      let keep = HAN_BUF_LEN - STEP;
      score.copy_within(STEP..HAN_BUF_LEN, 0);
      char_id.copy_within(STEP..HAN_BUF_LEN, 0);
      fill_bias(&mut score[keep..HAN_BUF_LEN], han4_bias);
      char_id[keep..HAN_BUF_LEN].fill(0);

      valid_end -= STEP;
      scored_end -= STEP;
      block_global_base += STEP;
      first_block = false;

      let fresh_global_start = block_global_base + (keep - HAN_BASE);
      let fresh_global_end = block_global_base + (HAN_BUF_LEN - HAN_BASE);
      if last_boundary >= fresh_global_start && last_boundary < fresh_global_end {
        score[HAN_BASE + (last_boundary - block_global_base)] = end_bias;
      }
    }
  }

  /// Streaming pure-Han `Search` path for runs `> 64` chars, reusing depth-2/3 trie hits in bitmasks.
  fn cut_han_search_long<'t, F: FnMut(Token<'t>)>(
    &self,
    text: &'t str,
    total_char: usize,
    emit: &mut F,
  ) {
    let search_threshold = self.model.search_threshold();
    let trie = self.model.trie();
    let (han4_bias, start_bias, end_bias, safe_wrap) = han_long_setup(self.model);
    let last_boundary = total_char - 1;

    let mut score = [0i16; BUF_LEN];
    fill_bias(&mut score[HISTORY..BUF_LEN], han4_bias);
    score[HISTORY + 1] = start_bias;
    if last_boundary < BUF_LEN - HISTORY {
      score[HISTORY + last_boundary] = end_bias;
    }
    let mut char_id = [0u16; BUF_LEN];

    let (tri_li, _) = text.as_bytes().as_chunks::<3>();
    let mut loaded_char = 0usize;
    let mut valid_end = HISTORY;
    let mut scored_end = HISTORY;
    let mut block_global_base = 0usize;
    let mut start_char = 0usize;
    let mut dict2_mask = 0u128;
    let mut dict3_mask = 0u128;
    let mut first_block = true;

    loop {
      fill_han_char_id(trie, tri_li, &mut char_id, &mut valid_end, &mut loaded_char);

      let at_eof = loaded_char >= total_char;
      if at_eof && valid_end < BUF_LEN {
        char_id[valid_end..BUF_LEN].fill(0);
      }

      let score_limit = (HISTORY + STEP + 1).min(valid_end);
      score_han_window::<true>(
        self.model,
        &char_id,
        &mut score,
        HanWindow {
          start: scored_end,
          end: score_limit,
          zero_pos: if block_global_base == 0 { HISTORY } else { 0 },
          safe_wrap,
        },
        |p, hit| {
          dict2_mask |= u128::from(hit & 1) << p;
          dict3_mask |= u128::from(hit >> 1) << p;
        },
      );
      scored_end = score_limit;

      let eval_start = if first_block { HISTORY + 1 } else { HISTORY };
      let eval_end = (HISTORY + STEP).min(valid_end);
      let is_done = at_eof && eval_end == valid_end;

      if eval_start < eval_end
        && let Some(score_win) = slice_step_i16(&score, HISTORY)
      {
        let mut split_mask =
          split_mask_prefix_unlocked(score_win, eval_start - HISTORY, eval_end - HISTORY);
        let ctx = HanSearchCtx {
          dict2_mask,
          dict3_mask,
          score: &score,
          score_base: 0,
          search_threshold,
          trie,
        };
        while split_mask != 0 {
          let rel = split_mask.trailing_zeros() as usize;
          split_mask &= split_mask - 1;
          let b = HISTORY + rel;
          let b_global = block_global_base + rel;
          emit_han_search_u128(text, start_char, b_global, b, &ctx, emit);
          start_char = b_global;
        }
      }

      if is_done {
        let ctx = HanSearchCtx {
          dict2_mask,
          dict3_mask,
          score: &score,
          score_base: 0,
          search_threshold,
          trie,
        };
        emit_han_search_u128(text, start_char, total_char, valid_end, &ctx, emit);
        break;
      }

      let keep = BUF_LEN - STEP;
      score.copy_within(STEP..BUF_LEN, 0);
      char_id.copy_within(STEP..BUF_LEN, 0);
      dict2_mask >>= STEP;
      dict3_mask >>= STEP;
      fill_bias(&mut score[keep..BUF_LEN], han4_bias);
      char_id[keep..BUF_LEN].fill(0);

      valid_end -= STEP;
      scored_end -= STEP;
      block_global_base += STEP;
      first_block = false;

      let fresh_global_start = block_global_base + (keep - HISTORY);
      let fresh_global_end = block_global_base + (BUF_LEN - HISTORY);
      if last_boundary >= fresh_global_start && last_boundary < fresh_global_end {
        score[HISTORY + (last_boundary - block_global_base)] = end_bias;
      }
    }
  }
}

#[inline(always)]
fn max_abs3(a: i16, b: i16, c: i16) -> u32 {
  u32::from(a.unsigned_abs().max(b.unsigned_abs()).max(c.unsigned_abs()))
}

#[inline(always)]
fn han_long_setup(model: Model<'_>) -> (i16, i16, i16, bool) {
  let bias = model.bias();
  let type_lut = model.type_lut();
  let han4_bias = bias.saturating_add(type_lut.get(HAN4_IDX));
  let start_bias = bias.saturating_add(type_lut.get(HAN_START_IDX));
  let end_bias = bias.saturating_add(type_lut.get(HAN_END_IDX));
  let init_max = max_abs3(han4_bias, start_bias, end_bias);
  let safe_wrap = is_wrap_safe(init_max, model.max_word_char(), model.dict_weight());
  (han4_bias, start_bias, end_bias, safe_wrap)
}

#[inline(always)]
fn fill_han_char_id<const N: usize>(
  trie: &FusedTrie<'_>,
  tri_li: &[[u8; 3]],
  char_id: &mut [u16; N],
  valid_end: &mut usize,
  loaded_char: &mut usize,
) {
  while *valid_end < N && *loaded_char < tri_li.len() {
    char_id[*valid_end] = trie.char_id_han(decode_utf8_3(tri_li[*loaded_char]));
    *valid_end += 1;
    *loaded_char += 1;
  }
}

#[derive(Clone, Copy)]
struct HanSubSpan {
  start_char: usize,
  end_char: usize,
  score_start: usize,
}

#[derive(Clone, Copy)]
struct HanSubMask<M: HanMask> {
  m2: M,
  m3: M,
}

#[inline(always)]
fn emit_oov_weak_han<'t, F: FnMut(Token<'t>)>(
  text: &'t str,
  span: HanSubSpan,
  ctx: &HanSearchCtx<'_>,
  emit: &mut F,
) {
  let char_len = span.end_char - span.start_char;
  let mut sub_start = span.start_char;
  for rel in 1..char_len {
    if ctx.score[span.score_start + rel] > ctx.search_threshold {
      let split_char = span.start_char + rel;
      emit(Token::word(text, sub_start * 3, split_char * 3));
      sub_start = split_char;
    }
  }
  if sub_start > span.start_char {
    emit(Token::word(text, sub_start * 3, span.end_char * 3));
  }
}

trait HanMask: Copy {
  fn is_nonzero(self) -> bool;
  fn pop_tz(&mut self) -> usize;
}

impl HanMask for u64 {
  #[inline(always)]
  fn is_nonzero(self) -> bool {
    self != 0
  }

  #[inline(always)]
  fn pop_tz(&mut self) -> usize {
    let rel = self.trailing_zeros() as usize;
    *self &= *self - 1;
    rel
  }
}

impl HanMask for u128 {
  #[inline(always)]
  fn is_nonzero(self) -> bool {
    self != 0
  }

  #[inline(always)]
  fn pop_tz(&mut self) -> usize {
    let rel = self.trailing_zeros() as usize;
    *self &= *self - 1;
    rel
  }
}

#[inline(always)]
fn emit_han_mask_sub<'t, M: HanMask, F: FnMut(Token<'t>)>(
  text: &'t str,
  span: HanSubSpan,
  mut mask: HanSubMask<M>,
  ctx: &HanSearchCtx<'_>,
  emit: &mut F,
) {
  let char_len = span.end_char - span.start_char;
  if mask.m2.is_nonzero() || mask.m3.is_nonzero() {
    while mask.m2.is_nonzero() {
      let s = (span.start_char + mask.m2.pop_tz()) * 3;
      emit(Token::word(text, s, s + 6));
    }
    while mask.m3.is_nonzero() {
      let s = (span.start_char + mask.m3.pop_tz()) * 3;
      emit(Token::word(text, s, s + 9));
    }
  } else if char_len <= MAX_OOV_SEARCH_LEN {
    emit_oov_weak_han(text, span, ctx, emit);
  }
}

struct HanSearchCtx<'a> {
  dict2_mask: u128,
  dict3_mask: u128,
  score: &'a [i16],
  score_base: usize,
  search_threshold: i16,
  trie: &'a FusedTrie<'a>,
}

#[inline(always)]
fn emit_han_search_u64<'t, F: FnMut(Token<'t>)>(
  text: &'t str,
  start_char: usize,
  end_char: usize,
  ctx: &HanSearchCtx<'_>,
  emit: &mut F,
) {
  let char_len = end_char - start_char;
  if char_len <= 2 {
    emit(Token::word(text, start_char * 3, end_char * 3));
    return;
  }
  let d2 = ctx.dict2_mask as u64;
  let d3 = ctx.dict3_mask as u64;
  let m2 = (d2 >> start_char) & low_mask_u64(char_len - 1);
  let m3 = if char_len >= 4 {
    (d3 >> start_char) & low_mask_u64(char_len - 2)
  } else {
    0
  };
  emit_han_mask_sub(
    text,
    HanSubSpan {
      start_char,
      end_char,
      score_start: ctx.score_base + start_char,
    },
    HanSubMask { m2, m3 },
    ctx,
    emit,
  );
  emit(Token::word(text, start_char * 3, end_char * 3));
}

#[inline(always)]
fn emit_han_search_u128<'t, F: FnMut(Token<'t>)>(
  text: &'t str,
  start_char: usize,
  end_char: usize,
  end_buf: usize,
  ctx: &HanSearchCtx<'_>,
  emit: &mut F,
) {
  let char_len = end_char - start_char;
  if char_len <= 2 {
    emit(Token::word(text, start_char * 3, end_char * 3));
    return;
  }
  if char_len <= end_buf {
    let start_buf = end_buf - char_len;
    let m2 = (ctx.dict2_mask >> start_buf) & low_mask_u128(char_len - 1);
    let m3 = if char_len >= 4 {
      (ctx.dict3_mask >> start_buf) & low_mask_u128(char_len - 2)
    } else {
      0
    };
    emit_han_mask_sub(
      text,
      HanSubSpan {
        start_char,
        end_char,
        score_start: start_buf,
      },
      HanSubMask { m2, m3 },
      ctx,
      emit,
    );
  } else {
    emit_trie_subword(
      text,
      SubwordSpan {
        start_byte: start_char * 3,
        end_byte: end_char * 3,
        char_len,
      },
      ctx.trie,
      None,
      emit,
    );
  }
  emit(Token::word(text, start_char * 3, end_char * 3));
}
