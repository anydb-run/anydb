use super::reference::{Reference, Score};

pub(super) fn cut(
  text: &str,
  Score { char_li, score }: &Score,
  reference: &Reference<'_>,
) -> Vec<String> {
  if text.is_empty() {
    return Vec::new();
  }
  let n = char_li.len();
  let mut out = Vec::new();
  let mut start_c = 0usize;
  let emit_tok = |s_c: usize, e_c: usize, out: &mut Vec<String>| {
    let char_len = e_c - s_c;
    let s_b = char_li[s_c].0;
    let e_b = if e_c < n { char_li[e_c].0 } else { text.len() };
    if char_len <= 2 {
      out.push(text[s_b..e_b].to_owned());
      return;
    }
    let mut sub_cnt = 0usize;
    for width in 2..=3usize.min(char_len - 1) {
      for pos in 0..=(char_len - width) {
        let ss = char_li[s_c + pos].0;
        let se = if s_c + pos + width < n {
          char_li[s_c + pos + width].0
        } else {
          text.len()
        };
        if reference.word_map.contains_key(&text[ss..se]) {
          out.push(text[ss..se].to_owned());
          sub_cnt += 1;
        }
      }
    }
    if sub_cnt == 0 && char_len <= 24 {
      let mut sub_s = s_b;
      for (slot, &sc) in score.iter().enumerate().take(e_c).skip(s_c + 1) {
        if sc > reference.draft.search_threshold {
          let sb = char_li[slot].0;
          out.push(text[sub_s..sb].to_owned());
          sub_s = sb;
        }
      }
      if sub_s > s_b {
        out.push(text[sub_s..e_b].to_owned());
      }
    }
    out.push(text[s_b..e_b].to_owned());
  };

  for (b, &s) in score.iter().enumerate().take(n).skip(1) {
    if s > 0 {
      emit_tok(start_c, b, &mut out);
      start_c = b;
    }
  }
  emit_tok(start_c, n, &mut out);
  out
}
