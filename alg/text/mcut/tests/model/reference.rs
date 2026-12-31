use ihash::{HashMap, HashMapExt};
use mcut::build_api::{CharType, ModelDraft, NgramKey, char_type, dict_slot, pack_type4};

pub(super) struct Score {
  pub(super) char_li: Vec<(usize, char)>,
  pub(super) score: Vec<i16>,
}

// Build the independent lookup tables once per model, not once per mode and input.
pub(super) struct Reference<'a> {
  pub(super) draft: &'a ModelDraft,
  pub(super) word_map: HashMap<&'a str, u8>,
  bi_map: HashMap<NgramKey, [i8; 3]>,
}

impl<'a> Reference<'a> {
  pub(super) fn new(draft: &'a ModelDraft) -> Self {
    let bi_map = draft.ngram_li.iter().copied().collect();
    let mut word_map: HashMap<&str, u8> = HashMap::new();
    for (word, tier) in &draft.word_li {
      let t = (*tier).clamp(1, 2);
      word_map
        .entry(word.as_str())
        .and_modify(|v| *v = (*v).max(t))
        .or_insert(t);
    }
    Self {
      draft,
      word_map,
      bi_map,
    }
  }

  pub(super) fn score(&self, text: &str) -> Score {
    let draft = self.draft;
    let char_li: Vec<_> = text.char_indices().collect();
    let n = char_li.len();
    let mut score = vec![draft.bias; n + 1];

    for (p, &(_, ch)) in char_li.iter().enumerate() {
      for &(uc, w) in &draft.uni_li {
        if uc == ch {
          if p + 2 <= n {
            score[p + 2] = score[p + 2].saturating_add(i16::from(w[0]));
          }
          if p < n {
            score[p + 1] = score[p + 1].saturating_add(i16::from(w[1]));
          }
          score[p] = score[p].saturating_add(i16::from(w[2]));
          if p >= 1 {
            score[p - 1] = score[p - 1].saturating_add(i16::from(w[3]));
          }
        }
      }
      if p >= 1 {
        let key = NgramKey::Bi(char_li[p - 1].1, ch);
        if let Some(w) = self.bi_map.get(&key) {
          if p < n {
            score[p + 1] = score[p + 1].saturating_add(i16::from(w[0]));
          }
          score[p] = score[p].saturating_add(i16::from(w[1]));
          score[p - 1] = score[p - 1].saturating_add(i16::from(w[2]));
        }
      }
      if p >= 2 {
        let key = NgramKey::Tri(char_li[p - 2].1, char_li[p - 1].1, ch);
        if let Some(w) = self.bi_map.get(&key) {
          score[p] = score[p].saturating_add(i16::from(w[0]));
          score[p - 1] = score[p - 1].saturating_add(i16::from(w[1]));
        }
      }
      for len in 2..=draft.max_word_char as usize {
        if p + len > n {
          break;
        }
        let s_b = char_li[p].0;
        let e_b = if p + len < n {
          char_li[p + len].0
        } else {
          text.len()
        };
        if let Some(&tier) = self.word_map.get(&text[s_b..e_b]) {
          let base = dict_slot(tier, len) * 3;
          if p > 0 {
            score[p] = score[p].saturating_add(i16::from(draft.dict_weight[base]));
          }
          score[p + len] = score[p + len].saturating_add(i16::from(draft.dict_weight[base + 1]));
          for item in score.iter_mut().take(p + len).skip(p + 1) {
            *item = item.saturating_add(i16::from(draft.dict_weight[base + 2]));
          }
        }
      }
    }

    for (b, slot) in score.iter_mut().enumerate().take(n).skip(1) {
      let t0 = if b >= 2 {
        char_type(char_li[b - 2].1)
      } else {
        CharType::Other
      };
      let t1 = char_type(char_li[b - 1].1);
      let t2 = char_type(char_li[b].1);
      let t3 = if b + 1 < n {
        char_type(char_li[b + 1].1)
      } else {
        CharType::Other
      };
      *slot = slot.saturating_add(draft.type_lut[pack_type4(t0, t1, t2, t3)]);
    }

    Score { char_li, score }
  }
}
