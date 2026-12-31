use super::reference::Score;

pub(super) fn cut(text: &str, Score { char_li, score }: &Score) -> Vec<String> {
  if text.is_empty() {
    return Vec::new();
  }
  let n = char_li.len();
  let mut out = Vec::new();
  let mut start = 0usize;
  for (b, &s) in score.iter().enumerate().take(n).skip(1) {
    if s > 0 {
      out.push(text[start..char_li[b].0].to_owned());
      start = char_li[b].0;
    }
  }
  out.push(text[start..].to_owned());
  out
}
