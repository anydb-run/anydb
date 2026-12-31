use std::borrow::Cow;

use unaccent_rule::{lookup, strip_accent};

fn main() {
  // Direct single-character lookup.
  assert_eq!(lookup('É'), Some("E"));
  assert_eq!(lookup('ß'), Some("ss"));
  assert_eq!(lookup('a'), None);

  // ASCII input is borrowed without allocation.
  let ascii = strip_accent("hello world");
  assert!(matches!(ascii, Cow::Borrowed("hello world")));

  // Accented Latin characters are normalized while Hangul and kana stay intact.
  let text = strip_accent("Éléphant 1½ ℃ 한글 がっこう");
  assert_eq!(text, "Elephant 1 1/2 °C 한글 がっこう");
  println!("{text}");
}
