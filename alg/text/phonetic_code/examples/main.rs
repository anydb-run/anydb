use phonetic_code::{
  PhoneticErr, daitch_mokotoff, double_metaphone, metaphone, soundex, soundex_difference,
};

fn main() {
  // Four-byte Soundex code and positional similarity difference.
  assert_eq!(&soundex("Robert"), b"R163");
  assert_eq!(&soundex("Ashcraft"), b"A226");
  assert_eq!(soundex("123!"), [0, 0, 0, 0]);
  assert_eq!(soundex_difference("Anne", "Ann"), 4);
  assert_eq!(soundex_difference("Anne", "Andrew"), 2);

  // Single Metaphone with PostgreSQL 255-byte bounds.
  assert_eq!(metaphone("GUMBO", 4), Ok(String::from("KM")));
  assert_eq!(metaphone("WHALE", 4), Ok(String::from("HL")));
  assert_eq!(metaphone("WHALE", 0), Err(PhoneticErr::ZeroOutputLen));

  // Double Metaphone primary and optional distinct alternate code.
  assert_eq!(double_metaphone("gumbo"), (String::from("KMP"), None));
  assert_eq!(
    double_metaphone("Smith"),
    (String::from("SM0"), Some(String::from("XMT")))
  );
  assert_eq!(double_metaphone("Niño"), (String::from("NN"), None));
  assert_eq!(double_metaphone("привет"), (String::new(), None));

  // Daitch-Mokotoff six-digit codes in PostgreSQL emission order.
  assert_eq!(daitch_mokotoff("Halberstadt"), vec![*b"587943", *b"587433"]);
  assert!(daitch_mokotoff("!!!").is_empty());
}
