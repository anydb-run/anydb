use phonetic_code::{
  PhoneticErr, daitch_mokotoff, double_metaphone, metaphone, soundex, soundex_difference,
};

#[test]
fn soundex_and_difference_match_postgres() {
  let case_li = [
    ("Robert", *b"R163"),
    ("Rupert", *b"R163"),
    ("Rubin", *b"R150"),
    ("Ashcraft", *b"A226"),
    ("Ashcroft", *b"A226"),
    ("Tymczak", *b"T522"),
    ("Pfister", *b"P236"),
    ("Honeyman", *b"H555"),
    ("b b", *b"B100"),
    ("hello world!", *b"H464"),
    ("", [0_u8; 4]),
    ("1234!@#", [0_u8; 4]),
    ("中文", [0_u8; 4]),
  ];
  for (input, expected) in case_li {
    assert_eq!(soundex(input), expected, "{input}");
  }

  assert_eq!(soundex_difference("Anne", "Ann"), 4);
  assert_eq!(soundex_difference("Anne", "Andrew"), 2);
  assert_eq!(soundex_difference("", ""), 4);
  assert_eq!(soundex_difference("Robert", "Rupert"), 4);
  assert_eq!(soundex_difference("Robert", "Rubin"), 2);
  assert_eq!(soundex_difference("hello", ""), 0);
}

#[test]
fn metaphone_matches_postgres_and_bounds() {
  let case_li = [
    ("GUMBO", 4, "KM"),
    ("HELLO", 4, "HL"),
    ("AEON", 4, "EN"),
    ("WHALE", 4, "HL"),
    ("LAUGH", 4, "LF"),
    ("sioux", 10, "XKS"),
    ("gnat", 10, "NT"),
    ("knight", 10, "NFT"),
    ("bough", 10, "B"),
    ("wright", 10, "RFT"),
    ("xavier", 10, "SFR"),
    ("Philadelphia", 4, "FLTL"),
    ("schmidt", 10, "SKMTT"),
    ("SCHWAB", 10, "XWB"),
    ("", 4, ""),
    ("12345", 4, ""),
    ("WHALE", 255, "HL"),
  ];
  for (input, max_len, expected) in case_li {
    assert_eq!(
      metaphone(input, max_len),
      Ok(String::from(expected)),
      "{input}/{max_len}"
    );
  }

  let max_input = "a".repeat(255);
  assert_eq!(metaphone(&max_input, 4), Ok(String::from("A")));

  let too_long = "a".repeat(256);
  assert_eq!(metaphone(&too_long, 4), Err(PhoneticErr::InputTooLong));
  assert_eq!(metaphone("WHALE", 0), Err(PhoneticErr::ZeroOutputLen));
  assert_eq!(metaphone("WHALE", 256), Err(PhoneticErr::OutputTooLong));
  assert_eq!(metaphone("WHALE", 300), Err(PhoneticErr::OutputTooLong));
}

#[test]
fn double_metaphone_matches_postgres_primary_and_alt() {
  let case_li = [
    ("gumbo", "KMP", None),
    ("Smith", "SM0", Some("XMT")),
    ("Schmidt", "XMT", Some("SMT")),
    ("sugar", "XKR", Some("SKR")),
    ("gnome", "NM", None),
    ("Caesar", "SSR", None),
    ("Jose", "JS", Some("HS")),
    ("Jose ", "HS", None),
    ("bacon", "PKN", None),
    ("bachelor", "PXLR", Some("PKLR")),
    ("architect", "ARKT", None),
    ("", "", None),
    ("12345", "", None),
  ];
  for (input, primary, alt) in case_li {
    assert_eq!(
      double_metaphone(input),
      (String::from(primary), alt.map(String::from)),
      "{input}"
    );
  }
}

#[test]
fn double_metaphone_handles_utf8_cedilla_tilde_and_non_latin() {
  let case_li: [(&str, &str, Option<&str>); 11] = [
    ("Ç", "S", None),
    ("ç", "S", None),
    ("Curaçao", "KRS", None),
    ("Ñ", "N", None),
    ("ñ", "N", None),
    ("Niño", "NN", None),
    ("Peña", "PN", None),
    ("привет", "", None),
    ("ёжик", "", None),
    ("Ǆ", "", None),
    ("中文", "", None),
  ];
  for (input, primary, alt) in case_li {
    assert_eq!(
      double_metaphone(input),
      (String::from(primary), alt.map(String::from)),
      "{input}"
    );
  }
}

#[test]
fn daitch_mokotoff_matches_postgres_order() {
  type DaitchCase<'a> = (&'a str, &'a [[u8; 6]]);
  let case_li: [DaitchCase<'_>; 15] = [
    ("Augsburg", &[*b"054795"]),
    ("augsburg", &[*b"054795"]),
    ("Breuer", &[*b"791900"]),
    ("Freud", &[*b"793000"]),
    ("Halberstadt", &[*b"587943", *b"587433"]),
    ("Chernowitz", &[*b"596740", *b"496740"]),
    ("Berlin", &[*b"798600"]),
    ("BESST", &[*b"743000"]),
    (
      "CJC",
      &[
        *b"550000", *b"540000", *b"545000", *b"450000", *b"400000", *b"440000",
      ],
    ),
    ("Bąk", &[*b"765000", *b"750000"]),
    ("Müller", &[*b"689000"]),
    ("SCHTSCH", &[*b"200000"]),
    ("!!!", &[]),
    ("", &[]),
    ("\0Augsburg", &[]),
  ];
  for (input, expected) in case_li {
    assert_eq!(daitch_mokotoff(input), expected.to_vec(), "{input}");
  }

  let long_punct = "!".repeat(4096);
  assert!(daitch_mokotoff(&long_punct).is_empty());
}

#[test]
fn error_display_messages_match_postgres_wording() {
  assert_eq!(
    PhoneticErr::InputTooLong.to_string(),
    "argument exceeds the maximum length of 255 bytes"
  );
  assert_eq!(
    PhoneticErr::OutputTooLong.to_string(),
    "output exceeds the maximum length of 255 bytes"
  );
  assert_eq!(
    PhoneticErr::ZeroOutputLen.to_string(),
    "output cannot be empty string"
  );
}
