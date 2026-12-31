use lexf::{LangHint, LexConfig, Mode, Scratch, detect_lang, expand};
use mcut::{Cut, CutMode, MCUT};

fn with_lang(lang: LangHint) -> LexConfig {
  LexConfig {
    lang,
    ..LexConfig::default()
  }
}

fn auto(token: &str) -> Vec<String> {
  expand(token, LexConfig::default())
}

fn has(form_li: &[String], want: &[&str]) {
  for w in want {
    assert!(form_li.iter().any(|f| f == w), "missing {w} in {form_li:?}");
  }
}

#[test]
fn cuting_cutting_and_english_lemma() {
  assert_eq!(auto("Cuting"), vec!["cuting", "cut", "cute"]);
  assert_eq!(auto("Cutting"), vec!["cutting", "cut"]);
  has(&auto("Studies"), &["studies", "study", "studi"]);
  has(&auto("Databases"), &["databases", "database", "databas"]);
  has(&auto("Cat’s"), &["cat's", "cat"]);

  // Regression: short possessives must never underflow Step 1a.
  assert_eq!(auto("s's"), vec!["s's", "s"]);
  assert_eq!(auto("s'"), vec!["s'"]);
  assert_eq!(auto("'s's"), vec!["'s's", "s's", "s"]);
  assert_eq!(auto("''cuting"), vec!["''cuting", "cuting", "cut", "cute"]);
  assert_eq!(auto("''skies"), vec!["''skies", "skies", "sky"]);
  assert_eq!(auto("''herring"), vec!["''herring", "herring"]);
  assert_eq!(auto("''a"), vec!["''a"]);
  has(&auto("'don't"), &["don't", "dont"]);
  has(&auto("can't"), &["cant"]);
  has(&auto("o'clock"), &["oclock"]);

  // `-eed` leaves Porter2 in charge (`speed` -> `speed`, never `spe`).
  assert_eq!(auto("speed"), vec!["speed"]);
  // Leading/trailing hyphen is not joined as a 2-part compound.
  assert_eq!(auto("-running"), vec!["-running"]);
  assert_eq!(auto("foo-"), vec!["foo-"]);
}

#[test]
fn porter2_snowball_edge() {
  // Marked `Y` is restored even when Step 0 shortens the word.
  has(&auto("yo's"), &["yo"]);
  assert!(auto("yo's").iter().all(|f| !f.contains('Y')));
  // Exceptional forms and Step 1a invariants must not be mangled by heuristics.
  assert_eq!(auto("skies"), vec!["skies", "sky"]);
  assert_eq!(auto("skis"), vec!["skis", "ski"]);
  assert_eq!(auto("dying"), vec!["dying", "die"]);
  assert_eq!(auto("lying"), vec!["lying", "lie"]);
  assert_eq!(auto("news"), vec!["news"]);
  assert_eq!(auto("andes"), vec!["andes"]);
  assert_eq!(auto("herring"), vec!["herring"]);
  assert_eq!(auto("inning"), vec!["inning"]);
  assert_eq!(auto("proceed"), vec!["proceed"]);
  // Leading apostrophe strips cleanly before exceptions, invariants, and heuristics.
  assert_eq!(auto("'skies"), vec!["'skies", "skies", "sky"]);
  assert_eq!(auto("'dying"), vec!["'dying", "dying", "die"]);
  assert_eq!(auto("'herring"), vec!["'herring", "herring"]);
  assert_eq!(auto("'cuting"), vec!["'cuting", "cuting", "cut", "cute"]);
  assert_eq!(
    auto("'studies"),
    vec!["'studies", "studies", "study", "studi"]
  );
  // `ization` (not `izational`) is the Step 2 rule.
  has(&auto("organization"), &["organ"]);
  has(&auto("organizational"), &["organiz"]);
  // Longest Step 2 suffix outside R1 blocks shorter matches (`rational` stays `ration`).
  has(&auto("rational"), &["ration"]);
}

#[test]
fn norm_edge_and_fold() {
  // Greek spacing/punctuation marks never fold to whitespace or punctuation pollution.
  assert_eq!(auto("\u{0384}"), vec!["\u{0384}"]);
  assert_eq!(auto("\u{037E}"), vec!["\u{037E}"]);
  assert_eq!(auto("κ\u{1FBD}ἄν"), vec!["κ\u{1FBD}ἄν", "κ\u{1FBD}αν"]);

  // Ignorable mark + whitespace trims cleanly to empty or trimmed surface.
  assert!(auto("\u{00AD}").is_empty());
  assert!(auto("\u{00AD} ").is_empty());
  assert_eq!(auto("\u{00AD} foo"), vec!["foo"]);

  // Stray halfwidth mark drops cleanly; `ﾜﾞ` composes to `ヷ`; `ẞ` folds to `ss`.
  assert!(auto("\u{FF9E}").is_empty());
  assert_eq!(auto("ﾜﾞ"), vec!["ヷ"]);
  assert_eq!(auto("STRAẞE"), vec!["straße", "strasse", "strass"]);

  // NFD German umlaut and Japanese voiced marks match NFC.
  assert_eq!(
    expand("Ha\u{0308}user", with_lang(LangHint::De)),
    expand("Häuser", with_lang(LangHint::De))
  );
  assert_eq!(auto("ハ\u{309A}ソコン"), vec!["パソコン", "ぱそこん"]);
  assert_eq!(auto("て\u{3099}した"), auto("でした"));
  assert_eq!(auto("たへ\u{3099}ました"), vec!["たべました", "たべ"]);
}

#[test]
fn lookup_across_generated_ranges() {
  // Adjacent keys on either side of every Traditional Chinese range boundary.
  assert_eq!(
    auto("擾攄糾紀諾謀闥陘"),
    vec!["擾攄糾紀諾謀闥陘", "扰摅纠纪诺谋闼陉"]
  );
  // The Portuguese cue must outweigh the Spanish accent heuristic.
  assert_eq!(detect_lang("já"), LangHint::Pt);
  assert_eq!(detect_lang("kann"), LangHint::De);
}

#[test]
fn multilingual_cjk_ru_ar_el_euro() {
  assert_eq!(auto("數據庫"), vec!["數據庫", "数据库"]);
  assert_eq!(auto("数据库"), vec!["数据库"]);

  // Japanese: halfwidth voiced marks, Katakana -> Hiragana, and stems for both scripts.
  assert_eq!(auto("ﾊﾟｿｺﾝ"), vec!["パソコン", "ぱそこん"]);
  assert_eq!(auto("データベース"), vec!["データベース", "でーたべーす"]);
  assert_eq!(auto("食べました"), vec!["食べました", "食べ"]);
  has(&auto("テストです"), &["てすとです", "テスト", "てすと"]);
  has(&auto("タベマス"), &["たべます", "たべ"]);
  // Rejecting a long suffix must not fall through to a shorter one inside it.
  assert_eq!(auto("みました"), vec!["みました"]);

  // Korean: particle stripping, no fallthrough from `으로` to `로`.
  assert_eq!(
    auto("데이터베이스를"),
    vec!["데이터베이스를", "데이터베이스"]
  );
  assert_eq!(auto("집으로"), vec!["집으로"]);

  // Russian: Snowball steps 1-4.
  assert_eq!(
    auto("программирование"),
    vec!["программирование", "программирован"]
  );
  has(&auto("серверов"), &["сервер"]);
  has(&auto("радостность"), &["радостн"]);
  has(&auto("идти"), &["идт"]);
  assert_eq!(auto("идут"), vec!["идут"]);

  // Arabic: alef/taa marbuta folding + prefix/suffix stripping.
  assert_eq!(auto("المَكتَبة"), vec!["المكتبة", "المكتبه", "مكتب"]);

  // Greek: accent/final-sigma folding, no fallthrough from `ετε` to `ε`.
  let el = auto("λόγος");
  has(&el, &["λογοσ"]);
  assert_eq!(el, auto("ΛΌΓΟΣ"));
  let el_gen = auto("λόγου");
  assert!(
    el.iter().any(|f| el_gen.contains(f)),
    "{el:?} vs {el_gen:?}"
  );
  has(&auto("ἀρχή"), &["αρχη"]);
  has(&auto("πόλεις"), &["πολ"]);
  assert_eq!(auto("έχετε"), vec!["έχετε", "εχετε"]);

  // European Latin languages.
  has(&auto("Café"), &["café", "cafe"]);
  has(
    &expand("Häuser", with_lang(LangHint::De)),
    &["häuser", "hauser", "haeuser", "haus"],
  );
  has(&expand("trinkst", with_lang(LangHint::De)), &["trink"]);
  assert_eq!(expand("kunst", with_lang(LangHint::De)), vec!["kunst"]);

  let fr_a = expand("qualité", with_lang(LangHint::Fr));
  let fr_b = expand("qualités", with_lang(LangHint::Fr));
  assert!(
    fr_a.iter().any(|f| fr_b.contains(f) && f == "qualit"),
    "{fr_a:?} vs {fr_b:?}"
  );
  has(&expand("finissons", with_lang(LangHint::Fr)), &["fin"]);
  has(&expand("remplissions", with_lang(LangHint::Fr)), &["rempl"]);
  let fr_dif_a = expand("différence", with_lang(LangHint::Fr));
  let fr_dif_b = expand("différences", with_lang(LangHint::Fr));
  assert!(
    fr_dif_a
      .iter()
      .any(|f| fr_dif_b.contains(f) && f == "differ"),
    "{fr_dif_a:?} vs {fr_dif_b:?}"
  );

  let es_a = expand("información", with_lang(LangHint::Es));
  let es_b = expand("informaciones", with_lang(LangHint::Es));
  assert!(
    es_a.iter().any(|f| es_b.contains(f) && f == "inform"),
    "{es_a:?} vs {es_b:?}"
  );
  let es_bal_a = expand("balance", with_lang(LangHint::Es));
  let es_bal_b = expand("balances", with_lang(LangHint::Es));
  assert!(
    es_bal_a.iter().any(|f| es_bal_b.contains(f) && f == "bal"),
    "{es_bal_a:?} vs {es_bal_b:?}"
  );
  has(&expand("comiendo", with_lang(LangHint::Es)), &["com"]);
  let es_dev_a = expand("programador", with_lang(LangHint::Es));
  let es_dev_b = expand("programadores", with_lang(LangHint::Es));
  assert!(
    es_dev_a
      .iter()
      .any(|f| es_dev_b.contains(f) && f == "program"),
    "{es_dev_a:?} vs {es_dev_b:?}"
  );

  has(&expand("informando", with_lang(LangHint::Pt)), &["inform"]);
  let pt_a = expand("informação", with_lang(LangHint::Pt));
  let pt_b = expand("informações", with_lang(LangHint::Pt));
  assert!(
    pt_a.iter().any(|f| pt_b.contains(f) && f == "inform"),
    "{pt_a:?} vs {pt_b:?}"
  );
  for (sg, pl, root) in [
    ("versão", "versões", "vers"),
    ("função", "funções", "fun"),
    ("solução", "soluções", "sol"),
  ] {
    let a = expand(sg, with_lang(LangHint::Pt));
    let b = expand(pl, with_lang(LangHint::Pt));
    assert!(
      a.iter().any(|f| b.contains(f) && f == root),
      "{a:?} vs {b:?}"
    );
  }
  let it_a = expand("libro", with_lang(LangHint::It));
  let it_b = expand("libri", with_lang(LangHint::It));
  assert!(
    it_a.iter().any(|f| it_b.contains(f) && f == "libr"),
    "{it_a:?} vs {it_b:?}"
  );
  has(
    &expand("mogelijkheden", with_lang(LangHint::Nl)),
    &["mogelijk"],
  );
  has(&expand("bilarna", with_lang(LangHint::Sv)), &["bil"]);

  assert_eq!(
    expand("İstanbul", with_lang(LangHint::Tr)),
    vec!["istanbul"]
  );
  has(&expand("evler", with_lang(LangHint::Tr)), &["ev"]);
  has(&expand("evlerde", with_lang(LangHint::Tr)), &["ev"]);
  has(&expand("kitaplarda", with_lang(LangHint::Tr)), &["kitap"]);

  // Auto skips German umlaut digraphs when token cues detect Turkish/Swedish.
  assert!(!auto("görüş").iter().any(|f| f == "goerues"));
  assert!(!auto("föråldrad").iter().any(|f| f == "foeraldrad"));

  // Latin tokens under a non-Latin hint still get English stems.
  has(&expand("Cuting", with_lang(LangHint::Zh)), &["cut", "cute"]);
}

#[test]
fn number_and_mode() {
  assert!(auto("").is_empty());
  assert!(auto("   \t ").is_empty());
  assert!(
    expand(
      "cut",
      LexConfig {
        max_form: 0,
        ..LexConfig::default()
      }
    )
    .is_empty()
  );

  assert_eq!(auto("-3.14"), vec!["-3.14"]);
  assert_eq!(auto("1,000.50"), vec!["1,000.50", "1000.50", "1000.5"]);
  assert_eq!(auto("-1,000.50"), vec!["-1,000.50", "-1000.50", "-1000.5"]);
  assert_eq!(auto("3.14"), vec!["3.14"]);
  assert_eq!(auto("10.0"), vec!["10.0", "10"]);
  assert_eq!(auto("10."), vec!["10.", "10"]);
  assert_eq!(auto("0.00"), vec!["0.00", "0"]);
  assert_eq!(auto("-0.00"), vec!["-0.00", "0"]);
  assert_eq!(auto("+0.00"), vec!["+0.00", "0"]);
  assert_eq!(auto("-0."), vec!["-0.", "0"]);
  assert_eq!(auto("-0.50"), vec!["-0.50", "-0.5"]);
  assert_eq!(auto("+.50"), vec!["+.50", "+.5"]);
  assert_eq!(auto("00.00"), vec!["00.00", "0"]);
  assert_eq!(auto(".0"), vec![".0", "0"]);
  assert_eq!(auto("-.0"), vec!["-.0", "0"]);
  assert_eq!(auto(".50"), vec![".50", ".5"]);
  assert_eq!(auto("-.50"), vec!["-.50", "-.5"]);

  // Decimal comma, versions, malformed grouping, and non-numeric punctuation stay intact.
  assert_eq!(auto("3,14"), vec!["3,14"]);
  assert_eq!(auto("0,125"), vec!["0,125"]);
  assert_eq!(auto("0,001"), vec!["0,001"]);
  assert_eq!(auto("-0,500"), vec!["-0,500"]);
  assert_eq!(auto("00,123"), vec!["00,123"]);
  assert_eq!(auto("1.2.0"), vec!["1.2.0"]);
  assert_eq!(auto("3.5/10"), vec!["3.5/10"]);
  assert_eq!(auto("1.5-10"), vec!["1.5-10"]);
  assert_eq!(auto("1.2:30"), vec!["1.2:30"]);
  assert_eq!(auto("1,000.50,00"), vec!["1,000.50,00"]);
  assert_eq!(auto("1234,567"), vec!["1234,567"]);

  // Fullwidth, Arabic-Indic, and Mathematical Bold digits fold to ASCII.
  assert_eq!(auto("２０２６"), vec!["2026"]);
  assert_eq!(auto("٢٠٢٦"), vec!["2026"]);
  assert_eq!(auto("𝟐𝟎𝟐𝟔"), vec!["2026"]);

  assert_eq!(auto("GPT-4o"), vec!["gpt-4o"]);
  assert_eq!(auto("e-mail"), vec!["e-mail", "email"]);
  assert_eq!(auto(" Cut "), auto("cut"));

  // Mode::Norm normalizes across scripts without stemming.
  let norm = LexConfig {
    mode: Mode::Norm,
    ..LexConfig::default()
  };
  assert_eq!(expand("Cuting", norm), vec!["cuting"]);
  assert_eq!(expand("數據庫", norm), vec!["數據庫", "数据库"]);
  assert_eq!(expand("テストです", norm), vec!["テストです", "てすとです"]);
  assert_eq!(expand("المَكتَبة", norm), vec!["المكتبة", "المكتبه"]);
  assert_eq!(expand("πόλεις", norm), vec!["πόλεισ", "πολεισ"]);
  assert_eq!(expand("e-mail", norm), vec!["e-mail", "email"]);
  assert_eq!(
    expand(
      "Häuser",
      LexConfig {
        lang: LangHint::De,
        mode: Mode::Norm,
        ..LexConfig::default()
      }
    ),
    vec!["häuser", "hauser", "haeuser"]
  );

  // `max_form` caps the output cleanly.
  assert_eq!(
    expand(
      "Cuting",
      LexConfig {
        max_form: 1,
        ..LexConfig::default()
      }
    ),
    vec!["cuting"]
  );
  assert_eq!(
    expand(
      "Cuting",
      LexConfig {
        max_form: 2,
        ..LexConfig::default()
      }
    )
    .len(),
    2
  );
}

#[test]
fn lang_code_and_detect() {
  assert_eq!(LangHint::from_code(" German "), Some(LangHint::De));
  assert_eq!(LangHint::from_code("JA"), Some(LangHint::Ja));
  assert_eq!(LangHint::from_code("xx"), None);

  assert_eq!(detect_lang("Die Häuser und der Wald"), LangHint::De);
  assert_eq!(detect_lang("Les bases de données"), LangHint::Fr);
  assert_eq!(detect_lang("c'est une belle journée"), LangHint::Fr);
  assert_eq!(detect_lang("Los datos y las tablas"), LangHint::Es);
  assert_eq!(detect_lang("dell'altro lato"), LangHint::It);
  assert_eq!(detect_lang("İle için"), LangHint::Tr);
  assert_eq!(detect_lang("also see documentation"), LangHint::En);
  assert_eq!(detect_lang("requests per second"), LangHint::En);
  assert_eq!(detect_lang("example.com"), LangHint::En);
  assert_eq!(detect_lang("non-blocking io"), LangHint::En);
  assert_eq!(detect_lang("async io error"), LangHint::En);
  assert_eq!(detect_lang("ci cd pipeline"), LangHint::En);
  assert_eq!(detect_lang("var count = 1"), LangHint::En);
  assert_eq!(detect_lang("num threads"), LangHint::En);
  assert_eq!(detect_lang("op code table"), LangHint::En);
  assert_eq!(detect_lang("high seas navigation"), LangHint::En);
  assert_ne!(detect_lang("si quieres puedes"), LangHint::It);
  assert_ne!(detect_lang("ja genau"), LangHint::Nl);
  assert_eq!(detect_lang("データ検索システム"), LangHint::Ja);
  assert_eq!(detect_lang("數據庫・系統"), LangHint::Zh);
  assert_eq!(detect_lang("데이터 검색"), LangHint::Ko);

  // Non-alphabetic tokens and unsupported scripts fall back to `Other`.
  assert_eq!(detect_lang("1234 !!"), LangHint::Other);
  assert_eq!(detect_lang("٢٠٢٦"), LangHint::Other);
  assert_eq!(detect_lang("؟؟؟"), LangHint::Other);
  assert_eq!(detect_lang(";;"), LangHint::Other);
  assert_eq!(detect_lang("नमस्ते दुनिया"), LangHint::Other);
  assert_eq!(detect_lang("สวัสดีครับ"), LangHint::Other);
  assert_eq!(detect_lang("שלום עולם"), LangHint::Other);
}

#[test]
fn mcut_search_integration() {
  let mut scratch = Scratch::new();
  let doc = "PostgreSQL Cuting state-of-the-art 數據庫 1,000.50";
  let cfg = with_lang(detect_lang(doc));
  let mut form_li = Vec::new();
  for tok in MCUT.cut(doc, CutMode::Search) {
    lexf::expand_each(tok.text, cfg, &mut scratch, |form| {
      form_li.push(form.to_owned());
    });
  }
  has(
    &form_li,
    &[
      "cuting",
      "cut",
      "state-of-the-art",
      "state",
      "art",
      "數據庫",
      "数据库",
      "1000.5",
    ],
  );
}
