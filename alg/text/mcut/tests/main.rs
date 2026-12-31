#[cfg(any(
  feature = "zh",
  feature = "ja",
  feature = "th",
  feature = "zh-sm",
  feature = "ja-sm",
  feature = "th-sm",
))]
mod language;
#[cfg(feature = "build")]
mod model;

use aok::{OK, Void};
use ctor::ctor;
use log_init::init;
#[cfg(feature = "global")]
use mcut::MCUT;
use mcut::{
  Cut, CutMode, CutOption, Cutter, Error, Lang, LangCut, Model, OwnedModel, OwnedUserDict, PlcLang,
  Token, TokenKind, UserDict, detect_lang,
};

#[ctor(unsafe)]
fn _log_init() {
  init();
}

fn default_cutter() -> Cutter<'static> {
  #[cfg(feature = "global")]
  {
    MCUT
  }
  #[cfg(not(feature = "global"))]
  {
    Cutter::default()
  }
}

fn assert_offset_invariant(text: &str, mode: CutMode, keep_separator: bool) {
  let tok_li = default_cutter().cut(
    text,
    CutOption {
      mode,
      keep_separator,
    },
  );
  for tok in tok_li {
    assert_eq!(&text[tok.start..tok.end], tok.text);
  }
}

#[test]
fn empty_whitespace_punct_and_offset() -> Void {
  for s in ["", "   \t\n ", "！？，。...", "Hello, 世界 12345!"] {
    for &mode in CutMode::ALL {
      assert_offset_invariant(s, mode, false);
      assert_offset_invariant(s, mode, true);
    }
  }
  let cutter = default_cutter();
  assert!(cutter.cut("", CutMode::Precise).is_empty());
  assert!(cutter.cut("   ", CutMode::Precise).is_empty());
  OK
}

#[cfg(feature = "global")]
#[test]
fn global_mcut_smoke() -> Void {
  let tok_li: Vec<&str> = MCUT
    .cut(
      "Hello, Rust-2026 世界!",
      CutOption::precise().with_separator(),
    )
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert!(tok_li.contains(&"Hello"));
  assert!(tok_li.contains(&"Rust-2026"));
  assert!(tok_li.contains(&","));
  assert!(tok_li.contains(&"!"));
  OK
}

#[test]
fn word_lang_and_number() -> Void {
  let cutter = default_cutter();

  let ko_li: Vec<&str> = cutter
    .cut("한국어 텍스트입니다", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert_eq!(ko_li, vec!["한국어", "텍스트입니다"]);

  let en_precise: Vec<&str> = cutter
    .cut("don't state-of-the-art", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert_eq!(en_precise, vec!["don't", "state-of-the-art"]);

  let en_full: Vec<&str> = cutter
    .cut("don't state-of-the-art", CutMode::Full)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert_eq!(en_full, vec!["don", "t", "state", "of", "the", "art"]);

  let ru_li: Vec<&str> = cutter
    .cut("Привет мир 42", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert_eq!(ru_li, vec!["Привет", "мир", "42"]);

  let ar_li: Vec<&str> = cutter
    .cut("مرحبا بالعالم 2026", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert_eq!(ar_li, vec!["مرحبا", "بالعالم", "2026"]);

  let tok_li = cutter.cut("rust 2026!", CutOption::precise().with_separator());
  assert_eq!(tok_li.len(), 4);
  assert_eq!(tok_li[0].kind, TokenKind::Word);
  assert_eq!(tok_li[1].kind, TokenKind::Space);
  assert_eq!(tok_li[2].kind, TokenKind::Number);
  assert_eq!(tok_li[2].text, "2026");
  assert_eq!(tok_li[3].kind, TokenKind::Punct);
  OK
}

#[test]
fn detect_lang_smoke() -> Void {
  assert_eq!(detect_lang("南京市长江大桥"), Lang::Zh);
  assert_eq!(detect_lang("日本語のテキスト"), Lang::Ja);
  assert_eq!(detect_lang("한국어"), Lang::Ko);
  assert_eq!(detect_lang("ภาษาไทย"), Lang::Th);
  assert_eq!(detect_lang("Привет"), Lang::Ru);
  assert_eq!(detect_lang("مرحبا"), Lang::Ar);
  assert_eq!(detect_lang("hello"), Lang::En);
  assert_eq!(
    detect_lang("我们今天讨论一下在中文文档里出现ありがとう的情况，请确认这样是否依然识别为中文。"),
    Lang::Zh
  );
  OK
}

#[test]
fn mixed_alphanum_script_and_overlay() -> Void {
  let cutter = default_cutter();
  let tech = "Rust 1.85支持UTF-8、GPT-4o和i18n，v1.20.3性能提升3.5倍！1,000,000和2026年 foo_bar по-русски 32-bit";
  let search_text = "PostgreSQL parseJSONData my_CamelCase -3.14 1,000.50 state-of-the-art";
  let search_tok: Vec<&str> = cutter
    .cut(search_text, CutMode::Search)
    .into_iter()
    .map(|t| t.text)
    .collect();
  for expected in [
    "PostgreSQL",
    "Postgre",
    "SQL",
    "parseJSONData",
    "parse",
    "JSON",
    "Data",
    "my_CamelCase",
    "my",
    "CamelCase",
    "Camel",
    "Case",
    "3.14",
    "1,000.50",
    "state-of-the-art",
    "state",
    "art",
  ] {
    assert!(
      search_tok.contains(&expected),
      "missing {expected} in {search_tok:?}"
    );
  }
  let precise_tok = cutter.cut(tech, CutMode::Precise);
  let precise: Vec<&str> = precise_tok.iter().map(|t| t.text).collect();
  for win in [
    "Rust",
    "1.85",
    "UTF-8",
    "GPT-4o",
    "i18n",
    "v1.20.3",
    "3.5",
    "1,000,000",
    "2026",
    "年",
    "foo_bar",
    "по-русски",
    "32-bit",
  ] {
    assert!(precise.contains(&win), "missing {win} in {precise:?}");
  }
  assert!(
    precise_tok
      .iter()
      .any(|t| t.text == "1.85" && t.kind == TokenKind::Number)
  );
  assert!(
    precise_tok
      .iter()
      .any(|t| t.text == "1,000,000" && t.kind == TokenKind::Number)
  );
  assert!(
    precise_tok
      .iter()
      .any(|t| t.text == "UTF-8" && t.kind == TokenKind::Word)
  );
  assert!(
    precise_tok
      .iter()
      .any(|t| t.text == "v1.20.3" && t.kind == TokenKind::Word)
  );

  let full_li: Vec<&str> = cutter
    .cut("UTF-8 v1.20.3 foo_bar", CutMode::Full)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert!(full_li.contains(&"UTF"));
  assert!(full_li.contains(&"8"));
  assert!(full_li.contains(&"foo"));
  assert!(full_li.contains(&"bar"));

  let wide: Vec<&str> = cutter
    .cut("ＡＩ技術 ﾊﾟｿｺﾝ cafe\u{0301} αβγ שלום नमस्ते", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert!(wide.contains(&"ＡＩ"));
  assert!(wide.contains(&"ﾊﾟｿｺﾝ"));
  assert!(wide.contains(&"cafe\u{0301}"));
  assert!(wide.contains(&"αβγ"));
  assert!(wide.contains(&"שלום"));
  assert!(wide.contains(&"नमस्ते"));

  let seven = "中文123、日本語テスト、한국어、Rust-2026、มาทำงาน、по-русски、مرحبا 3.14!";
  for &mode in CutMode::ALL {
    assert_offset_invariant(seven, mode, false);
    assert_offset_invariant(seven, mode, true);
  }
  let seven_word_li: Vec<&str> = cutter
    .cut(seven, CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  for expected in ["한국어", "Rust-2026", "по-русски", "مرحبا", "3.14"] {
    assert!(
      seven_word_li.contains(&expected),
      "missing {expected} in {seven_word_li:?}"
    );
  }

  for s in ["\u{0301}abc", "\u{0301}", "   \u{0301}abc", "مَرْحَبًا"] {
    for &mode in CutMode::ALL {
      assert_offset_invariant(s, mode, false);
      assert_offset_invariant(s, mode, true);
    }
  }
  let lead_mark_li: Vec<&str> = cutter
    .cut("\u{0301}abc", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert_eq!(lead_mark_li, vec!["abc"]);
  let ar_diacritic_li: Vec<&str> = cutter
    .cut("مَرْحَبًا", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert_eq!(ar_diacritic_li, vec!["مَرْحَبًا"]);
  let cross_en_ru: Vec<&str> = cutter
    .cut("Hello世界 2026年 English-Русский", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  for expected in ["Hello", "2026", "English", "Русский"] {
    assert!(
      cross_en_ru.contains(&expected),
      "missing {expected} in {cross_en_ru:?}"
    );
  }

  let owned_ud = OwnedUserDict::from_word_li(["Rust语言", "GPT-4o模型", "C++"])?;
  let ud = UserDict::from_slice(owned_ud.as_slice())?;
  let auto_ud = Cutter::builder().with_user_dict(ud).build();
  let auto_p: Vec<&str> = auto_ud
    .cut("使用Rust语言和GPT-4o模型写C++程序", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert!(auto_p.contains(&"Rust语言"), "{auto_p:?}");
  assert!(auto_p.contains(&"GPT-4o模型"), "{auto_p:?}");
  assert!(auto_p.contains(&"C++"), "{auto_p:?}");

  for &mode in CutMode::ALL {
    let sep_tok_li = auto_ud.cut(
      "用C++、Rust语言!",
      CutOption {
        mode,
        keep_separator: true,
      },
    );
    for tok in &sep_tok_li {
      assert_eq!(&"用C++、Rust语言!"[tok.start..tok.end], tok.text);
    }
    let sep_text_li: Vec<&str> = sep_tok_li.iter().map(|t| t.text).collect();
    assert!(sep_text_li.contains(&"C++"), "{sep_text_li:?}");
    assert!(sep_text_li.contains(&"、"), "{sep_text_li:?}");
    assert!(sep_text_li.contains(&"!"), "{sep_text_li:?}");
    assert!(!sep_text_li.contains(&"++"), "{sep_text_li:?}");
  }

  #[cfg(all(
    any(feature = "zh", feature = "zh-sm"),
    any(feature = "ja", feature = "ja-sm")
  ))]
  {
    // Mixed UserDict overlay preserves per-sentence CJK hint without bleeding across sentence boundaries.
    let cross_ud_sent: Vec<&str> = auto_ud
      .cut("南京市长江大桥。東京都C++は日本語です", CutMode::Precise)
      .into_iter()
      .map(|t| t.text)
      .collect();
    assert!(cross_ud_sent.contains(&"南京市"), "{cross_ud_sent:?}");
    assert!(cross_ud_sent.contains(&"长江大桥"), "{cross_ud_sent:?}");
    assert!(cross_ud_sent.contains(&"東京"), "{cross_ud_sent:?}");
    assert!(cross_ud_sent.contains(&"C++"), "{cross_ud_sent:?}");
  }

  let auto_s: Vec<&str> = auto_ud
    .cut("使用Rust语言", CutMode::Search)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert!(auto_s.contains(&"Rust"), "{auto_s:?}");
  #[cfg(any(feature = "zh", feature = "zh-sm"))]
  assert!(auto_s.contains(&"语言"), "{auto_s:?}");
  assert!(auto_s.contains(&"Rust语言"), "{auto_s:?}");

  OK
}

struct LaoCut;

impl LangCut for LaoCut {
  fn matches(&self, ch: char) -> bool {
    matches!(ch as u32, 0x0E80..=0x0EFF)
  }

  fn cut_run<'a, F: FnMut(Token<'a>)>(&self, run: &'a str, mode: CutMode, mut emit: F) {
    if mode == CutMode::Full {
      for (pos, ch) in run.char_indices() {
        emit(Token::word(run, pos, pos + ch.len_utf8()));
      }
      return;
    }
    // Split every two Lao characters cleanly for test verification.
    let mut start = 0usize;
    let mut count = 0usize;
    for (pos, ch) in run.char_indices() {
      count += 1;
      if count == 2 {
        let end = pos + ch.len_utf8();
        emit(Token::word(run, start, end));
        start = end;
        count = 0;
      }
    }
    if start < run.len() {
      emit(Token::word(run, start, run.len()));
    }
  }
}

#[test]
fn pluggable_custom_lang_and_pack() -> Void {
  let mixed = "Hello ສະບາຍດີ 世界!";
  let ext = Cutter::builder().with_lang(LaoCut).build();
  let tok_li = ext.cut(mixed, CutOption::precise().with_separator());
  for tok in &tok_li {
    assert_eq!(&mixed[tok.start..tok.end], tok.text);
  }
  let text_li: Vec<&str> = tok_li.iter().map(|t| t.text).collect();
  assert!(text_li.contains(&"Hello"));
  assert!(text_li.contains(&"ສະ"));
  assert!(text_li.contains(&"ບາ"));
  assert!(text_li.contains(&"ຍດ"));
  assert!(text_li.contains(&"ີ"));
  assert!(text_li.contains(&"!"));

  // Slice/Vec LangPack and PlcLang helper integration.
  let pack = vec![PlcLang::new(Model::empty(Lang::En), None, |ch| {
    matches!(ch as u32, 0x1000..=0x109F)
  })];
  let my_cutter = Cutter::builder().with_lang_pack(pack).build();
  let mm = "Rust မြန်မာ 2026";
  let mm_tok = my_cutter.cut(mm, CutMode::Precise);
  for tok in &mm_tok {
    assert_eq!(&mm[tok.start..tok.end], tok.text);
  }
  assert!(mm_tok.iter().any(|t| t.text == "Rust"));
  assert!(mm_tok.iter().any(|t| t.text == "2026"));

  OK
}

#[test]
fn invalid_model_and_mdict_rejected_safely() -> Void {
  assert!(matches!(
    Model::from_slice(&[0u8; 10]),
    Err(Error::InvalidModel { .. })
  ));
  let mut bad = [0u8; 64];
  bad[0..4].copy_from_slice(b"NOPE");
  assert!(matches!(
    Model::from_slice(&bad),
    Err(Error::InvalidModel { .. })
  ));
  let owned_err = OwnedModel::from_vec(vec![1, 2, 3, 4]);
  assert!(matches!(owned_err, Err(Error::InvalidModel { .. })));

  // .mdict validation & empty roundtrip.
  let empty_dict = OwnedUserDict::from_text("")?;
  assert!(empty_dict.is_empty());
  assert_eq!(empty_dict.as_slice().len(), 32);
  let empty_view = UserDict::from_slice(empty_dict.as_slice())?;
  assert!(empty_view.is_empty());

  let mut corrupt_dict = empty_dict.into_vec();
  corrupt_dict[8] = 1; // tamper word_count without updating checksum
  assert!(matches!(
    UserDict::from_slice(&corrupt_dict),
    Err(Error::InvalidModel { .. })
  ));
  assert!(matches!(
    UserDict::from_slice(&[0u8; 8]),
    Err(Error::InvalidModel { .. })
  ));
  assert!(matches!(
    OwnedUserDict::from_vec(vec![0u8; 32]),
    Err(Error::InvalidModel { .. })
  ));
  OK
}

#[test]
fn mdict_hard_overlay_without_embed() -> Void {
  let owned = OwnedUserDict::from_text("# comment\n量子计算机\t100\nRust语言\n")?;
  let mdict_byte = owned.into_vec();
  let ud = UserDict::from_slice(&mdict_byte)?;
  assert_eq!(ud.word_count(), 2);

  let empty_zh = Model::empty(Lang::Zh);
  let cutter = Cutter::builder()
    .with_model(empty_zh)
    .with_user_dict(ud)
    .build();

  let word_li: Vec<&str> = cutter
    .cut("买量子计算机用Rust语言", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert!(word_li.contains(&"量子计算机"));
  assert!(word_li.contains(&"Rust语言"));
  OK
}
