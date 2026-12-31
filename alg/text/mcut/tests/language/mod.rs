use aok::{OK, Void};
use log::info;
#[cfg(any(feature = "th", feature = "th-sm"))]
use mcut::Cutter;
#[cfg(any(feature = "zh", feature = "zh-sm", feature = "ja", feature = "ja-sm"))]
use mcut::detect_lang;
use mcut::{Cut, CutMode, Lang, Model};

use super::default_cutter;

#[cfg(any(feature = "zh", feature = "zh-sm"))]
#[test]
fn zh_acceptance_and_budget() -> Void {
  let cutter = default_cutter();
  let precise: Vec<&str> = cutter
    .cut("南京市长江大桥", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert_eq!(precise, vec!["南京市", "长江大桥"]);

  let full: Vec<&str> = cutter
    .cut("南京市长江大桥", CutMode::Full)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert!(full.contains(&"南京"));
  assert!(full.contains(&"南京市"));
  assert!(full.contains(&"市长"));
  assert!(full.contains(&"长江"));
  assert!(full.contains(&"长江大桥"));
  assert!(full.contains(&"大桥"));

  let search: Vec<&str> = cutter
    .cut("南京市长江大桥", CutMode::Search)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert_eq!(search, vec!["南京", "南京市", "长江", "大桥", "长江大桥"]);

  // Traditional Chinese acceptance & Taiwan/HK vocabulary checks.
  let zht_tech: Vec<&str> = cutter
    .cut("繁體中文搜尋引擎與人工智慧資料庫系統", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  for expected in ["繁體", "中文", "與", "人工智慧", "資料庫", "系統"] {
    assert!(
      zht_tech.contains(&expected),
      "missing Traditional Chinese term {expected} in {zht_tech:?}"
    );
  }
  assert!(
    zht_tech.contains(&"搜尋引擎") || (zht_tech.contains(&"搜尋") && zht_tech.contains(&"引擎")),
    "missing search engine term in {zht_tech:?}"
  );

  let zht_civic: Vec<&str> = cutter
    .cut("臺北市政府推動高速鐵路與自然語言處理技術", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  // The small model keeps the compound intact. The large model wins when both are enabled.
  #[cfg(feature = "zh")]
  let suffix = ["推動", "高速鐵路", "與", "自然語言", "處理", "技術"];
  #[cfg(not(feature = "zh"))]
  let suffix = ["推動", "高速鐵路", "與", "自然語言處理", "技術"];
  assert!(
    zht_civic.ends_with(&suffix),
    "unexpected civic term boundaries in {zht_civic:?}"
  );
  assert!(
    zht_civic.contains(&"臺北市政府")
      || zht_civic.contains(&"臺北市")
      || zht_civic.contains(&"臺北"),
    "missing Taipei term in {zht_civic:?}"
  );

  assert_eq!(detect_lang("繁體中文搜尋引擎"), Lang::Zh);

  // Modern Chinese & lexicalized compound checks (verified without manual word hardcoding).
  let moat_li: Vec<&str> = cutter
    .cut("企业的护城河是什么", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert!(
    moat_li.contains(&"护城河"),
    "unexpected moat cut: {moat_li:?}"
  );

  let moat_zht: Vec<&str> = cutter
    .cut("企業的護城河是什麼", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert!(
    moat_zht.contains(&"護城河"),
    "unexpected Traditional moat cut: {moat_zht:?}"
  );

  let modern_li: Vec<&str> = cutter
    .cut(
      "新能源汽车供应链、高性价比微服务、去中心化区块链与半导体光刻机",
      CutMode::Precise,
    )
    .into_iter()
    .map(|t| t.text)
    .collect();
  #[cfg(feature = "zh")]
  let service = ["微服务"];
  #[cfg(not(feature = "zh"))]
  let service = ["微", "服务"];
  let expected = ["新能源汽车", "供应链", "高性价比"]
    .into_iter()
    .chain(service)
    .chain(["去中心化", "区块链", "与", "半导体", "光刻机"]);
  assert!(
    modern_li.iter().copied().eq(expected),
    "unexpected modern term boundaries in {modern_li:?}"
  );

  #[cfg(feature = "zh")]
  {
    let size = mcut_zh::MODEL.len();
    let model = Model::from_slice(mcut_zh::MODEL)?;
    info!("zh lg model: {}", model.stat());
    assert!(size <= 4_500_000, "zh.mcut exceeds 4.5 MB: {size}");

    let bsky_li: Vec<&str> = cutter
      .cut(
        "这一届网友都说嘉豪很有松弛感，打工人面对草台班子，需要情绪价值也被视频硬控，逛小红书看脆友聊大模型、智能体和豆包还有青鳥行动",
        CutMode::Precise,
      )
      .into_iter()
      .map(|t| t.text)
      .collect();
    for expected in [
      "嘉豪",
      "松弛感",
      "打工人",
      "草台班子",
      "情绪价值",
      "硬控",
      "小红书",
      "脆友",
      "大模型",
      "智能体",
      "豆包",
      "青鳥",
    ] {
      assert!(
        bsky_li.contains(&expected),
        "missing contemporary term {expected} in {bsky_li:?}"
      );
    }
  }
  #[cfg(feature = "zh-sm")]
  {
    let size = mcut_zh_sm::MODEL.len();
    let model = Model::from_slice(mcut_zh_sm::MODEL)?;
    info!("zh sm model: {}", model.stat());
    assert!(size <= 1_600_000, "zh_sm.mcut exceeds 1.6 MB: {size}");
  }

  let zh_mixed: Vec<&str> = cutter
    .cut("Hello, 南京市 2026!", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert_eq!(zh_mixed, vec!["Hello", "南京市", "2026"]);
  OK
}

#[cfg(any(feature = "ja", feature = "ja-sm"))]
#[test]
fn ja_acceptance_and_budget() -> Void {
  let cutter = default_cutter();
  let precise: Vec<&str> = cutter
    .cut("日本語のテキストです", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert_eq!(precise, vec!["日本語", "の", "テキスト", "です"]);

  // Unknown Katakana run in Full mode stays intact instead of splitting per char.
  let katakana_full: Vec<&str> = cutter
    .cut("ギョプバペポ", CutMode::Full)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert_eq!(katakana_full, vec!["ギョプバペポ"]);

  // Known lexicon words following an OOV prefix in Full mode are never skipped.
  let oov_then_known: Vec<&str> = cutter
    .cut("ヴアイウエオテスト", CutMode::Full)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert!(
    oov_then_known.contains(&"テスト"),
    "skipped known word after OOV prefix: {oov_then_known:?}"
  );

  let auto_li: Vec<&str> = cutter
    .cut("Qdrantのコードで単体テスト", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert_eq!(
    auto_li,
    vec!["Qdrant", "の", "コード", "で", "単体", "テスト"]
  );

  // Pure Japanese sentence with common Kanji shared with Traditional Chinese must not trigger zh routing.
  let ja_kanji_sent = "東京都渋谷区の図書館で自然言語処理を研究する";
  assert_eq!(detect_lang(ja_kanji_sent), Lang::Ja);
  let ja_kanji_tok: Vec<&str> = cutter
    .cut(ja_kanji_sent, CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert!(ja_kanji_tok.contains(&"東京"), "{ja_kanji_tok:?}");
  assert!(ja_kanji_tok.contains(&"渋谷"), "{ja_kanji_tok:?}");
  assert!(ja_kanji_tok.contains(&"図書"), "{ja_kanji_tok:?}");
  assert!(ja_kanji_tok.contains(&"する"), "{ja_kanji_tok:?}");

  #[cfg(feature = "ja")]
  {
    let size = mcut_ja::MODEL.len();
    let model = Model::from_slice(mcut_ja::MODEL)?;
    info!("ja lg model: {}", model.stat());
    assert!(size <= 3_670_016, "ja.mcut exceeds 3.5 MiB: {size}");
  }
  #[cfg(feature = "ja-sm")]
  {
    let size = mcut_ja_sm::MODEL.len();
    let model = Model::from_slice(mcut_ja_sm::MODEL)?;
    info!("ja sm model: {}", model.stat());
    assert!(size <= 1_153_434, "ja_sm.mcut exceeds 1.1 MiB: {size}");
  }

  let ja_kanji: Vec<&str> = cutter
    .cut("東京、大阪、京都の旅行", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert!(ja_kanji.contains(&"東京"), "{ja_kanji:?}");
  assert!(ja_kanji.contains(&"大阪"), "{ja_kanji:?}");

  let multi_sent: Vec<&str> = cutter
    .cut(
      "今天去南京市长江大桥。明日は東京でテストします。",
      CutMode::Precise,
    )
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert!(multi_sent.contains(&"南京市"), "{multi_sent:?}");
  assert!(multi_sent.contains(&"长江大桥"), "{multi_sent:?}");
  assert!(multi_sent.contains(&"東京"), "{multi_sent:?}");
  assert!(multi_sent.contains(&"テスト"), "{multi_sent:?}");

  let zht_ja_en: Vec<&str> = cutter
    .cut(
      "繁體中文與日本語テスト及Rust 1.85混合搜尋引擎",
      CutMode::Precise,
    )
    .into_iter()
    .map(|t| t.text)
    .collect();
  for expected in ["繁體", "中文", "テスト", "Rust", "1.85", "混合"] {
    assert!(
      zht_ja_en.contains(&expected),
      "missing {expected} in {zht_ja_en:?}"
    );
  }
  assert!(
    zht_ja_en.contains(&"日本語") || zht_ja_en.contains(&"日本"),
    "missing Japanese term in {zht_ja_en:?}"
  );
  assert!(
    zht_ja_en.contains(&"搜尋引擎") || (zht_ja_en.contains(&"搜尋") && zht_ja_en.contains(&"引擎")),
    "missing search engine term in {zht_ja_en:?}"
  );

  let zh_ja_inline: Vec<&str> = cutter
    .cut("我喜欢看アニメ和漫画", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  assert!(zh_ja_inline.contains(&"喜欢"), "{zh_ja_inline:?}");
  assert!(zh_ja_inline.contains(&"アニメ"), "{zh_ja_inline:?}");
  OK
}

#[cfg(any(feature = "th", feature = "th-sm"))]
#[test]
fn th_acceptance_tcc_and_budget() -> Void {
  let cutter = default_cutter();
  let precise: Vec<&str> = cutter
    .cut("มาทำงานกันเถอะ", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  #[cfg(feature = "th")]
  assert_eq!(precise, vec!["มา", "ทำงาน", "กัน", "เถอะ"]);
  #[cfg(all(not(feature = "th"), feature = "th-sm"))]
  assert!(
    precise == ["มา", "ทำงาน", "กัน", "เถอะ"] || precise == ["มา", "ทำ", "งาน", "กัน", "เถอะ"],
    "unexpected th-sm segmentation: {precise:?}"
  );

  // Thai Character Cluster (TCC) prevents splitting inside combining marks/tone marks.
  let empty_th = Model::empty(Lang::Th);
  let tcc_cutter = Cutter::builder().with_model(empty_th).build();
  let tcc_li: Vec<&str> = tcc_cutter
    .cut("วันนี้ทดสอบที่นั่น", CutMode::Precise)
    .into_iter()
    .map(|t| t.text)
    .collect();
  for tok in &tcc_li {
    let first = tok.chars().next().expect("non-empty token");
    assert!(!matches!(
      first as u32,
      0x0E31 | 0x0E34..=0x0E3A | 0x0E47..=0x0E4E
    ));
  }

  #[cfg(feature = "th")]
  {
    let size = mcut_th::MODEL.len();
    let model = Model::from_slice(mcut_th::MODEL)?;
    info!("th lg model: {}", model.stat());
    assert!(size <= 2_500_000, "th.mcut exceeds 2.5 MB: {size}");
  }
  #[cfg(feature = "th-sm")]
  {
    let size = mcut_th_sm::MODEL.len();
    let model = Model::from_slice(mcut_th_sm::MODEL)?;
    info!("th sm model: {}", model.stat());
    assert!(size <= 1_600_000, "th_sm.mcut exceeds 1.6 MB: {size}");
  }
  OK
}
