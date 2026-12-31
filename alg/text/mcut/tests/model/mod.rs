mod precise;
mod reference;
mod search;

use aok::{OK, Void};
use log::info;
use mcut::{
  Cut, CutMode, Cutter, Lang, Model, PlcSegmenter,
  build_api::{
    CharType, DICT_WEIGHT_LEN, MAX_WORD_CHAR, ModelDraft, NgramKey, TYPE_LUT_COUNT, WordFst,
    build_fst_iter, encode_model, pack_type4,
  },
};
use reference::Reference;

#[test]
fn build_hybrid_fst_compactness_and_ring_equivalence() -> Void {
  // Verify Hybrid FST fast nodes (>= 8 edges) + BMP Root-Jump table + non-BMP fallback.
  let mut fst_word_li = Vec::new();
  for b in 0x30u8..=0x7Au8 {
    if b.is_ascii_alphanumeric() {
      let mut w = String::from("a");
      w.push(b as char);
      fst_word_li.push(w);
    }
  }
  for cp in 0x4E00u32..0x4E50u32 {
    if let Some(ch) = char::from_u32(cp) {
      let mut w = String::from("中");
      w.push(ch);
      fst_word_li.push(w);
    }
  }
  fst_word_li.push("🚀飛".to_owned());
  let fst_byte = build_fst_iter(fst_word_li.iter().map(String::as_bytes))?;
  let fst = WordFst::from_slice(&fst_byte)?;
  for w in &fst_word_li {
    assert!(fst.contains(w), "missing in hybrid fst: {w}");
  }
  assert!(!fst.contains("不存在"));
  assert!(!fst.contains("a!"));
  assert!(!fst.contains("🚀"));
  let mut prefix_li = Vec::new();
  fst.for_each_prefix("aB00", 0, |end, _| prefix_li.push(&"aB00"[..end]));
  assert_eq!(prefix_li, vec!["aB"]);
  let mut non_bmp_prefix = Vec::new();
  fst.for_each_prefix("🚀飛彈", 0, |end, _| {
    non_bmp_prefix.push(&"🚀飛彈"[..end])
  });
  assert_eq!(non_bmp_prefix, vec!["🚀飛"]);

  // Build a 50k-word (2-tier) + 30k-ngram synthetic model and verify compactness & roundtrip.
  let mut word_li = Vec::with_capacity(50_000);
  for i in 0..50_000u32 {
    let c0 = char::from_u32(0x4E00 + (i % 500)).expect("han");
    let c1 = char::from_u32(0x4E00 + ((i / 500) % 100)).expect("han");
    let c2 = char::from_u32(0x4E00 + ((i * 7) % 100)).expect("han");
    let mut s = String::with_capacity(9);
    s.push(c0);
    s.push(c1);
    s.push(c2);
    let tier = if i % 3 == 0 { 2 } else { 1 };
    word_li.push((s, tier));
  }

  let mut ngram_li = Vec::with_capacity(30_000);
  for i in 0..25_000u32 {
    let c0 = char::from_u32(0x4E00 + (i % 400)).expect("han");
    let c1 = char::from_u32(0x4E00 + ((i / 400) % 120)).expect("han");
    let w = [((i % 100) as i8) + 1, -(((i % 80) as i8) + 1), 5];
    ngram_li.push((NgramKey::Bi(c0, c1), w));
  }
  for i in 0..5_000u32 {
    let c0 = char::from_u32(0x4E00 + (i % 200)).expect("han");
    let c1 = char::from_u32(0x4E00 + ((i / 200) % 50)).expect("han");
    let c2 = char::from_u32(0x4E00 + ((i * 3) % 50)).expect("han");
    let w = [((i % 60) as i8) + 2, -(((i % 50) as i8) + 1), 0];
    ngram_li.push((NgramKey::Tri(c0, c1, c2), w));
  }

  let mut type_lut = [0i16; TYPE_LUT_COUNT];
  type_lut[pack_type4(CharType::Han, CharType::Han, CharType::Han, CharType::Han)] = -12;
  type_lut[pack_type4(CharType::Other, CharType::Han, CharType::Han, CharType::Han)] = -7;
  type_lut[pack_type4(CharType::Han, CharType::Han, CharType::Han, CharType::Other)] = -5;
  type_lut[pack_type4(
    CharType::Other,
    CharType::Han,
    CharType::Han,
    CharType::Other,
  )] = -3;

  let draft = ModelDraft {
    lang: Lang::Zh,
    use_tcc: false,
    max_word_char: MAX_WORD_CHAR as u8,
    bias: -10,
    search_threshold: -25,
    scale_x100: 1000,
    dict_weight: [
      8, 8, -10, 10, 10, -12, 12, 12, -14, 14, 14, -16, 16, 16, -18, 12, 12, -18, 15, 15, -24, 18,
      18, -30, 20, 20, -28, 22, 22, -32,
    ],
    type_lut,
    uni_li: vec![('\u{4E00}', [4, 12, -8, 2]), ('🚀', [2, 6, -4, 1])],
    ngram_li,
    word_li,
  };

  let blob = encode_model(&draft)?;
  let model = Model::from_slice(&blob)?;
  info!("50k-word + 30k-ngram synthetic model: {}", model.stat());
  assert!(
    blob.len() < 2_200_000,
    "50k+30k fused model exceeded 2.2 MB: {} bytes",
    blob.len()
  );

  // Verify both general PLC streaming and Cutter pure-Han fast path match naive scorer bit-for-bit.
  let reference = Reference::new(&draft);
  let seg = PlcSegmenter::new(model, None);
  let cutter = Cutter::builder().with_model(model).build();
  for len in [
    0usize, 1, 2, 3, 31, 32, 62, 63, 64, 65, 66, 103, 104, 105, 106, 126, 127, 128, 129, 130, 300,
  ] {
    let mut text = String::new();
    for k in 0..len {
      text.push(char::from_u32(0x4E00 + ((k as u32 * 13) % 450)).expect("han"));
    }
    let score = reference.score(&text);
    let naive = precise::cut(&text, &score);
    let mut streamed = Vec::new();
    seg.cut_each(&text, CutMode::Precise, |t| {
      streamed.push(t.text.to_owned())
    });
    assert_eq!(streamed, naive, "block-simd mismatch at len={len}");

    let mut han_fast = Vec::new();
    cutter.cut_each(&text, CutMode::Precise, |t| {
      han_fast.push(t.text.to_owned())
    });
    assert_eq!(han_fast, naive, "han-fast mismatch at len={len}");

    let mut seg_search = Vec::new();
    seg.cut_each(&text, CutMode::Search, |t| {
      seg_search.push(t.text.to_owned())
    });
    let mut han_search = Vec::new();
    cutter.cut_each(&text, CutMode::Search, |t| {
      han_search.push(t.text.to_owned())
    });
    assert_eq!(
      han_search, seg_search,
      "han-search vs plc-search mismatch at len={len}"
    );
    let naive_search = search::cut(&text, &score, &reference);
    assert_eq!(
      han_search, naive_search,
      "han-search vs naive mismatch at len={len}"
    );
  }

  // Verify OOV weak-boundary fallback in Search mode (both PlcSegmenter and pure-Han Cutter).
  let oov_draft = ModelDraft {
    lang: Lang::Zh,
    use_tcc: false,
    max_word_char: MAX_WORD_CHAR as u8,
    bias: -40,
    search_threshold: -20,
    scale_x100: 1000,
    dict_weight: [0; DICT_WEIGHT_LEN],
    type_lut: [0; TYPE_LUT_COUNT],
    uni_li: vec![],
    ngram_li: vec![(NgramKey::Tri('量', '子', '计'), [25, 0, 0])],
    word_li: vec![],
  };
  let oov_blob = encode_model(&oov_draft)?;
  let oov_model = Model::from_slice(&oov_blob)?;
  let oov_seg = PlcSegmenter::new(oov_model, None);
  let mut search_out = Vec::new();
  oov_seg.cut_each("量子计X", CutMode::Search, |t| {
    search_out.push(t.text.to_owned())
  });
  assert_eq!(search_out, vec!["量子", "计X", "量子计X"]);

  let oov_cutter = Cutter::builder().with_model(oov_model).build();
  let mut han_oov_short = Vec::new();
  oov_cutter.cut_each("量子计算", CutMode::Search, |t| {
    han_oov_short.push(t.text.to_owned())
  });
  assert_eq!(han_oov_short, vec!["量子", "计算", "量子计算"]);
  let mut long_han = "中".repeat(70);
  long_han.push_str("量子计算");
  let mut long_seg = Vec::new();
  oov_seg.cut_each(&long_han, CutMode::Search, |t| {
    long_seg.push(t.text.to_owned())
  });
  let mut long_cutter = Vec::new();
  oov_cutter.cut_each(&long_han, CutMode::Search, |t| {
    long_cutter.push(t.text.to_owned())
  });
  assert_eq!(long_cutter, long_seg);

  OK
}

#[test]
fn fst_roundtrips_dense_single_byte_edges() -> Void {
  let word_li: Vec<String> = ('0'..='z')
    .filter(|ch| ch.is_ascii())
    .map(|ch| ch.to_string())
    .collect();
  let fst_byte = build_fst_iter(word_li.iter().map(String::as_bytes))?;
  let fst = WordFst::from_slice(&fst_byte)?;
  for word in &word_li {
    assert!(fst.contains(word), "missing dense single-byte word: {word}");
  }
  OK
}
