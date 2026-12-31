use std::hint::black_box;

use charabia::Segment;
use jieba_rs::Jieba;
use mcut::{Cut, CutMode, Cutter, MCUT, Model};
use unicode_segmentation::UnicodeSegmentation;

use crate::corpus::{JA_DOC, MIXED_DOC, TH_DOC, ZH_DOC, ZH_SHORT, ZHT_DOC};

/// Benchmark scenario kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CaseKind {
  ZhShort,
  ZhDoc,
  ZhtDoc,
  ZhSearch,
  JaDoc,
  ThDoc,
  MixedDoc,
}

impl CaseKind {
  pub const ALL: &'static [Self] = &[
    Self::ZhShort,
    Self::ZhDoc,
    Self::ZhtDoc,
    Self::ZhSearch,
    Self::JaDoc,
    Self::ThDoc,
    Self::MixedDoc,
  ];

  const ZH: &'static [Self] = &[Self::ZhShort, Self::ZhDoc, Self::ZhtDoc, Self::ZhSearch];

  pub const fn id(self) -> &'static str {
    match self {
      Self::ZhShort => "zh_short",
      Self::ZhDoc => "zh_doc",
      Self::ZhtDoc => "zht_doc",
      Self::ZhSearch => "zh_search",
      Self::JaDoc => "ja_doc",
      Self::ThDoc => "th_doc",
      Self::MixedDoc => "mixed_doc",
    }
  }

  pub const fn input(self) -> &'static str {
    match self {
      Self::ZhShort => ZH_SHORT,
      Self::ZhDoc | Self::ZhSearch => ZH_DOC,
      Self::ZhtDoc => ZHT_DOC,
      Self::JaDoc => JA_DOC,
      Self::ThDoc => TH_DOC,
      Self::MixedDoc => MIXED_DOC,
    }
  }
}

/// Unified benchmark interface implemented by every tokenizer engine.
pub trait BenchEngine: Sized {
  const NAME: &'static str;
  const CASE_LI: &'static [CaseKind] = CaseKind::ALL;
  const SPEC: (&'static str, &'static [CaseKind]) = (Self::NAME, Self::CASE_LI);

  fn init() -> mcut::Result<Self>;

  fn run_case(&self, case: CaseKind) -> Option<usize>;
}

/// Single-language Chinese `mcut` run (touches only the embedded zh model).
pub struct McutZh;

impl BenchEngine for McutZh {
  const NAME: &'static str = "mcut-zh";
  const CASE_LI: &'static [CaseKind] = CaseKind::ZH;

  fn init() -> mcut::Result<Self> {
    let mut cnt = 0usize;
    MCUT.cut_each(black_box(ZH_SHORT), CutMode::Precise, |tok| {
      cnt += tok.text.len();
    });
    black_box(cnt);
    Ok(Self)
  }

  #[inline]
  fn run_case(&self, case: CaseKind) -> Option<usize> {
    match case {
      CaseKind::ZhShort | CaseKind::ZhDoc | CaseKind::ZhtDoc | CaseKind::ZhSearch => {
        McutStream.run_case(case)
      }
      CaseKind::JaDoc | CaseKind::ThDoc | CaseKind::MixedDoc => None,
    }
  }
}

/// Compact small-dictionary zero-allocation streaming `Cutter` (`mcut_zh_sm`, `mcut_ja_sm`, `mcut_th_sm`).
pub struct McutSm {
  cutter: Cutter<'static>,
}

impl BenchEngine for McutSm {
  const NAME: &'static str = "mcut-sm";

  fn init() -> mcut::Result<Self> {
    let cutter = Cutter::builder()
      .with_model(Model::from_slice(mcut_zh_sm::MODEL)?)
      .with_model(Model::from_slice(mcut_ja_sm::MODEL)?)
      .with_model(Model::from_slice(mcut_th_sm::MODEL)?)
      .build();
    for case in [
      CaseKind::ZhDoc,
      CaseKind::ZhtDoc,
      CaseKind::JaDoc,
      CaseKind::ThDoc,
    ] {
      let mut cnt = 0usize;
      cutter.cut_each(black_box(case.input()), CutMode::Precise, |tok| {
        cnt += tok.text.len();
      });
      black_box(cnt);
    }
    Ok(Self { cutter })
  }

  #[inline]
  fn run_case(&self, case: CaseKind) -> Option<usize> {
    let mode = if case == CaseKind::ZhSearch {
      CutMode::Search
    } else {
      CutMode::Precise
    };
    let mut sum = 0usize;
    self.cutter.cut_each(black_box(case.input()), mode, |tok| {
      sum = sum.wrapping_add(tok.end - tok.start);
      black_box(tok.text.as_ptr());
    });
    Some(sum)
  }
}

/// Zero-allocation streaming `mcut::MCUT.cut_each` (initializes zh + ja + th).
pub struct McutStream;

impl BenchEngine for McutStream {
  const NAME: &'static str = "mcut-stream";

  fn init() -> mcut::Result<Self> {
    // Trigger lazy init for zh, ja, and th models during init phase so init heap & RSS are measured.
    for case in [
      CaseKind::ZhDoc,
      CaseKind::ZhtDoc,
      CaseKind::JaDoc,
      CaseKind::ThDoc,
    ] {
      let mut cnt = 0usize;
      MCUT.cut_each(black_box(case.input()), CutMode::Precise, |tok| {
        cnt += tok.text.len();
      });
      black_box(cnt);
    }
    Ok(Self)
  }

  #[inline]
  fn run_case(&self, case: CaseKind) -> Option<usize> {
    let mode = if case == CaseKind::ZhSearch {
      CutMode::Search
    } else {
      CutMode::Precise
    };
    let mut sum = 0usize;
    MCUT.cut_each(black_box(case.input()), mode, |tok| {
      sum = sum.wrapping_add(tok.end - tok.start);
      black_box(tok.text.as_ptr());
    });
    Some(sum)
  }
}

/// Vector-returning `mcut::MCUT.cut` (ergonomic equivalent to `jieba.cut()`).
pub struct McutVec;

impl BenchEngine for McutVec {
  const NAME: &'static str = "mcut-vec";

  fn init() -> mcut::Result<Self> {
    let _ = McutStream::init()?;
    Ok(Self)
  }

  #[inline]
  fn run_case(&self, case: CaseKind) -> Option<usize> {
    let mode = if case == CaseKind::ZhSearch {
      CutMode::Search
    } else {
      CutMode::Precise
    };
    let tok_li = MCUT.cut(black_box(case.input()), mode);
    let len = tok_li.len();
    black_box(tok_li);
    Some(len)
  }
}

/// Chinese-only `jieba-rs` with HMM enabled.
pub struct JiebaEngine {
  inner: Jieba,
}

impl BenchEngine for JiebaEngine {
  const NAME: &'static str = "jieba-rs";
  const CASE_LI: &'static [CaseKind] = CaseKind::ZH;

  fn init() -> mcut::Result<Self> {
    let inner = Jieba::new();
    let warm = inner.cut(black_box(ZH_SHORT), true);
    black_box(warm);
    Ok(Self { inner })
  }

  #[inline]
  fn run_case(&self, case: CaseKind) -> Option<usize> {
    match case {
      CaseKind::ZhShort | CaseKind::ZhDoc | CaseKind::ZhtDoc => {
        let out = self.inner.cut(black_box(case.input()), true);
        let len = out.len();
        black_box(out);
        Some(len)
      }
      CaseKind::ZhSearch => {
        let out = self.inner.cut_for_search(black_box(case.input()), true);
        let len = out.len();
        black_box(out);
        Some(len)
      }
      CaseKind::JaDoc | CaseKind::ThDoc | CaseKind::MixedDoc => None,
    }
  }
}

/// Meilisearch `charabia` (chinese + thai + word scripts; Japanese disabled without lindera download).
pub struct CharabiaEngine;

impl BenchEngine for CharabiaEngine {
  const NAME: &'static str = "charabia";
  const CASE_LI: &'static [CaseKind] = &[
    CaseKind::ZhShort,
    CaseKind::ZhDoc,
    CaseKind::ZhtDoc,
    CaseKind::ThDoc,
    CaseKind::MixedDoc,
  ];

  fn init() -> mcut::Result<Self> {
    for text in [ZH_SHORT, ZHT_DOC, TH_DOC, MIXED_DOC] {
      let cnt = black_box(text).segment_str().count();
      black_box(cnt);
    }
    Ok(Self)
  }

  #[inline]
  fn run_case(&self, case: CaseKind) -> Option<usize> {
    match case {
      CaseKind::ZhSearch | CaseKind::JaDoc => None,
      CaseKind::ZhShort
      | CaseKind::ZhDoc
      | CaseKind::ZhtDoc
      | CaseKind::ThDoc
      | CaseKind::MixedDoc => {
        let mut cnt = 0usize;
        for tok in black_box(case.input()).segment_str() {
          cnt = cnt.wrapping_add(tok.len());
          black_box(tok.as_ptr());
        }
        Some(cnt)
      }
    }
  }
}

/// UAX#29 zero-dictionary baseline (`unicode-segmentation`).
pub struct UnicodeSegEngine;

impl BenchEngine for UnicodeSegEngine {
  const NAME: &'static str = "unicode-seg";
  const CASE_LI: &'static [CaseKind] = &[
    CaseKind::ZhShort,
    CaseKind::ZhDoc,
    CaseKind::ZhtDoc,
    CaseKind::JaDoc,
    CaseKind::ThDoc,
    CaseKind::MixedDoc,
  ];

  fn init() -> mcut::Result<Self> {
    let cnt = black_box(MIXED_DOC).unicode_words().count();
    black_box(cnt);
    Ok(Self)
  }

  #[inline]
  fn run_case(&self, case: CaseKind) -> Option<usize> {
    if case == CaseKind::ZhSearch {
      return None;
    }
    let mut cnt = 0usize;
    for w in black_box(case.input()).unicode_words() {
      cnt = cnt.wrapping_add(w.len());
      black_box(w.as_ptr());
    }
    Some(cnt)
  }
}
