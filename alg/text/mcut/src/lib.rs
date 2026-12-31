#![cfg_attr(docsrs, feature(doc_cfg))]
#![forbid(unsafe_code)]

mod cut;
mod cutter;
mod error;
mod format;
mod i18n;
mod mode;
mod plc;
mod script;
mod token;

pub use cut::{Cut, LangChain, LangCut, LangPack, NoLang, PlcLang, PrefixMatch};
pub use cutter::{Cutter, CutterBuilder};
pub use error::{Error, Result};
pub use format::{Model, ModelStat, OwnedModel, OwnedUserDict, UserDict};
pub use i18n::{Lang, detect_lang};
pub use mode::{CutMode, CutOption};
pub use plc::PlcSegmenter;
pub use token::{Token, TokenKind};

/// Ready-to-use global mixed-language cutter initialized lazily per language on first use.
#[cfg(feature = "global")]
#[cfg_attr(docsrs, doc(cfg(feature = "global")))]
pub static MCUT: Cutter<'static> = Cutter::new_const();

#[cfg(feature = "build")]
#[cfg_attr(docsrs, doc(cfg(feature = "build")))]
pub mod build_api {
  pub use crate::{
    format::{
      ModelDraft, encode_model,
      fst::{WordFst, build_fst, build_fst_iter},
      header::{
        DICT_BUCKET_COUNT, DICT_SLOT_COUNT, DICT_TIER_COUNT, DICT_WEIGHT_LEN, MAX_WORD_CHAR,
      },
      lut::TYPE_LUT_COUNT,
      trie::NgramKey,
    },
    plc::{
      feature::{CharType, char_type, dict_bucket, dict_slot, pack_type4},
      tcc::next_tcc_end,
    },
  };
}
