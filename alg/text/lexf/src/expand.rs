//! Per-token expansion pipeline: normalize, classify, then fold and stem by script.

use crate::{
  LexConfig, Mode, Scratch,
  lang::{LangHint, token_lang},
  norm::{
    fold_ar_into, fold_diacritic_into, fold_umlaut_into, katakana_to_hiragana_into,
    normalize_surface_into, trad_to_simp_into,
  },
  num,
  script::Kind,
  seen::Seen,
  stem::{self, ar, cjk, el, ru},
};

/// Working buffers reused across script-specific folding and stemming.
#[derive(Debug, Default, Clone)]
pub(crate) struct Buf {
  fold: String,
  aux: String,
  stem: String,
  byte: Vec<u8>,
}

/// Bounded dedup sink wrapping [`Seen`] and the caller's emission callback.
struct Sink<'a, F> {
  seen: &'a mut Seen,
  emit: &'a mut F,
}

impl<F: FnMut(&str)> Sink<'_, F> {
  #[inline]
  fn push(&mut self, s: &str) {
    if self.seen.insert(s) {
      (self.emit)(s);
    }
  }

  #[inline]
  fn is_full(&self) -> bool {
    self.seen.is_full()
  }
}

/// Emits the distinct forms of `token` in order: surface, canonical folds, then stems.
pub(crate) fn run(token: &str, cfg: LexConfig, scratch: &mut Scratch, emit: &mut impl FnMut(&str)) {
  let token = token.trim();
  if token.is_empty() || cfg.max_form == 0 {
    return;
  }
  let Scratch { surface, buf, seen } = scratch;
  let meta = normalize_surface_into(token, surface);
  if surface.is_empty() {
    return;
  }
  seen.reset(cfg.max_form);
  let mut sink = Sink { seen, emit };
  sink.push(surface);
  if sink.is_full() {
    return;
  }

  let stem_on = cfg.mode == Mode::NormAndStem;
  let fold = &mut buf.fold;
  match meta.kind {
    Kind::Number => num::emit(surface, fold, &mut |s| sink.push(s)),
    Kind::Code => {
      if !meta.ascii && fold_diacritic_into(surface, fold) {
        sink.push(fold);
      }
    }
    Kind::Han => {
      if trad_to_simp_into(surface, fold) {
        sink.push(fold);
      }
    }
    Kind::Ja => {
      let has_hira = katakana_to_hiragana_into(surface, fold);
      if has_hira {
        sink.push(fold);
      }
      if stem_on && !sink.is_full() {
        cjk::emit_ja(surface, &mut |s| sink.push(s));
        if has_hira && !sink.is_full() {
          cjk::emit_ja(fold, &mut |s| sink.push(s));
        }
      }
    }
    Kind::Ko => {
      if stem_on {
        cjk::emit_ko(surface, &mut |s| sink.push(s));
      }
    }
    Kind::Ru => {
      if stem_on {
        ru::emit(surface, &mut buf.stem, &mut |s| sink.push(s));
      }
    }
    Kind::Ar => {
      let base = if fold_ar_into(surface, fold) {
        sink.push(fold);
        fold.as_str()
      } else {
        surface.as_str()
      };
      if stem_on && !sink.is_full() {
        ar::emit(base, &mut |s| sink.push(s));
      }
    }
    Kind::El => {
      let base = if fold_diacritic_into(surface, fold) {
        sink.push(fold);
        fold.as_str()
      } else {
        surface.as_str()
      };
      if stem_on && !sink.is_full() {
        el::emit(base, &mut |s| sink.push(s));
      }
    }
    Kind::Latin => latin(surface, meta.ascii, cfg.lang, stem_on, buf, &mut sink),
    Kind::Other => {}
  }
}

/// Latin pipeline: diacritic fold, German digraphs, hyphen join, then language stemming.
fn latin<F: FnMut(&str)>(
  surface: &str,
  ascii: bool,
  lang: LangHint,
  stem_on: bool,
  buf: &mut Buf,
  sink: &mut Sink<'_, F>,
) {
  let Buf {
    fold,
    aux,
    stem,
    byte,
  } = buf;
  let eff_lang = match lang {
    LangHint::Auto if ascii => LangHint::En,
    LangHint::Auto => token_lang(surface),
    explicit => explicit,
  };
  let base = if ascii || !fold_diacritic_into(surface, fold) {
    surface
  } else {
    sink.push(fold);
    fold.as_str()
  };
  if sink.is_full() {
    return;
  }
  if !ascii && eff_lang == LangHint::De && fold_umlaut_into(surface, aux) {
    sink.push(aux);
    if sink.is_full() {
      return;
    }
  }
  // Hyphenated words are never stemmed; 2-part compounds also emit the joined form.
  if let Some((head, tail)) = base.split_once('-') {
    if !head.is_empty() && !tail.is_empty() && !tail.contains('-') {
      aux.clear();
      aux.push_str(head);
      aux.push_str(tail);
      sink.push(aux);
    }
    return;
  }
  if stem_on {
    stem::latin(eff_lang, base, aux, stem, byte, &mut |s| sink.push(s));
  }
}
