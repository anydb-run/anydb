//! Parsing of `#[hio::main(...)]` / `#[hio::test(...)]` attribute arguments.

use super::{LexTok, ParseErr, TokKind, flatten_none_group, unwrap_none_ref};

/// Execution mode configured by `mode = "..."`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum ExecMode {
  /// Single coordinator core (`Runtime`) driving the future once.
  #[default]
  Master,
  /// Symmetric multi-core execution via `run_each`.
  Each,
}

/// Core target specification configured by `core_cnt = ...`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum CoreSpec {
  /// Core count omitted; expansion defaults to a single core.
  #[default]
  Default,
  /// Explicit positive core count.
  Count(usize),
  /// All allowed logical CPUs reported by topology.
  All,
  /// Performance cores (`CoreKind::Perf`).
  PerfCore,
}

/// Parsed `#[hio::main(...)]` / `#[hio::test(...)]` attribute configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AttrCfg {
  /// Core count or selection class.
  pub core_spec: CoreSpec,
  /// Master vs symmetric per-core mode.
  pub mode: ExecMode,
  /// Whether `#[hio::test(mock = true)]` selects deterministic `hio_mock`.
  pub mock: bool,
  /// Optional renamed `hio` crate identifier (`crate = my_hio`).
  pub crate_name: Option<String>,
}

impl Default for AttrCfg {
  fn default() -> Self {
    Self {
      core_spec: CoreSpec::Default,
      mode: ExecMode::Master,
      mock: false,
      crate_name: None,
    }
  }
}

/// Names rejected by `proc_macro::Ident::new` / `Ident::new_raw` (they would panic during expansion).
const RESERVED_IDENT_LI: [&str; 4] = ["self", "super", "crate", "_"];

/// Checks whether a bare (unprefixed) identifier is one of the reserved names.
fn is_reserved_ident(name: &str) -> bool {
  RESERVED_IDENT_LI.contains(&name)
}

/// Extracts string literal contents from regular `"..."` or raw `r#"..."#` literal syntax.
fn parse_str_lit<S: Clone, R>(tok: &LexTok<S, R>) -> Result<String, ParseErr<S>> {
  let tok = unwrap_none_ref(tok);
  let TokKind::Lit(raw) = &tok.kind else {
    return Err(ParseErr::new(tok.span.clone(), "expected a string literal"));
  };
  if let Some(inner) = raw.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
    let mut out = String::with_capacity(inner.len());
    let mut char_iter = inner.chars();
    while let Some(ch) = char_iter.next() {
      if ch != '\\' {
        out.push(ch);
        continue;
      }
      match char_iter.next() {
        Some('"') => out.push('"'),
        Some('\\') => out.push('\\'),
        Some('n') => out.push('\n'),
        Some('r') => out.push('\r'),
        Some('t') => out.push('\t'),
        // Unknown escape (`\x41`, `\u{...}`, `\0`, ...): fail loudly instead of
        // silently keeping the raw text, which would corrupt the attribute value.
        Some(other) => {
          return Err(ParseErr::new(
            tok.span.clone(),
            format!(
              "unsupported escape `\\{other}`; supported escapes are `\\\"`, `\\\\`, `\\n`, `\\r`, `\\t`"
            ),
          ));
        }
        None => {
          return Err(ParseErr::new(
            tok.span.clone(),
            "unterminated string escape",
          ));
        }
      }
    }
    return Ok(out);
  }
  if let Some(rest) = raw.strip_prefix('r') {
    let hash_cnt = rest.bytes().take_while(|&b| b == b'#').count();
    let after_hash = &rest[hash_cnt..];
    if let Some(body) = after_hash.strip_prefix('"')
      && body.len() > hash_cnt
    {
      let split = body.len() - (1 + hash_cnt);
      // A literal suffix may put the closing-quote offset inside a multibyte
      // character; reject such tokens instead of panicking on the split.
      if let Some((inner, tail)) = body.split_at_checked(split)
        && tail.starts_with('"')
        && tail[1..].bytes().all(|b| b == b'#')
      {
        return Ok(inner.to_owned());
      }
    }
  }
  Err(ParseErr::new(
    tok.span.clone(),
    "expected a UTF-8 string literal",
  ))
}

/// Parses a positive non-zero `usize` literal, rejecting zero and suffixes invalid for counts.
fn parse_pos_usize<S: Clone, R>(tok: &LexTok<S, R>) -> Result<usize, ParseErr<S>> {
  let tok = unwrap_none_ref(tok);
  let TokKind::Lit(raw) = &tok.kind else {
    return Err(ParseErr::new(
      tok.span.clone(),
      "expected positive integer literal, `\"all\"`, or `\"p_core\"`",
    ));
  };
  let s = raw.as_str();
  let stripped_suffix = [
    "usize", "u64", "u32", "u16", "u8", "isize", "i64", "i32", "i16", "i8",
  ]
  .iter()
  .find_map(|sfx| s.strip_suffix(sfx))
  .unwrap_or(s);
  let clean: String = stripped_suffix.chars().filter(|&c| c != '_').collect();
  if clean.is_empty() {
    return Err(ParseErr::new(tok.span.clone(), "invalid integer literal"));
  }
  let (radix, digit_str) = if let Some(h) = clean.strip_prefix("0x") {
    (16, h)
  } else if let Some(b) = clean.strip_prefix("0b") {
    (2, b)
  } else if let Some(o) = clean.strip_prefix("0o") {
    (8, o)
  } else {
    (10, clean.as_str())
  };
  let Ok(val) = usize::from_str_radix(digit_str, radix) else {
    return Err(ParseErr::new(
      tok.span.clone(),
      "`core_cnt` must be a positive integer, `\"all\"`, or `\"p_core\"`",
    ));
  };
  if val == 0 {
    return Err(ParseErr::new(
      tok.span.clone(),
      "`core_cnt` must be greater than 0",
    ));
  }
  Ok(val)
}

/// Expects an `=` token after an attribute key.
fn expect_eq<S: Clone, R>(
  tok_li: &[LexTok<S, R>],
  pos: &mut usize,
  key_span: &S,
) -> Result<(), ParseErr<S>> {
  let Some(tok) = tok_li.get(*pos) else {
    return Err(ParseErr::new(
      key_span.clone(),
      "expected `=` after attribute name",
    ));
  };
  if matches!(tok.kind, TokKind::Punct('=', _)) {
    *pos += 1;
    Ok(())
  } else {
    Err(ParseErr::new(
      tok.span.clone(),
      "expected `=` after attribute name",
    ))
  }
}

/// Parses attribute arguments passed to `#[hio::main(...)]` or `#[hio::test(...)]`.
pub(crate) fn parse_attr<S: Clone, R: Clone>(
  raw_tok_li: &[LexTok<S, R>],
  is_test: bool,
) -> Result<AttrCfg, ParseErr<S>> {
  let tok_li = flatten_none_group(raw_tok_li);
  let mut cfg = AttrCfg::default();
  let mut seen_core: Option<S> = None;
  let mut seen_mode: Option<S> = None;
  let mut seen_mock: Option<S> = None;
  let mut seen_crate = false;

  let mut pos = 0usize;
  while pos < tok_li.len() {
    let key_tok = &tok_li[pos];
    let TokKind::Ident(key) = &key_tok.kind else {
      return Err(ParseErr::new(
        key_tok.span.clone(),
        "expected attribute name (`core_cnt`, `mode`, `mock`, or `crate`)",
      ));
    };
    let key_span = key_tok.span.clone();
    pos += 1;

    match key.as_str() {
      "core_cnt" => {
        if seen_core.is_some() {
          return Err(ParseErr::new(key_span, "duplicate attribute `core_cnt`"));
        }
        expect_eq(&tok_li, &mut pos, &key_span)?;
        let val_tok = tok_li
          .get(pos)
          .ok_or_else(|| ParseErr::new(key_span.clone(), "missing value for `core_cnt`"))?;
        pos += 1;
        let val_span = val_tok.span.clone();
        if matches!(unwrap_none_ref(val_tok).kind, TokKind::Lit(ref l) if l.starts_with('"') || l.starts_with('r'))
        {
          let s = parse_str_lit(val_tok)?;
          cfg.core_spec = match s.as_str() {
            "all" => CoreSpec::All,
            "p_core" => CoreSpec::PerfCore,
            _ => {
              return Err(ParseErr::new(
                val_span,
                "invalid string for `core_cnt`; expected `\"all\"` or `\"p_core\"`",
              ));
            }
          };
        } else {
          cfg.core_spec = CoreSpec::Count(parse_pos_usize(val_tok)?);
        }
        seen_core = Some(key_span);
      }
      "mode" => {
        if seen_mode.is_some() {
          return Err(ParseErr::new(key_span, "duplicate attribute `mode`"));
        }
        expect_eq(&tok_li, &mut pos, &key_span)?;
        let val_tok = tok_li
          .get(pos)
          .ok_or_else(|| ParseErr::new(key_span.clone(), "missing value for `mode`"))?;
        pos += 1;
        let val_span = val_tok.span.clone();
        let s = parse_str_lit(val_tok)?;
        cfg.mode = match s.as_str() {
          "master" => ExecMode::Master,
          "each" => ExecMode::Each,
          _ => {
            return Err(ParseErr::new(
              val_span,
              "invalid `mode`; expected `\"master\"` or `\"each\"`",
            ));
          }
        };
        seen_mode = Some(key_span);
      }
      "mock" => {
        if seen_mock.is_some() {
          return Err(ParseErr::new(key_span, "duplicate attribute `mock`"));
        }
        if !is_test {
          return Err(ParseErr::new(
            key_span,
            "`mock` attribute is only supported on `#[hio::test]`",
          ));
        }
        let is_eq = tok_li
          .get(pos)
          .is_some_and(|t| matches!(t.kind, TokKind::Punct('=', _)));
        if is_eq {
          pos += 1;
          let val_tok = tok_li
            .get(pos)
            .ok_or_else(|| ParseErr::new(key_span.clone(), "missing boolean value for `mock`"))?;
          pos += 1;
          let unwrapped = unwrap_none_ref(val_tok);
          let TokKind::Ident(b) = &unwrapped.kind else {
            return Err(ParseErr::new(
              val_tok.span.clone(),
              "`mock` expects boolean `true` or `false`",
            ));
          };
          cfg.mock = match b.as_str() {
            "true" => true,
            "false" => false,
            _ => {
              return Err(ParseErr::new(
                val_tok.span.clone(),
                "`mock` expects boolean `true` or `false`",
              ));
            }
          };
          seen_mock = Some(val_tok.span.clone());
        } else {
          cfg.mock = true;
          seen_mock = Some(key_span);
        }
      }
      "crate" => {
        if seen_crate {
          return Err(ParseErr::new(key_span, "duplicate attribute `crate`"));
        }
        expect_eq(&tok_li, &mut pos, &key_span)?;
        let val_tok = tok_li
          .get(pos)
          .ok_or_else(|| ParseErr::new(key_span.clone(), "missing crate identifier for `crate`"))?;
        pos += 1;
        let TokKind::Ident(ident) = &unwrap_none_ref(val_tok).kind else {
          return Err(ParseErr::new(
            val_tok.span.clone(),
            "`crate` expects a crate identifier",
          ));
        };
        // Reserved names panic in `Ident::new` / `Ident::new_raw` during expansion;
        // reject them here with a precise span instead.
        let bare = ident.strip_prefix("r#").unwrap_or(ident);
        if is_reserved_ident(bare) {
          return Err(ParseErr::new(
            val_tok.span.clone(),
            format!(
              "`crate = {ident}` is invalid; `{bare}` is a reserved keyword and cannot name a crate"
            ),
          ));
        }
        cfg.crate_name = Some(ident.clone());
        seen_crate = true;
      }
      _ => {
        return Err(ParseErr::new(
          key_span,
          format!("unknown attribute `{key}`; expected `core_cnt`, `mode`, `mock`, or `crate`"),
        ));
      }
    }

    if let Some(sep) = tok_li.get(pos) {
      if matches!(sep.kind, TokKind::Punct(',', _)) {
        pos += 1;
      } else {
        return Err(ParseErr::new(
          sep.span.clone(),
          "expected `,` between attribute arguments",
        ));
      }
    }
  }

  if cfg.mock {
    if cfg.mode == ExecMode::Each
      && let Some(span) = seen_mode.or(seen_mock)
    {
      return Err(ParseErr::new(
        span,
        "`mock = true` cannot be combined with `mode = \"each\"`",
      ));
    }
    if let Some(core_span) = seen_core {
      return Err(ParseErr::new(
        core_span,
        "`mock = true` runs a single-core virtual driver and cannot set `core_cnt`",
      ));
    }
  }

  if cfg.mode == ExecMode::Master
    && matches!(cfg.core_spec, CoreSpec::Count(_) | CoreSpec::All)
    && let Some(span) = seen_core
  {
    return Err(ParseErr::new(
      span,
      "`core_cnt` only applies to `mode = \"each\"`; `master` drives one core and only `\"p_core\"` changes its affinity",
    ));
  }

  Ok(cfg)
}
