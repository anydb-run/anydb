//! Parsing of `async fn` items decorated by `#[hio::main]` / `#[hio::test]`.

use core::mem::take;

use super::{Delim, LexTok, ParseErr, SpacingKind, TokKind, flatten_none_group, is_path_sep};

/// Target function parameter classification.
pub(crate) enum ParamKind<S, R> {
  /// Function declared `()`.
  None,
  /// Function declared with one parameter (`ctx: hio::CoreCtx` or `driver: Rc<MockDriver>`).
  One(Vec<LexTok<S, R>>),
}

/// Return type category for `mode = "each"` aggregation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RetKind {
  /// Omitted return type or `()`.
  Unit,
  /// Type path ending in `Result<...>`.
  Result,
  /// Arbitrary non-unit, non-Result type.
  Other,
}

/// Parsed components of an `async fn` annotated with `#[hio::main]` or `#[hio::test]`.
pub(crate) struct FnSpec<S, R> {
  /// Original outer attributes collected before `async fn`.
  pub attr_li: Vec<Vec<LexTok<S, R>>>,
  /// True when an explicit `#[test]` attribute already exists in `attr_li`.
  pub has_test_attr: bool,
  /// Preserved visibility tokens (`pub`, `pub(crate)`, etc.).
  pub vis_li: Vec<LexTok<S, R>>,
  /// Function identifier token.
  pub name: LexTok<S, R>,
  /// Zero or one parameter declaration.
  pub param: ParamKind<S, R>,
  /// Original `-> Ret` declaration tokens (empty when omitted).
  pub ret_decl_li: Vec<LexTok<S, R>>,
  /// Return shape for `each`-mode error propagation.
  pub ret_kind: RetKind,
  /// Original body block group `{ ... }` (stored as inner tokens + span).
  pub body: LexTok<S, R>,
}

/// Checks whether an outer attribute token slice represents `#[test]`.
fn is_test_attr<S, R>(attr_tok_li: &[LexTok<S, R>]) -> bool {
  attr_tok_li.len() == 2
    && matches!(attr_tok_li[0].kind, TokKind::Punct('#', _))
    && matches!(
      &attr_tok_li[1].kind,
      TokKind::Group(Delim::Bracket, inner)
        if inner.len() == 1 && matches!(&inner[0].kind, TokKind::Ident(id) if id == "test")
    )
}

/// Returns the path and name span of an outer attribute that wraps a function
/// as another runtime entry point or test, such as `#[hio::test]`.
///
/// Any path whose tail segment names `main` or `test` matches, so a
/// `#[some::path::main]` attribute is reported instead of slipping into a
/// misleading diagnostic about the decorated item.
///
/// The decorated item may not carry one: the second macro would receive the
/// synchronous wrapper the first one emitted and fail with a misleading
/// diagnostic about the missing `async` keyword.
fn entry_attr<S: Clone, R>(attr_tok_li: &[LexTok<S, R>]) -> Option<(String, S)> {
  let TokKind::Group(Delim::Bracket, inner) = &attr_tok_li.get(1)?.kind else {
    return None;
  };
  // A parenthesized argument group may trail the path, e.g. `#[hio::test(flavor)]`.
  let body_len = match inner.last() {
    Some(tail) if matches!(tail.kind, TokKind::Group(Delim::Paren, _)) => inner.len() - 1,
    _ => inner.len(),
  };
  // An absolute path may start with a root separator (`::hio::test`).
  let has_root = is_path_sep(inner, 0);
  // Walk `seg (:: seg)*`: each separator lexes as a joint-plus-plain colon pair.
  let mut seg_li: Vec<&str> = Vec::new();
  let mut idx = if has_root { 2 } else { 0 };
  loop {
    let TokKind::Ident(id) = &inner.get(idx)?.kind else {
      return None;
    };
    seg_li.push(id.as_str());
    idx += 1;
    if idx == body_len {
      break;
    }
    if !is_path_sep(inner, idx) {
      return None;
    }
    idx += 2;
  }
  if seg_li.len() < 2 || !matches!(seg_li[seg_li.len() - 1], "test" | "main") {
    return None;
  }
  let mut path = String::with_capacity(seg_li.iter().map(|seg| seg.len() + 2).sum::<usize>());
  if has_root {
    path.push_str("::");
  }
  for (idx, seg) in seg_li.iter().enumerate() {
    if idx > 0 {
      path.push_str("::");
    }
    path.push_str(seg);
  }
  Some((path, inner[0].span.clone()))
}

/// Splits a parenthesized parameter stream at top-level commas (`<...>` balanced).
fn split_param_li<S: Clone, R: Clone>(tok_li: &[LexTok<S, R>]) -> Vec<Vec<LexTok<S, R>>> {
  let flat = flatten_none_group(tok_li);
  if flat.is_empty() {
    return Vec::new();
  }
  let mut out = Vec::new();
  let mut cur = Vec::new();
  let mut angle_depth: usize = 0;

  let mut idx = 0usize;
  while idx < flat.len() {
    let tok = &flat[idx];
    match &tok.kind {
      TokKind::Punct('-', SpacingKind::Joint)
        if flat
          .get(idx + 1)
          .is_some_and(|next| matches!(next.kind, TokKind::Punct('>', _))) =>
      {
        cur.push(tok.clone());
        cur.push(flat[idx + 1].clone());
        idx += 2;
        continue;
      }
      TokKind::Punct('<', _) => {
        angle_depth += 1;
        cur.push(tok.clone());
      }
      TokKind::Punct('>', _) => {
        angle_depth = angle_depth.saturating_sub(1);
        cur.push(tok.clone());
      }
      TokKind::Punct(',', _) if angle_depth == 0 => {
        if !cur.is_empty() {
          out.push(take(&mut cur));
        }
      }
      _ => cur.push(tok.clone()),
    }
    idx += 1;
  }
  if !cur.is_empty() {
    out.push(cur);
  }
  out
}

/// Checks whether a parameter is a `self` receiver (`self`, `mut self`, `&self`).
///
/// The identifier only counts when it is not the first segment of a path, so a
/// parameter such as `ctx: self::CoreCtx` is not mistaken for a receiver.
fn has_self_receiver<S, R>(param: &[LexTok<S, R>]) -> Option<&LexTok<S, R>> {
  param.iter().enumerate().find_map(|(idx, tok)| {
    let TokKind::Ident(id) = &tok.kind else {
      return None;
    };
    if id != "self" {
      return None;
    }
    let path_prefix = is_path_sep(param, idx + 1);
    (!path_prefix).then_some(tok)
  })
}

/// Index just past the balanced `<...>` list starting at `start`, if any.
///
/// A `->` arrow inside a function-pointer argument is skipped as a pair so its
/// `>` is not mistaken for the closing bracket; every other group is opaque,
/// so a const-generic block such as `{ N > 0 }` is never scanned.
fn generic_end<S, R>(flat: &[LexTok<S, R>], start: usize) -> Option<usize> {
  let mut depth = 0usize;
  let mut idx = start;
  while idx < flat.len() {
    match &flat[idx].kind {
      TokKind::Punct('-', SpacingKind::Joint)
        if flat
          .get(idx + 1)
          .is_some_and(|next| matches!(next.kind, TokKind::Punct('>', _))) =>
      {
        idx += 2;
        continue;
      }
      TokKind::Punct('<', _) => depth += 1,
      TokKind::Punct('>', _) => {
        depth -= 1;
        if depth == 0 {
          return Some(idx + 1);
        }
      }
      _ => {}
    }
    idx += 1;
  }
  None
}

/// Classifies the parsed return type tokens (excluding leading `->`).
///
/// Only a whole `...::Result` or `...::Result<...>` path counts as a result
/// type. A tuple that merely starts with `Result<...>`, a one-element tuple
/// `(Result<...>,)`, and an associated type projection such as
/// `Result<A, B>::Assoc` all stay [`RetKind::Other`], so `each`-mode
/// aggregation does not apply `?` to a tuple or projection.
pub(crate) fn classify_ret<S: Clone, R: Clone>(ret_ty_li: &[LexTok<S, R>]) -> RetKind {
  let mut flat = flatten_none_group(ret_ty_li);
  // Strip outer parentheses so `(Result<T, E>)` classifies like `Result<T, E>`.
  while flat.len() == 1
    && let TokKind::Group(Delim::Paren, inner) = &flat[0].kind
  {
    flat = flatten_none_group(inner);
  }
  if flat.is_empty() {
    return RetKind::Unit;
  }
  let mut last_ident: Option<&str> = None;
  let mut expect_ident = true;
  // Paths may start with a leading `::`.
  let mut idx = if is_path_sep(&flat, 0) { 2 } else { 0 };
  while idx < flat.len() {
    match &flat[idx].kind {
      TokKind::Ident(id) if expect_ident => {
        // Raw identifiers preserve their prefix in proc_macro tokens.
        last_ident = Some(id.strip_prefix("r#").unwrap_or(id));
        expect_ident = false;
        idx += 1;
      }
      // Generic arguments only classify when they close exactly at the end,
      // so `Result<A, B>::Assoc` and a tuple tail fall through to `Other`.
      TokKind::Punct('<', _) if !expect_ident => {
        return match generic_end(&flat, idx) {
          Some(end) if end == flat.len() && last_ident == Some("Result") => RetKind::Result,
          _ => RetKind::Other,
        };
      }
      _ if !expect_ident && is_path_sep(&flat, idx) => {
        idx += 2;
        // In `Result::<T, E>` the arguments belong to the current segment.
        expect_ident = !flat
          .get(idx)
          .is_some_and(|tok| matches!(tok.kind, TokKind::Punct('<', _)));
      }
      _ => return RetKind::Other,
    }
  }
  if !expect_ident && last_ident == Some("Result") {
    RetKind::Result
  } else {
    RetKind::Other
  }
}

/// Parses a decorated `async fn` item into [`FnSpec`], rejecting invalid signatures cleanly.
pub(crate) fn parse_fn<S: Clone, R: Clone>(
  raw_tok_li: &[LexTok<S, R>],
  attr_name: &str,
  fallback_span: S,
) -> Result<FnSpec<S, R>, ParseErr<S>> {
  let tok_li = flatten_none_group(raw_tok_li);
  let mut pos = 0usize;
  let mut attr_li = Vec::new();
  let mut has_test_attr = false;

  // Outer attributes: `#[...]` or `#![...]` (inner attr rejected by rustc anyway, check `[...]`).
  while pos < tok_li.len() && matches!(tok_li[pos].kind, TokKind::Punct('#', _)) {
    let hash = tok_li[pos].clone();
    pos += 1;
    let Some(bracket) = tok_li.get(pos) else {
      return Err(ParseErr::new(hash.span, "expected `[...]` after `#`"));
    };
    if !matches!(bracket.kind, TokKind::Group(Delim::Bracket, _)) {
      return Err(ParseErr::new(
        bracket.span.clone(),
        "expected `[...]` after `#`",
      ));
    }
    let pair = vec![hash, bracket.clone()];
    if is_test_attr(&pair) {
      has_test_attr = true;
    } else if let Some((path, span)) = entry_attr(&pair) {
      return Err(ParseErr::new(
        span,
        format!("`{attr_name}` cannot be combined with `#[{path}]` on the same function"),
      ));
    }
    attr_li.push(pair);
    pos += 1;
  }

  // Optional visibility (`pub`, `pub(crate)`, `pub(super)`, `pub(in ...)`).
  let mut vis_li = Vec::new();
  if let Some(vis_tok) = tok_li.get(pos)
    && matches!(&vis_tok.kind, TokKind::Ident(id) if id == "pub")
  {
    vis_li.push(vis_tok.clone());
    pos += 1;
    if let Some(scope_tok) = tok_li.get(pos)
      && matches!(scope_tok.kind, TokKind::Group(Delim::Paren, _))
    {
      vis_li.push(scope_tok.clone());
      pos += 1;
    }
  }

  // Function qualifiers leading up to `fn`.
  let mut has_async = false;
  loop {
    let Some(tok) = tok_li.get(pos) else {
      let span = tok_li
        .get(pos.wrapping_sub(1))
        .map_or(fallback_span, |prev| prev.span.clone());
      return Err(ParseErr::new(
        span,
        format!("`{attr_name}` must decorate an `async fn`"),
      ));
    };
    let TokKind::Ident(kw) = &tok.kind else {
      return Err(ParseErr::new(
        tok.span.clone(),
        format!("expected `async fn` after `{attr_name}`"),
      ));
    };
    match kw.as_str() {
      "async" => {
        if has_async {
          return Err(ParseErr::new(tok.span.clone(), "duplicate `async` keyword"));
        }
        has_async = true;
        pos += 1;
      }
      "const" => {
        return Err(ParseErr::new(
          tok.span.clone(),
          format!("`{attr_name}` cannot decorate a `const fn`"),
        ));
      }
      "unsafe" => {
        return Err(ParseErr::new(
          tok.span.clone(),
          format!("`{attr_name}` cannot decorate an `unsafe fn`"),
        ));
      }
      "extern" => {
        return Err(ParseErr::new(
          tok.span.clone(),
          format!("`{attr_name}` cannot decorate an `extern fn`"),
        ));
      }
      "fn" => {
        if !has_async {
          return Err(ParseErr::new(
            tok.span.clone(),
            format!("`{attr_name}` requires the `async` keyword on `fn`"),
          ));
        }
        pos += 1;
        break;
      }
      _ => {
        return Err(ParseErr::new(
          tok.span.clone(),
          format!("unexpected token `{kw}`; `{attr_name}` requires an `async fn`"),
        ));
      }
    }
  }

  let Some(name_tok) = tok_li.get(pos) else {
    return Err(ParseErr::new(
      tok_li[pos - 1].span.clone(),
      "expected function name after `fn`",
    ));
  };
  if !matches!(name_tok.kind, TokKind::Ident(_)) {
    return Err(ParseErr::new(
      name_tok.span.clone(),
      "expected function name after `fn`",
    ));
  }
  let name = name_tok.clone();
  pos += 1;

  let Some(next_tok) = tok_li.get(pos) else {
    return Err(ParseErr::new(
      name.span.clone(),
      "expected parameter list `(...)` after function name",
    ));
  };
  if matches!(next_tok.kind, TokKind::Punct('<', _)) {
    return Err(ParseErr::new(
      next_tok.span.clone(),
      format!("`{attr_name}` functions cannot declare generic parameters"),
    ));
  }
  let TokKind::Group(Delim::Paren, param_inner) = &next_tok.kind else {
    return Err(ParseErr::new(
      next_tok.span.clone(),
      "expected parameter list `(...)`",
    ));
  };
  let param_li = split_param_li(param_inner);
  let mut param_iter = param_li.into_iter();
  let param = match (param_iter.next(), param_iter.next()) {
    (None, _) => ParamKind::None,
    (Some(first), None) => {
      if let Some(self_tok) = has_self_receiver(&first) {
        return Err(ParseErr::new(
          self_tok.span.clone(),
          format!("`{attr_name}` function cannot take `self`"),
        ));
      }
      ParamKind::One(first)
    }
    (Some(_), Some(second)) => {
      return Err(ParseErr::new(
        second[0].span.clone(),
        "at most one context parameter (`ctx: hio::CoreCtx` or `driver`) is supported",
      ));
    }
  };
  pos += 1;

  // Return type tokens up to the body `{ ... }`. The body is the last brace
  // group of the item, so a brace inside the return type, such as a const generic
  // argument, does not cut the declaration short.
  let brace_pos = tok_li[pos..]
    .iter()
    .rposition(|t| matches!(t.kind, TokKind::Group(Delim::Brace, _)))
    .map(|rel| pos + rel)
    .ok_or_else(|| {
      let span = tok_li
        .get(pos)
        .map_or_else(|| name.span.clone(), |t| t.span.clone());
      ParseErr::new(span, "expected function body `{ ... }`")
    })?;

  let ret_decl_li = tok_li[pos..brace_pos].to_vec();
  if let Some(where_tok) = ret_decl_li
    .iter()
    .find(|t| matches!(&t.kind, TokKind::Ident(id) if id == "where"))
  {
    return Err(ParseErr::new(
      where_tok.span.clone(),
      format!("`{attr_name}` functions cannot have a `where` clause"),
    ));
  }
  let ret_kind = if ret_decl_li.is_empty() {
    RetKind::Unit
  } else {
    if ret_decl_li.len() < 3
      || !matches!(ret_decl_li[0].kind, TokKind::Punct('-', SpacingKind::Joint))
      || !matches!(ret_decl_li[1].kind, TokKind::Punct('>', _))
    {
      return Err(ParseErr::new(
        ret_decl_li[0].span.clone(),
        "expected `-> ReturnType` or `{ ... }`",
      ));
    }
    classify_ret(&ret_decl_li[2..])
  };

  let body = tok_li[brace_pos].clone();
  if let Some(extra) = tok_li.get(brace_pos + 1) {
    return Err(ParseErr::new(
      extra.span.clone(),
      "unexpected trailing tokens after function body",
    ));
  }

  Ok(FnSpec {
    attr_li,
    has_test_attr,
    vis_li,
    name,
    param,
    ret_decl_li,
    ret_kind,
    body,
  })
}
