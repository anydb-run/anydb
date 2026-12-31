//! Pure-Rust recursive-descent parser for `#[hio::main]` and `#[hio::test]` attributes
//! and target `async fn` items, with zero external dependencies.
//!
//! The token model and its helpers live here, attribute arguments are parsed in
//! [`attr`], and decorated `async fn` items in [`item`].

pub(crate) mod attr;
pub(crate) mod item;

/// Delimiter kind abstracted from `proc_macro::Delimiter` so parser tests run outside proc-macro servers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Delim {
  /// Parentheses `(...)`.
  Paren,
  /// Square brackets `[...]`.
  Bracket,
  /// Curly braces `{...}`.
  Brace,
  /// Transparent macro-expansion delimiter `None`.
  None,
}

/// Punctuation spacing abstracted from `proc_macro::Spacing`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SpacingKind {
  /// Separate from the immediately following token.
  Alone,
  /// Joined with the immediately following token (e.g. `-` in `->`).
  Joint,
}

/// Token classification used by the parser, paired with an opaque span and optional raw token.
#[derive(Debug, Clone)]
pub(crate) enum TokKind<S, R> {
  /// Identifier or keyword.
  Ident(String),
  /// Single punctuation character with spacing.
  Punct(char, SpacingKind),
  /// Literal printed verbatim.
  Lit(String),
  /// Delimited nested token stream.
  Group(Delim, Vec<LexTok<S, R>>),
}

/// Abstract token preserving its source `span` and optional raw compiler token `raw`.
#[derive(Debug, Clone)]
pub(crate) struct LexTok<S, R> {
  /// Structural token kind.
  pub kind: TokKind<S, R>,
  /// Original source span.
  pub span: S,
  /// Raw compiler token when running inside a real proc-macro invocation.
  pub raw: Option<R>,
}

/// Parser diagnostic carrying exact failure `span` and error message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParseErr<S> {
  /// Source span anchored at the offending token.
  pub span: S,
  /// Human-readable error message.
  pub msg: String,
}

impl<S> ParseErr<S> {
  pub(super) fn new(span: S, msg: impl Into<String>) -> Self {
    Self {
      span,
      msg: msg.into(),
    }
  }
}

/// Unwraps single-element `Delim::None` transparent macro groups repeatedly.
fn unwrap_none_ref<S, R>(mut tok: &LexTok<S, R>) -> &LexTok<S, R> {
  while let TokKind::Group(Delim::None, inner) = &tok.kind
    && inner.len() == 1
  {
    tok = &inner[0];
  }
  tok
}

/// Flattens top-level `Delim::None` groups in place so macro-forwarded tokens parse uniformly.
fn flatten_none_group<S: Clone, R: Clone>(tok_li: &[LexTok<S, R>]) -> Vec<LexTok<S, R>> {
  let mut out = Vec::with_capacity(tok_li.len());
  for tok in tok_li {
    if let TokKind::Group(Delim::None, inner) = &tok.kind {
      out.extend(flatten_none_group(inner));
    } else {
      out.push(tok.clone());
    }
  }
  out
}

/// Whether the two tokens starting at `idx` form the `::` path separator.
fn is_path_sep<S, R>(tok_li: &[LexTok<S, R>], idx: usize) -> bool {
  matches!(
    (
      tok_li.get(idx).map(|tok| &tok.kind),
      tok_li.get(idx + 1).map(|tok| &tok.kind),
    ),
    (
      Some(TokKind::Punct(':', SpacingKind::Joint)),
      Some(TokKind::Punct(':', _)),
    )
  )
}
