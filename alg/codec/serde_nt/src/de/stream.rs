//! Streaming state machine skeleton (`from_str` hot path): lexer / indentation / intern pool state plus whole-tree skip validation.
//!
//! The node-level `Deserializer` lives in [`super::node`], container accessors in [`super::access`].

use std::borrow::Cow;

use nt_syntax::{
  IndentState, Lexer, SeenPool, SyntaxError, check_trailing,
  consts::{KEY_NEEDS_INDENT, KEY_NEEDS_VALUE, TOP_COL1},
  err_prev, skip_value,
};
use serde::Deserialize;

use super::{node::NodeDe, scalar::ScalarDe};
use crate::error::Result;

/// Official wording for a multiline key with a missing value: distinguishes end of file (no following line) from a following line that is not deep enough
pub(super) fn multiline_key_msg(at_eof: bool) -> &'static str {
  if at_eof {
    KEY_NEEDS_INDENT
  } else {
    KEY_NEEDS_VALUE
  }
}

/// Error line number for a multiline key with a missing value: EOF points at the last line of the key block (official behavior), otherwise the first line of the key block
pub(super) fn key_missing_line(lex: &Lexer<'_>, line_no: u32, at_eof: bool) -> u32 {
  if at_eof { lex.key_end_line() } else { line_no }
}

/// Parse NestedText text into any `Deserialize<'de>` type (single-pass streaming, no intermediate tree)
pub fn from_str<'de, T: Deserialize<'de>>(text: &'de str) -> Result<T> {
  let mut state = StreamState {
    lex: Lexer::new(text),
    indent: IndentState::new(),
    seen_pool: SeenPool::new(),
  };
  let val = match state.lex.peek()? {
    None => T::deserialize(ScalarDe(Cow::Borrowed("")))?,
    Some(tok) if tok.depth > 0 => {
      return Err(SyntaxError::line(tok.line_no, TOP_COL1).into());
    }
    Some(_) => T::deserialize(NodeDe {
      st: &mut state,
      depth: 0,
    })?,
  };
  if let Some(tok) = state.lex.peek()? {
    return Err(check_trailing(tok.line_no, tok.depth, state.lex.last_depth()).into());
  }
  Ok(val)
}

pub(super) struct StreamState<'de> {
  pub(super) lex: Lexer<'de>,
  pub(super) indent: IndentState,
  pub(super) seen_pool: SeenPool<'de>,
}

impl<'de> StreamState<'de> {
  #[inline]
  pub(super) fn check_depth(&self, depth: u32) -> Result<()> {
    if let Some(tok) = self.lex.peek_cached()
      && tok.depth > depth
    {
      return Err(err_prev(tok.line_no, tok.depth, self.lex.last_depth()).into());
    }
    Ok(())
  }

  /// Skip and syntax-validate a whole child value ignored by `ignored_any` (such as a struct's unknown field) without building any `Value`
  #[inline]
  pub(super) fn skip_value(&mut self, depth: u32) -> Result<()> {
    Ok(skip_value(
      &mut self.lex,
      &mut self.indent,
      &mut self.seen_pool,
      depth,
    )?)
  }
}
