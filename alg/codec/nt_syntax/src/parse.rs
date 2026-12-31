//! Full NestedText syntax parsing: an indentation stack state machine that can validate with zero allocation or build a value tree with zero copies.

use std::borrow::Cow;

use crate::{
  Result, SyntaxError,
  consts::{EXPECTED_DICT_ITEM, EXPECTED_LIST_ITEM, KEY_NEEDS_INDENT, KEY_NEEDS_VALUE, TOP_COL1},
  error::ERR_VALUE,
  inline::{self, InlineSink},
  lex::{Lexer, LineKind},
  seen::{IndentState, Seen, SeenPool, check_trailing, err_prev},
  value::Value,
};

/// Streaming assembler for parse results: `ValidateSink`'s accumulators are all `()`, with zero Vec allocations!
pub(crate) trait Sink<'a>: InlineSink<'a, Val = <Self as Sink<'a>>::Out> {
  type Out;
  type BlockListAcc;
  type BlockDictAcc;

  fn text(&mut self, text: Cow<'a, str>) -> Self::Out;
  fn block_list_new(&mut self) -> Self::BlockListAcc;
  fn block_list_push(&mut self, acc: &mut Self::BlockListAcc, val: Self::Out);
  fn block_list_finish(&mut self, acc: Self::BlockListAcc) -> Self::Out;
  fn block_dict_new(&mut self) -> Self::BlockDictAcc;
  fn block_dict_push(&mut self, acc: &mut Self::BlockDictAcc, key: Cow<'a, str>, val: Self::Out);
  fn block_dict_finish(&mut self, acc: Self::BlockDictAcc) -> Self::Out;
}

/// Only validates syntax, keeps no values, allocates no `Vec`/`String` (small dicts even run their dedup table purely on the stack)
pub(crate) struct ValidateSink;

impl<'a> InlineSink<'a> for ValidateSink {
  type Val = ();
  type ListAcc = ();
  type DictAcc = ();

  #[inline]
  fn str_val(&mut self, _: &'a str) {}
  #[inline]
  fn list_new(&mut self) {}
  #[inline]
  fn list_push(&mut self, _: &mut (), _: ()) {}
  #[inline]
  fn list_finish(&mut self, _: ()) {}
  #[inline]
  fn dict_new(&mut self) {}
  #[inline]
  fn dict_push(&mut self, _: &mut (), _: &'a str, _: ()) {}
  #[inline]
  fn dict_finish(&mut self, _: ()) {}
}

impl<'a> Sink<'a> for ValidateSink {
  type Out = ();
  type BlockListAcc = ();
  type BlockDictAcc = ();

  #[inline]
  fn text(&mut self, _: Cow<'a, str>) {}
  #[inline]
  fn block_list_new(&mut self) {}
  #[inline]
  fn block_list_push(&mut self, _: &mut (), _: ()) {}
  #[inline]
  fn block_list_finish(&mut self, _: ()) {}
  #[inline]
  fn block_dict_new(&mut self) {}
  #[inline]
  fn block_dict_push(&mut self, _: &mut (), _: Cow<'a, str>, _: ()) {}
  #[inline]
  fn block_dict_finish(&mut self, _: ()) {}
}

/// Build a fully borrowed value tree [`Value<'a>`]
pub(crate) struct ValueSink;

impl<'a> InlineSink<'a> for ValueSink {
  type Val = Value<'a>;
  type ListAcc = Vec<Value<'a>>;
  type DictAcc = Vec<(Cow<'a, str>, Value<'a>)>;

  #[inline]
  fn str_val(&mut self, s: &'a str) -> Value<'a> {
    Value::Str(Cow::Borrowed(s))
  }
  #[inline]
  fn list_new(&mut self) -> Self::ListAcc {
    Vec::new()
  }
  #[inline]
  fn list_push(&mut self, acc: &mut Self::ListAcc, val: Value<'a>) {
    acc.push(val);
  }
  #[inline]
  fn list_finish(&mut self, acc: Self::ListAcc) -> Value<'a> {
    Value::List(acc)
  }
  #[inline]
  fn dict_new(&mut self) -> Self::DictAcc {
    Vec::new()
  }
  #[inline]
  fn dict_push(&mut self, acc: &mut Self::DictAcc, key: &'a str, val: Value<'a>) {
    acc.push((Cow::Borrowed(key), val));
  }
  #[inline]
  fn dict_finish(&mut self, acc: Self::DictAcc) -> Value<'a> {
    Value::Dict(acc)
  }
}

impl<'a> Sink<'a> for ValueSink {
  type Out = Value<'a>;
  type BlockListAcc = Vec<Value<'a>>;
  type BlockDictAcc = Vec<(Cow<'a, str>, Value<'a>)>;

  #[inline]
  fn text(&mut self, text: Cow<'a, str>) -> Value<'a> {
    Value::Str(text)
  }
  #[inline]
  fn block_list_new(&mut self) -> Self::BlockListAcc {
    Vec::new()
  }
  #[inline]
  fn block_list_push(&mut self, acc: &mut Self::BlockListAcc, val: Value<'a>) {
    acc.push(val);
  }
  #[inline]
  fn block_list_finish(&mut self, acc: Self::BlockListAcc) -> Value<'a> {
    Value::List(acc)
  }
  #[inline]
  fn block_dict_new(&mut self) -> Self::BlockDictAcc {
    Vec::new()
  }
  #[inline]
  fn block_dict_push(&mut self, acc: &mut Self::BlockDictAcc, key: Cow<'a, str>, val: Value<'a>) {
    acc.push((key, val));
  }
  #[inline]
  fn block_dict_finish(&mut self, acc: Self::BlockDictAcc) -> Value<'a> {
    Value::Dict(acc)
  }
}

/// Parse complete NestedText; an empty document (only blank lines/comments) returns `None`
pub fn parse(src: &str) -> Result<Option<Value<'_>>> {
  let mut sink = ValueSink;
  run(src, &mut sink, true).map(|(out, _)| out)
}

/// Only perform full syntax validation (multiline strings are not concatenated or allocated, containers build no Vec)
pub fn validate(src: &str) -> Result<()> {
  let mut sink = ValidateSink;
  run(src, &mut sink, false).map(|_| ())
}

/// Single-pass syntax validation that also returns the first mid-line bare CR line number captured by the lexer (lets [`crate::check`] merge into one traversal)
pub(crate) fn validate_with_cr(src: &str) -> Result<Option<u32>> {
  let mut sink = ValidateSink;
  run(src, &mut sink, false).map(|(_, bare_cr)| bare_cr)
}

fn run<'a, S: Sink<'a>>(
  src: &'a str,
  sink: &mut S,
  keep_str: bool,
) -> Result<(Option<S::Out>, Option<u32>)> {
  let mut lex = Lexer::new(src);
  let mut indent = IndentState::new();
  let mut seen_pool = SeenPool::new();
  let mut parser = Parser {
    lex: &mut lex,
    sink,
    keep_str,
    indent: &mut indent,
    seen_pool: &mut seen_pool,
  };
  let out = parser.document()?;
  Ok((out, lex.bare_cr_line()))
}

/// Validate and skip a subtree starting at the current lexer position (zero heap allocation), reused for ignored fields or unsupported subtrees
pub fn skip_value<'a>(
  lex: &mut Lexer<'a>,
  indent: &mut IndentState,
  seen_pool: &mut SeenPool<'a>,
  depth: u32,
) -> Result<()> {
  let mut sink = ValidateSink;
  let mut parser = Parser {
    lex,
    sink: &mut sink,
    keep_str: false,
    indent,
    seen_pool,
  };
  let _ = parser.read_value(depth)?;
  Ok(())
}

struct Parser<'a, 's, S: Sink<'a>> {
  lex: &'s mut Lexer<'a>,
  sink: &'s mut S,
  /// When `false`, skip multiline string concatenation (syntax validation only)
  keep_str: bool,
  indent: &'s mut IndentState,
  seen_pool: &'s mut SeenPool<'a>,
}

impl<'a, S: Sink<'a>> Parser<'a, '_, S> {
  fn document(&mut self) -> Result<Option<S::Out>> {
    let value = self.read_value(0)?;
    if value.is_some()
      && let Some(tok) = self.lex.peek()?
    {
      return Err(check_trailing(
        tok.line_no,
        tok.depth,
        self.lex.last_depth(),
      ));
    }
    Ok(value)
  }

  fn read_value(&mut self, depth: u32) -> Result<Option<S::Out>> {
    let Some(tok) = self.lex.peek()? else {
      return Ok(None);
    };
    if tok.depth < depth {
      return Ok(None);
    }
    if tok.depth > depth {
      if depth == 0 && self.indent.is_empty() {
        return Err(SyntaxError::line(tok.line_no, TOP_COL1));
      }
      return Err(err_prev(tok.line_no, tok.depth, self.lex.last_depth()));
    }
    match tok.kind {
      LineKind::Dict { .. } | LineKind::Key(_) => self.read_dict(depth).map(Some),
      LineKind::List(_) | LineKind::ListDict { .. } => self.read_list(depth).map(Some),
      LineKind::Str(_) => {
        if self.keep_str {
          let text = self.lex.read_str_block(depth)?;
          Ok(Some(self.sink.text(text)))
        } else {
          self.lex.skip_str_block(depth)?;
          Ok(Some(self.sink.text(Cow::Borrowed(""))))
        }
      }
      LineKind::InlineList(raw) | LineKind::InlineDict(raw) => {
        let _ = self.lex.next_tok()?;
        inline::parse_with(raw, tok.line_no, self.sink).map(Some)
      }
    }
  }

  fn read_dict(&mut self, depth: u32) -> Result<S::Out> {
    let mut acc = self.sink.block_dict_new();
    let mut seen = Seen::new();
    let res = (|| {
      while let Some(tok) = self.lex.peek()? {
        if tok.depth < depth {
          break;
        }
        if tok.depth > depth {
          return Err(err_prev(tok.line_no, tok.depth, self.lex.last_depth()));
        }
        match tok.kind {
          LineKind::Dict { key, val } => {
            let _ = self.lex.next_tok()?;
            if !seen.insert_borrowed(key, self.seen_pool) {
              return Err(SyntaxError::dup_key(tok.line_no, key));
            }
            let out = if val.is_empty() {
              self.read_indented_value(depth, tok.line_no)?
            } else {
              self.lex.no_indented(depth)?;
              self.sink.text(Cow::Borrowed(val))
            };
            self.sink.block_dict_push(&mut acc, Cow::Borrowed(key), out);
          }
          LineKind::Key(_) => {
            let (key, line_no) = self.lex.read_key_block(depth)?;
            if seen.contains(key.as_ref()) {
              return Err(SyntaxError::dup_key(line_no, key));
            }
            let peek = self.lex.peek()?;
            let at_eof = peek.is_none();
            let Some(next) = peek.filter(|n| n.depth > depth) else {
              return Err(SyntaxError::line(
                if at_eof {
                  // The official implementation points at the last key fragment when a key block lacks a value at EOF
                  self.lex.key_end_line()
                } else {
                  line_no
                },
                if at_eof {
                  KEY_NEEDS_INDENT
                } else {
                  KEY_NEEDS_VALUE
                },
              ));
            };
            self.indent.enter(next.line_no)?;
            let val = self.read_value(next.depth)?;
            self.indent.leave();
            let val = val.ok_or_else(|| SyntaxError::line(line_no, KEY_NEEDS_VALUE))?;
            if self.keep_str {
              let _ = seen.insert_cow(key.clone(), self.seen_pool);
              self.sink.block_dict_push(&mut acc, key, val);
            } else {
              let _ = seen.insert_cow(key, self.seen_pool);
              self.sink.block_dict_push(&mut acc, Cow::Borrowed(""), val);
            }
          }
          _ => return Err(SyntaxError::line(tok.line_no, EXPECTED_DICT_ITEM)),
        }
      }
      Ok(self.sink.block_dict_finish(acc))
    })();
    self.seen_pool.recycle(seen);
    res
  }

  fn read_list(&mut self, depth: u32) -> Result<S::Out> {
    let mut acc = self.sink.block_list_new();
    while let Some(tok) = self.lex.peek()? {
      if tok.depth < depth {
        break;
      }
      if tok.depth > depth {
        return Err(err_prev(tok.line_no, tok.depth, self.lex.last_depth()));
      }
      let out = match tok.kind {
        LineKind::List(val) => {
          let _ = self.lex.next_tok()?;
          if val.is_empty() {
            self.read_indented_value(depth, tok.line_no)?
          } else {
            self.lex.no_indented(depth)?;
            self.sink.text(Cow::Borrowed(val))
          }
        }
        LineKind::ListDict { key, val } => {
          let _ = self.lex.next_tok()?;
          let depth = self.lex.push_inline_dict(depth, tok.line_no, key, val)?;
          self.indent.enter(tok.line_no)?;
          let res = self.read_dict(depth);
          self.indent.leave();
          res?
        }
        _ => return Err(SyntaxError::line(tok.line_no, EXPECTED_LIST_ITEM)),
      };
      self.sink.block_list_push(&mut acc, out);
    }
    Ok(self.sink.block_list_finish(acc))
  }

  /// No value after the tag: if the next line is deeper, parse it as a child value, otherwise the empty string
  fn read_indented_value(&mut self, parent: u32, line_no: u32) -> Result<S::Out> {
    let Some(child) = self.lex.peek()?.filter(|tok| tok.depth > parent) else {
      return Ok(self.sink.text(Cow::Borrowed("")));
    };
    self.indent.enter(child.line_no)?;
    let val = self.read_value(child.depth)?;
    self.indent.leave();
    val.ok_or_else(|| SyntaxError::line(line_no, ERR_VALUE))
  }
}
