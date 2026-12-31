use std::borrow::Cow;

use crate::{
  Result, SyntaxError,
  consts::{EXPECTED_DICT_ITEM, EXPECTED_LIST_ITEM, KEY_NEEDS_INDENT, KEY_NEEDS_VALUE, TOP_COL1},
  error::{
    ERR_BARE_CR, ERR_INLINE_UNSUPPORTED, ERR_KEY_NOT_PARSED, ERR_LIST_ITEM_MAP, ERR_ROOT_NOT_DICT,
  },
  inline::parse_with,
  lex::{Lexer, LineKind},
  parse::{ValidateSink, skip_value},
  seen::{IndentState, Seen, SeenPool, check_trailing, err_prev},
};

/// Dict entry, carrying a line number to locate errors during construction
#[derive(Debug)]
pub struct Entry<'a> {
  pub key: &'a str,
  pub line_no: u32,
  pub node: Node<'a>,
}

/// Value node supported by the i18n subset
#[derive(Debug)]
pub enum Node<'a> {
  /// A single-line string borrows the source, and is Owned when multiline lines are merged
  Str(Cow<'a, str>),
  /// List of pure strings: (line number, item text)
  List(Vec<(u32, Cow<'a, str>)>),
  /// Nested dict
  Dict(Vec<Entry<'a>>),
}

/// Parse the i18n subset tree: nested dicts, single-line/multiline strings, and pure string lists.
///
/// **A single-pass state machine that combines full validation with subset construction**:
/// - Invalid NestedText (indentation errors, duplicate keys, invalid inline collections, extra top-level content, etc.) reports [`SyntaxError::Line`];
/// - Valid NestedText that is outside the i18n subset (non-dict root, inline collections, multiline keys, dicts/lists nested in lists, mid-line bare CR)
///   first completes syntax validity checking, then reports [`SyntaxError::Unsupported`], mathematically equivalent to the full parser with a single scan.
pub fn parse_tree(src: &str) -> Result<Vec<Entry<'_>>> {
  let mut p = TreeParser {
    lex: Lexer::new(src),
    indent: IndentState::new(),
    seen_pool: SeenPool::new(),
    unsupported: None,
  };
  let root = p.document()?;
  if let Some((line_no, msg)) = p.unsupported {
    return Err(SyntaxError::unsupported(line_no, msg));
  }
  if let Some(line_no) = p.lex.bare_cr_line() {
    return Err(SyntaxError::unsupported(line_no, ERR_BARE_CR));
  }
  Ok(root)
}

struct TreeParser<'a> {
  lex: Lexer<'a>,
  indent: IndentState,
  seen_pool: SeenPool<'a>,
  /// Record the first subset-unsupported item (still finishes the syntax validation, ensuring invalid syntax reports `Line` rather than `Unsupported` first)
  unsupported: Option<(u32, &'static str)>,
}

impl<'a> TreeParser<'a> {
  #[inline]
  fn mark_unsupported(&mut self, line_no: u32, msg: &'static str) {
    if self.unsupported.is_none() {
      self.unsupported = Some((line_no, msg));
    }
  }

  fn document(&mut self) -> Result<Vec<Entry<'a>>> {
    let Some(tok) = self.lex.peek()? else {
      return Ok(Vec::new());
    };
    if tok.depth > 0 {
      return Err(SyntaxError::line(tok.line_no, TOP_COL1));
    }
    let root = match tok.kind {
      LineKind::Dict { .. } | LineKind::Key(_) => self.read_dict(0)?,
      _ => {
        self.mark_unsupported(tok.line_no, ERR_ROOT_NOT_DICT);
        skip_value(&mut self.lex, &mut self.indent, &mut self.seen_pool, 0)?;
        Vec::new()
      }
    };
    if let Some(tok) = self.lex.peek()? {
      return Err(check_trailing(
        tok.line_no,
        tok.depth,
        self.lex.last_depth(),
      ));
    }
    Ok(root)
  }

  fn read_dict(&mut self, depth: u32) -> Result<Vec<Entry<'a>>> {
    let mut entry_li = Vec::new();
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
            if !seen.insert_borrowed(key, &mut self.seen_pool) {
              return Err(SyntaxError::dup_key(tok.line_no, key));
            }
            let node = if val.is_empty() {
              self.read_dict_child(depth)?
            } else {
              self.lex.no_indented(depth)?;
              Node::Str(Cow::Borrowed(val))
            };
            entry_li.push(Entry {
              key,
              line_no: tok.line_no,
              node,
            });
          }
          LineKind::Key(_) => {
            self.mark_unsupported(tok.line_no, ERR_KEY_NOT_PARSED);
            let (key, line_no) = self.lex.read_key_block(depth)?;
            if seen.contains(key.as_ref()) {
              return Err(SyntaxError::dup_key(line_no, key));
            }
            let _ = seen.insert_cow(key, &mut self.seen_pool);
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
            let r = skip_value(
              &mut self.lex,
              &mut self.indent,
              &mut self.seen_pool,
              next.depth,
            );
            self.indent.leave();
            r?;
          }
          _ => return Err(SyntaxError::line(tok.line_no, EXPECTED_DICT_ITEM)),
        }
      }
      Ok(entry_li)
    })();
    self.seen_pool.recycle(seen);
    res
  }

  fn read_dict_child(&mut self, parent: u32) -> Result<Node<'a>> {
    let Some(child) = self.lex.peek()?.filter(|tok| tok.depth > parent) else {
      return Ok(Node::Str(Cow::Borrowed("")));
    };
    let depth = child.depth;
    self.indent.enter(child.line_no)?;
    let res = match child.kind {
      LineKind::Dict { .. } | LineKind::Key(_) => self.read_dict(depth).map(Node::Dict),
      LineKind::List(_) | LineKind::ListDict { .. } => self.read_list(depth).map(Node::List),
      LineKind::Str(_) => self.lex.read_str_block(depth).map(Node::Str),
      LineKind::InlineList(raw) | LineKind::InlineDict(raw) => {
        let _ = self.lex.next_tok()?;
        let mut sink = ValidateSink;
        parse_with(raw, child.line_no, &mut sink)?;
        self.mark_unsupported(child.line_no, ERR_INLINE_UNSUPPORTED);
        Ok(Node::Str(Cow::Borrowed("")))
      }
    };
    self.indent.leave();
    res
  }

  fn read_list(&mut self, depth: u32) -> Result<Vec<(u32, Cow<'a, str>)>> {
    let mut item_li = Vec::new();
    while let Some(tok) = self.lex.peek()? {
      if tok.depth < depth {
        break;
      }
      if tok.depth > depth {
        return Err(err_prev(tok.line_no, tok.depth, self.lex.last_depth()));
      }
      match tok.kind {
        LineKind::List(val) => {
          let _ = self.lex.next_tok()?;
          if !val.is_empty() {
            self.lex.no_indented(depth)?;
            item_li.push((tok.line_no, Cow::Borrowed(val)));
            continue;
          }
          let Some(child) = self.lex.peek()?.filter(|c| c.depth > depth) else {
            item_li.push((tok.line_no, Cow::Borrowed("")));
            continue;
          };
          self.indent.enter(child.line_no)?;
          let res = match child.kind {
            LineKind::Str(_) => self
              .lex
              .read_str_block(child.depth)
              .map(|s| item_li.push((tok.line_no, s))),
            _ => {
              self.mark_unsupported(child.line_no, ERR_LIST_ITEM_MAP);
              skip_value(
                &mut self.lex,
                &mut self.indent,
                &mut self.seen_pool,
                child.depth,
              )
            }
          };
          self.indent.leave();
          res?;
        }
        LineKind::ListDict { key, val } => {
          let _ = self.lex.next_tok()?;
          self.mark_unsupported(tok.line_no, ERR_LIST_ITEM_MAP);
          let depth = self.lex.push_inline_dict(depth, tok.line_no, key, val)?;
          self.indent.enter(tok.line_no)?;
          let res = skip_value(&mut self.lex, &mut self.indent, &mut self.seen_pool, depth);
          self.indent.leave();
          res?;
        }
        _ => return Err(SyntaxError::line(tok.line_no, EXPECTED_LIST_ITEM)),
      }
    }
    Ok(item_li)
  }
}
