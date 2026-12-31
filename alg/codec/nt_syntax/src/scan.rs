use std::{borrow::Cow, ops::Range};

use crate::{
  Result, SyntaxError, check,
  error::ERR_LIST_ITEM_MAP,
  line::{
    dict_item, is_block, is_inline_collection, is_key, is_list, line_iter, list_dict, value_of,
  },
};

/// Structural shape of the line a value lives on
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind<'a> {
  /// Multiline `>` string block
  Block,
  /// List item `-`
  List,
  /// Dict item tag (including the trailing `:`), borrowed from the source with no allocation
  Dict(&'a str),
}

/// A translatable value and its position in the source
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Item<'a> {
  /// Byte range of this value in the source, excluding the trailing newline
  pub span: Range<usize>,
  /// Number of leading indentation spaces
  pub indent: usize,
  /// Structural shape of the line
  pub kind: Kind<'a>,
  /// Current text: borrowed for a single line, Owned when multiline lines are merged
  pub text: Cow<'a, str>,
}

/// Scan translatable value spans after full syntax validation (empty values produce nothing)
pub fn scan(src: &str) -> Result<Vec<Item<'_>>> {
  check(src)?;
  scan_inner(src)
}

fn scan_inner(src: &str) -> Result<Vec<Item<'_>>> {
  let mut iter = line_iter(src).peekable();
  let mut item_li = Vec::new();
  while let Some(line) = iter.next() {
    let rest = line.rest;
    if is_list(rest) {
      let value = value_of(rest);
      // List inline maps (`- key: value`) are not part of the i18n translation subset; reject explicitly to avoid skipping only the first line
      // and sending the following keys to translation as ordinary dict values
      if list_dict(value).is_some() {
        return Err(SyntaxError::unsupported(line.line_no, ERR_LIST_ITEM_MAP));
      }
      if !value.is_empty() {
        item_li.push(Item {
          span: line.start..line.end,
          indent: line.depth,
          kind: Kind::List,
          text: Cow::Borrowed(value),
        });
      }
    } else if is_block(rest) {
      let start = line.start;
      let mut end = line.end;
      let first = value_of(rest);
      // Official semantics: after removing blank lines and comments, adjacent `>` lines at the same indent merge into one value (`line_iter` already skips blank lines
      // and comments, so no physical-adjacency check is needed). Consistent with `parse` / `parse_tree`, otherwise one logical value would be split into
      // several pieces sent for translation separately. A single-line block borrows with zero copies; a String is allocated only when merging multiple lines
      let text = if let Some(next) = iter.next_if(|n| n.depth == line.depth && is_block(n.rest)) {
        let second = value_of(next.rest);
        let mut buf = String::with_capacity(first.len() + 1 + second.len() + 16);
        buf.push_str(first);
        buf.push('\n');
        buf.push_str(second);
        end = next.end;
        while let Some(next) = iter.next_if(|n| n.depth == line.depth && is_block(n.rest)) {
          buf.push('\n');
          buf.push_str(value_of(next.rest));
          end = next.end;
        }
        Cow::Owned(buf)
      } else {
        Cow::Borrowed(first)
      };
      if !text.is_empty() {
        item_li.push(Item {
          span: start..end,
          indent: line.depth,
          kind: Kind::Block,
          text,
        });
      }
    } else if is_key(rest) || is_inline_collection(rest) {
      // Multiline keys and inline collections are skipped
    } else if let Some((tag, value)) = dict_item(rest)
      && !value.is_empty()
    {
      item_li.push(Item {
        span: line.start..line.end,
        indent: line.depth,
        kind: Kind::Dict(tag),
        text: Cow::Borrowed(value),
      });
    }
  }
  Ok(item_li)
}
