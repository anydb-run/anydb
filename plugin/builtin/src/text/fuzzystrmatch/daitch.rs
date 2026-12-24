//! PostgreSQL 1.2 `daitch_mokotoff` returning every six-digit code.
//!
//! This is a direct port of `contrib/fuzzystrmatch/daitch_mokotoff.c`: the same
//! code tree, leaf linked lists and alternating generation indices are kept so
//! the output array order matches PostgreSQL.

#[path = "daitch_table.rs"]
mod table;

use core::str::from_utf8;

use anydb_plugin_core::{
  arity_err,
  array::SqlArray,
  datum_str,
  plugin_err,
  sqlstate::SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
};
use anydb_spi_plugin::{PluginHost, PluginResult};
use anydb_spi_type::{Datum, OwnedDatum};

use self::table::{DmCodeSet, END_CODE_SET, ISO_8859_1_TO_UPPER, RULE_LI};

/// Substitute character for code points that are not encodable.
const NOT_AVAILABLE: u8 = 0x1a;
/// Generated code length.
const CODE_LEN: usize = 6;

#[derive(Clone, Copy)]
struct Node {
  soundex: [u8; CODE_LEN],
  soundex_len: u8,
  is_leaf: bool,
  last_update: i32,
  code_digit: u8,
  prev_code_digit_li: [u8; 2],
  next_code_digit_li: [u8; 2],
  prev_code_index: i32,
  next_code_index: i32,
  child_li: [Option<usize>; 10],
  next: [Option<usize>; 2],
}

impl Node {
  const fn start() -> Self {
    Self {
      soundex: *b"000000",
      soundex_len: 0,
      is_leaf: false,
      last_update: 0,
      code_digit: 0,
      prev_code_digit_li: [0; 2],
      next_code_digit_li: [0; 2],
      prev_code_index: 0,
      next_code_index: 0,
      child_li: [None; 10],
      next: [None; 2],
    }
  }
}

struct Coder {
  arena: Vec<Node>,
  first: [Option<usize>; 2],
  last: [Option<usize>; 2],
  out: Vec<[u8; CODE_LEN]>,
  letter_no: i32,
  cur_prev_index: i32,
  cur_next_index: i32,
}

impl Coder {
  fn new() -> Self {
    Self {
      arena: vec![Node::start()],
      first: [None; 2],
      last: [None; 2],
      out: Vec::new(),
      letter_no: 0,
      cur_prev_index: 0,
      cur_next_index: 0,
    }
  }

  fn initialize(&mut self, node: usize, letter_no: i32) {
    let entry = &mut self.arena[node];
    if entry.last_update < letter_no {
      entry.prev_code_digit_li = entry.next_code_digit_li;
      entry.next_code_digit_li = [0; 2];
      entry.prev_code_index = entry.next_code_index;
      entry.next_code_index = 0;
      entry.is_leaf = false;
      entry.last_update = letter_no;
    }
  }

  fn add_next_code_digit(&mut self, node: usize, code_index: i32, digit: u8) {
    let entry = &mut self.arena[node];
    entry.next_code_index |= code_index;
    if entry.next_code_digit_li[0] == 0 {
      entry.next_code_digit_li[0] = digit;
    } else if entry.next_code_digit_li[0] != digit {
      entry.next_code_digit_li[1] = digit;
    }
  }

  fn find_or_create_child(&mut self, parent: usize, digit: u8) -> Option<usize> {
    let slot = (digit - b'0') as usize;
    if let Some(child) = self.arena[parent].child_li[slot] {
      return ((self.arena[child].soundex_len as usize) < CODE_LEN).then_some(child);
    }
    let mut node = Node::start();
    node.soundex = self.arena[parent].soundex;
    node.soundex_len = self.arena[parent].soundex_len;
    node.soundex[node.soundex_len as usize] = digit;
    node.soundex_len += 1;
    node.code_digit = digit;
    node.next_code_index = self.arena[parent].prev_code_index;
    let index = self.arena.len();
    self.arena.push(node);
    self.arena[parent].child_li[slot] = Some(index);
    if (self.arena[index].soundex_len as usize) < CODE_LEN {
      Some(index)
    } else {
      self.out.push(self.arena[index].soundex);
      None
    }
  }

  fn set_leaf(&mut self, node: usize, ix_node: usize) {
    if self.arena[node].is_leaf {
      return;
    }
    self.arena[node].is_leaf = true;
    if self.first[ix_node].is_none() {
      self.first[ix_node] = Some(node);
    } else if let Some(last) = self.last[ix_node] {
      self.arena[last].next[ix_node] = Some(node);
    }
    self.last[ix_node] = Some(node);
    self.arena[node].next[ix_node] = None;
  }

  fn update_node(&mut self, node: usize, ix_node: usize, next_digit_li: &[u8], digit_no: usize) {
    self.initialize(node, self.letter_no);
    let entry = self.arena[node];
    if entry.prev_code_index != 0 && (entry.prev_code_index & self.cur_prev_index) == 0 {
      return;
    }
    let digit = next_digit_li[digit_no];
    let mut dirty = [None; 2];
    let mut dirty_cnt = 0;
    if digit == b'X'
      || (digit_no == 0
        && (entry.prev_code_digit_li[0] == digit || entry.prev_code_digit_li[1] == digit))
    {
      dirty[dirty_cnt] = Some(node);
      dirty_cnt += 1;
    }
    if digit != b'X'
      && (digit_no > 0 || entry.prev_code_digit_li[0] != digit || entry.prev_code_digit_li[1] != 0)
      && let Some(child) = self.find_or_create_child(node, digit)
    {
      self.initialize(child, self.letter_no);
      dirty[dirty_cnt] = Some(child);
      dirty_cnt += 1;
    }

    for dirty_node in dirty.into_iter().take(dirty_cnt).flatten() {
      self.add_next_code_digit(dirty_node, self.cur_next_index, digit);
      if next_digit_li
        .get(digit_no + 1)
        .is_some_and(|next| *next != 0)
      {
        self.update_node(dirty_node, ix_node, next_digit_li, digit_no + 1);
      } else {
        self.set_leaf(dirty_node, ix_node);
      }
    }
  }

  fn update_leaf_li(
    &mut self,
    ix_node: &mut usize,
    letter_no: i32,
    code_set: &DmCodeSet,
    next_code_set: &DmCodeSet,
  ) {
    let ix_next = (*ix_node + 1) & 1;
    self.first[ix_next] = None;
    self.last[ix_next] = None;
    self.letter_no = letter_no;

    let mut cursor = self.first[*ix_node];
    while let Some(node) = cursor {
      cursor = self.arena[node].next[*ix_node];
      for code in code_set {
        if code[0].is_empty() {
          continue;
        }
        self.cur_prev_index = if code[0].as_bytes()[0] > b'1' { 2 } else { 1 };
        for next_code in next_code_set {
          if next_code[0].is_empty() {
            continue;
          }
          self.cur_next_index = if letter_no == 0 {
            0
          } else if next_code[0].as_bytes()[0] <= b'1' {
            1
          } else {
            2
          };
          self.update_node(
            node,
            ix_next,
            code[self.cur_next_index as usize].as_bytes(),
            0,
          );
        }
      }
    }
    *ix_node = ix_next;
  }

  fn run(mut self, word: &[u8]) -> Option<Vec<[u8; CODE_LEN]>> {
    let mut pos = 0;
    let mut code_set = read_letter(word, &mut pos)?;
    self.first[0] = Some(0);
    let mut ix_node = 0;
    let mut letter_no = 0;
    while self.first[ix_node].is_some() {
      let next_code = read_letter(word, &mut pos);
      self.update_leaf_li(
        &mut ix_node,
        letter_no,
        code_set,
        next_code.unwrap_or(&END_CODE_SET),
      );
      let Some(next) = next_code else {
        break;
      };
      code_set = next;
      letter_no += 1;
    }

    let mut cursor = self.first[ix_node];
    while let Some(node) = cursor {
      self.out.push(self.arena[node].soundex);
      cursor = self.arena[node].next[ix_node];
    }
    Some(self.out)
  }
}

fn char_code(ch: char) -> u8 {
  let code = ch as u32;
  if (0x5b..=0x5d).contains(&code) {
    NOT_AVAILABLE
  } else if code < 0x60 {
    code as u8
  } else if code < 0x100 {
    ISO_8859_1_TO_UPPER[(code - 0x60) as usize]
  } else {
    match code {
      0x0104 | 0x0105 => b'[',
      0x0118 | 0x0119 => b'\\',
      0x0162 | 0x0163 | 0x021a | 0x021b => b']',
      _ => NOT_AVAILABLE,
    }
  }
}

/// Filters and uppercases the input the same way `read_valid_char` does.
fn filter_word(input: &str) -> Vec<u8> {
  let mut word = Vec::with_capacity(input.len());
  for ch in input.chars() {
    if ch == '\0' {
      break;
    }
    let code = char_code(ch);
    if (b'A'..=b']').contains(&code) {
      // Reserved substitutes index the lowercase a/e/t chart entries.
      word.push(match code {
        b'[' => b'a',
        b'\\' => b'e',
        b']' => b't',
        other => other,
      });
    }
  }
  word
}

fn read_letter(word: &[u8], pos: &mut usize) -> Option<&'static DmCodeSet> {
  if *pos >= word.len() {
    return None;
  }
  let rest = &word[*pos..];
  let mut best: Option<(usize, &DmCodeSet)> = None;
  for (seq, code_set) in RULE_LI {
    if rest.starts_with(seq) && best.is_none_or(|(len, _)| seq.len() > len) {
      best = Some((seq.len(), code_set));
    }
  }
  let (len, code_set) = best?;
  *pos += len;
  Some(code_set)
}

/// Computes every Daitch-Mokotoff code or `None` when nothing is encodable.
fn daitch_mokotoff_code_li(input: &str) -> Option<Vec<[u8; CODE_LEN]>> {
  let word = filter_word(input);
  if word.is_empty() {
    return None;
  }
  Coder::new().run(&word)
}

pub fn fn_daitch_mokotoff(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [input] = arg_li else {
    return Err(arity_err("daitch_mokotoff", arg_li.len()));
  };
  let Some(byte_li) = daitch_mokotoff_code_li(datum_str(input)?) else {
    return Ok(OwnedDatum::Null);
  };
  // Emitted codes are ASCII digits, so UTF-8 validation always succeeds.
  let text_li: Vec<&str> = byte_li
    .iter()
    .map(|code| from_utf8(code).unwrap_or(""))
    .collect();
  SqlArray::from_text_slice(&text_li)
    .map(OwnedDatum::Array)
    .map_err(|_| {
      plugin_err(
        SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
        "daitch_mokotoff code array exceeds the array layout",
      )
    })
}
