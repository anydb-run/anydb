//! PostgreSQL 1.2 `daitch_mokotoff` returning every six-digit code.
//!
//! Direct port of `contrib/fuzzystrmatch/daitch_mokotoff.c`: the same code
//! tree, leaf linked lists, and alternating generation indices are kept so the
//! output array order matches PostgreSQL.

use alloc::{vec, vec::Vec};

use crate::daitch_table::{DmCodeSet, END_CODE_SET, ISO_8859_1_TO_UPPER, rules_for};

/// Substitute character for code points that are not encodable.
const NOT_AVAILABLE: u8 = 0x1a;
/// Generated code length.
const CODE_LEN: usize = 6;
/// Sentinel indicating an empty `u32` node link.
const NONE_NODE: u32 = u32::MAX;

#[derive(Clone, Copy)]
struct Node {
  child_li: [u32; 10],
  next: [u32; 2],
  last_update: u32,
  soundex: [u8; CODE_LEN],
  prev_code_digit_li: [u8; 2],
  next_code_digit_li: [u8; 2],
  // Low 4 bits store `soundex_len` (0..=6); bit 7 stores `is_leaf`.
  meta: u8,
  // Low 4 bits store `prev_code_index` (0..=3); high 4 bits store `next_code_index`.
  code_index: u8,
}

impl Node {
  const fn start() -> Self {
    Self {
      child_li: [NONE_NODE; 10],
      next: [NONE_NODE; 2],
      last_update: 0,
      soundex: *b"000000",
      prev_code_digit_li: [0; 2],
      next_code_digit_li: [0; 2],
      meta: 0,
      code_index: 0,
    }
  }

  fn soundex_len(self) -> usize {
    (self.meta & 0x0f) as usize
  }

  fn set_soundex_len(&mut self, len: usize) {
    self.meta = (self.meta & 0x80) | ((len as u8) & 0x0f);
  }

  fn is_leaf(self) -> bool {
    (self.meta & 0x80) != 0
  }

  fn set_leaf(&mut self, leaf: bool) {
    if leaf {
      self.meta |= 0x80;
    } else {
      self.meta &= !0x80;
    }
  }

  fn prev_code_index(self) -> u8 {
    self.code_index & 0x0f
  }

  fn next_code_index(self) -> u8 {
    self.code_index >> 4
  }

  fn set_prev_code_index(&mut self, val: u8) {
    self.code_index = (self.code_index & 0xf0) | (val & 0x0f);
  }

  fn set_next_code_index(&mut self, val: u8) {
    self.code_index = (self.code_index & 0x0f) | ((val & 0x0f) << 4);
  }
}

struct Coder {
  arena: Vec<Node>,
  first: [u32; 2],
  last: [u32; 2],
  out: Vec<[u8; CODE_LEN]>,
  letter_no: u32,
  cur_prev_index: u8,
  cur_next_index: u8,
}

impl Coder {
  fn new() -> Self {
    Self {
      arena: vec![Node::start()],
      first: [NONE_NODE; 2],
      last: [NONE_NODE; 2],
      out: Vec::new(),
      letter_no: 0,
      cur_prev_index: 0,
      cur_next_index: 0,
    }
  }

  fn initialize(&mut self, node: usize, letter_no: u32) {
    let entry = &mut self.arena[node];
    if entry.last_update < letter_no {
      entry.prev_code_digit_li = entry.next_code_digit_li;
      entry.next_code_digit_li = [0; 2];
      entry.set_prev_code_index(entry.next_code_index());
      entry.set_next_code_index(0);
      entry.set_leaf(false);
      entry.last_update = letter_no;
    }
  }

  fn add_next_code_digit(&mut self, node: usize, code_index: u8, digit: u8) {
    let entry = &mut self.arena[node];
    let updated = entry.next_code_index() | code_index;
    entry.set_next_code_index(updated);
    if entry.next_code_digit_li[0] == 0 {
      entry.next_code_digit_li[0] = digit;
    } else if entry.next_code_digit_li[0] != digit {
      entry.next_code_digit_li[1] = digit;
    }
  }

  fn find_or_create_child(&mut self, parent: usize, digit: u8) -> Option<usize> {
    let slot = (digit - b'0') as usize;
    let existing = self.arena[parent].child_li[slot];
    if existing != NONE_NODE {
      let child = existing as usize;
      return (self.arena[child].soundex_len() < CODE_LEN).then_some(child);
    }
    let mut node = Node::start();
    let parent_entry = self.arena[parent];
    let len = parent_entry.soundex_len();
    node.soundex = parent_entry.soundex;
    node.soundex[len] = digit;
    node.set_soundex_len(len + 1);
    node.set_next_code_index(parent_entry.prev_code_index());
    let index = self.arena.len();
    self.arena.push(node);
    self.arena[parent].child_li[slot] = index as u32;
    if self.arena[index].soundex_len() < CODE_LEN {
      Some(index)
    } else {
      self.out.push(self.arena[index].soundex);
      None
    }
  }

  fn set_leaf(&mut self, node: usize, ix_node: usize) {
    if self.arena[node].is_leaf() {
      return;
    }
    self.arena[node].set_leaf(true);
    if self.first[ix_node] == NONE_NODE {
      self.first[ix_node] = node as u32;
    } else {
      let last = self.last[ix_node] as usize;
      self.arena[last].next[ix_node] = node as u32;
    }
    self.last[ix_node] = node as u32;
    self.arena[node].next[ix_node] = NONE_NODE;
  }

  fn update_node(&mut self, node: usize, ix_node: usize, next_digit_li: &[u8], digit_no: usize) {
    self.initialize(node, self.letter_no);
    let entry = self.arena[node];
    let prev_index = entry.prev_code_index();
    if prev_index != 0 && (prev_index & self.cur_prev_index) == 0 {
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
    letter_no: u32,
    code_set: &DmCodeSet,
    next_code_set: &DmCodeSet,
  ) {
    let ix_next = (*ix_node + 1) & 1;
    self.first[ix_next] = NONE_NODE;
    self.last[ix_next] = NONE_NODE;
    self.letter_no = letter_no;

    let mut cursor = self.first[*ix_node];
    while cursor != NONE_NODE {
      let node = cursor as usize;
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

  fn run(mut self, word: &[u8]) -> Vec<[u8; CODE_LEN]> {
    let mut pos = 0;
    let Some(mut code_set) = read_letter(word, &mut pos) else {
      return self.out;
    };
    self.first[0] = 0;
    let mut ix_node = 0;
    let mut letter_no = 0_u32;
    while self.first[ix_node] != NONE_NODE {
      let next_code = read_letter(word, &mut pos);
      self.update_leaf_li(
        &mut ix_node,
        letter_no,
        code_set,
        next_code.map_or(&END_CODE_SET, |code| code),
      );
      let Some(next) = next_code else {
        break;
      };
      code_set = next;
      letter_no = letter_no.saturating_add(1);
    }

    let mut cursor = self.first[ix_node];
    while cursor != NONE_NODE {
      let node = cursor as usize;
      self.out.push(self.arena[node].soundex);
      cursor = self.arena[node].next[ix_node];
    }
    self.out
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
  let mut word = Vec::new();
  for ch in input.chars() {
    if ch == '\0' {
      break;
    }
    let code = char_code(ch);
    if (b'A'..=b']').contains(&code) {
      if word.is_empty() {
        word.reserve(input.len().min(64));
      }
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
  let rest = word.get(*pos..)?;
  let first = *rest.first()?;
  let mut best: Option<(usize, &DmCodeSet)> = None;
  for (seq, code_set) in rules_for(first) {
    if rest.starts_with(seq) && best.is_none_or(|(len, _)| seq.len() > len) {
      best = Some((seq.len(), code_set));
    }
  }
  let (len, code_set) = best?;
  *pos += len;
  Some(code_set)
}

/// Computes every six-digit Daitch-Mokotoff code in PostgreSQL emission order.
///
/// Returns an empty vector when `input` contains no encodable letters.
pub fn daitch_mokotoff(input: &str) -> Vec<[u8; CODE_LEN]> {
  let word = filter_word(input);
  if word.is_empty() {
    return Vec::new();
  }
  Coder::new().run(&word)
}
