//! Stack-first point key buffers and flat deduplicated key sets.

use core::mem::replace;

use anydb_tuple::TupleBuf;
use ihash::{Entry, HashMap, HashMapExt, hash64};

/// Inline capacity of a single encoded row or index key.
const STACK_KEY_CAP: usize = 64;
/// Maximum batch key count deduplicated with an inline linear scan.
const LINEAR_DEDUP_LIMIT: usize = 16;
/// Sentinel terminating an intrusive hash collision chain.
const NO_NEXT: usize = usize::MAX;

/// Fixed-width stack-first key buffer for one encoded point key.
pub(super) struct ProbeKeyBuf {
  storage: ProbeKeyStorage,
}

enum ProbeKeyStorage {
  Stack {
    buf: [u8; STACK_KEY_CAP],
    len: usize,
  },
  Heap(Vec<u8>),
}

impl ProbeKeyBuf {
  /// Creates an empty stack-backed key buffer.
  pub(super) fn new() -> Self {
    Self {
      storage: ProbeKeyStorage::Stack {
        buf: [0_u8; STACK_KEY_CAP],
        len: 0,
      },
    }
  }

  /// Empties the buffer while retaining any spilled heap capacity.
  pub(super) fn clear(&mut self) {
    match &mut self.storage {
      ProbeKeyStorage::Stack { len, .. } => *len = 0,
      ProbeKeyStorage::Heap(buf) => buf.clear(),
    }
  }

  /// Current key length in bytes.
  pub(super) fn len(&self) -> usize {
    match &self.storage {
      ProbeKeyStorage::Stack { len, .. } => *len,
      ProbeKeyStorage::Heap(buf) => buf.len(),
    }
  }

  /// Borrows the encoded key bytes.
  pub(super) fn as_slice(&self) -> &[u8] {
    match &self.storage {
      ProbeKeyStorage::Stack { buf, len } => &buf[..*len],
      ProbeKeyStorage::Heap(buf) => buf.as_slice(),
    }
  }

  /// Truncates the encoded key back to `len`, keeping inline storage inline.
  pub(super) fn truncate(&mut self, len: usize) {
    match &mut self.storage {
      ProbeKeyStorage::Stack { buf, len: current } => {
        let capped = len.min(*current).min(buf.len());
        *current = capped;
      }
      ProbeKeyStorage::Heap(buf) => buf.truncate(len),
    }
  }

  /// Moves an inline key into heap storage with room for `extra` bytes.
  fn spill(&mut self, extra: usize) {
    let old = replace(&mut self.storage, ProbeKeyStorage::Heap(Vec::new()));
    match old {
      ProbeKeyStorage::Heap(mut buf) => {
        buf.reserve(extra);
        self.storage = ProbeKeyStorage::Heap(buf);
      }
      ProbeKeyStorage::Stack { buf, len } => {
        let mut spill = Vec::with_capacity(len.saturating_add(extra).max(STACK_KEY_CAP));
        spill.extend_from_slice(&buf[..len]);
        self.storage = ProbeKeyStorage::Heap(spill);
      }
    }
  }
}

impl Default for ProbeKeyBuf {
  fn default() -> Self {
    Self::new()
  }
}

impl TupleBuf for ProbeKeyBuf {
  fn clear(&mut self) {
    ProbeKeyBuf::clear(self);
  }

  fn reserve(&mut self, additional: usize) {
    match &self.storage {
      ProbeKeyStorage::Stack { len, .. } => {
        if len.saturating_add(additional) > STACK_KEY_CAP {
          self.spill(additional);
        }
      }
      ProbeKeyStorage::Heap(buf) => {
        let spare = buf.capacity().saturating_sub(buf.len());
        if spare < additional {
          self.spill(additional);
        }
      }
    }
  }

  fn push(&mut self, byte: u8) {
    let inline = match &self.storage {
      ProbeKeyStorage::Stack { len, .. } => *len < STACK_KEY_CAP,
      ProbeKeyStorage::Heap(_) => false,
    };
    if inline {
      if let ProbeKeyStorage::Stack { buf, len } = &mut self.storage {
        buf[*len] = byte;
        *len += 1;
      }
      return;
    }
    if matches!(&self.storage, ProbeKeyStorage::Stack { .. }) {
      self.spill(1);
    }
    if let ProbeKeyStorage::Heap(buf) = &mut self.storage {
      buf.push(byte);
    }
  }

  fn extend_from_slice(&mut self, raw: &[u8]) {
    if raw.is_empty() {
      return;
    }
    let fits_inline = match &self.storage {
      ProbeKeyStorage::Stack { len, .. } => len.saturating_add(raw.len()) <= STACK_KEY_CAP,
      ProbeKeyStorage::Heap(_) => false,
    };
    if fits_inline {
      if let ProbeKeyStorage::Stack { buf, len } = &mut self.storage {
        let end = *len + raw.len();
        buf[*len..end].copy_from_slice(raw);
        *len = end;
      }
      return;
    }
    if matches!(&self.storage, ProbeKeyStorage::Stack { .. }) {
      self.spill(raw.len());
    }
    if let ProbeKeyStorage::Heap(buf) = &mut self.storage {
      buf.extend_from_slice(raw);
    }
  }

  fn as_mut_slice(&mut self) -> &mut [u8] {
    match &mut self.storage {
      ProbeKeyStorage::Stack { buf, len } => &mut buf[..*len],
      ProbeKeyStorage::Heap(buf) => buf.as_mut_slice(),
    }
  }
}

/// Deduplicated point key collection: one inline key or one flat batch buffer.
pub(super) enum PointKeySet {
  Empty,
  Single(ProbeKeyBuf),
  Batch(PointKeyBatch),
}

/// Flat batch key buffer with byte spans instead of a `Vec<Vec<u8>>` tree.
pub(super) struct PointKeyBatch {
  buf: Vec<u8>,
  span_li: Vec<(usize, usize)>,
  /// Lazily allocated hash index enabled only once `span_li.len() > LINEAR_DEDUP_LIMIT`.
  dedup: Option<Box<PointKeyDedup>>,
}

/// Intrusive hash index mapping `hash64(key)` to `span_li` chains for exact comparison.
struct PointKeyDedup {
  head_map: HashMap<u64, usize>,
  next_li: Vec<usize>,
}

impl PointKeyDedup {
  /// Builds the hash index from an already-deduplicated span slice.
  fn build(buf: &[u8], span_li: &[(usize, usize)]) -> Self {
    let mut head_map = HashMap::with_capacity(span_li.len());
    let mut next_li = Vec::with_capacity(span_li.len());
    for (idx, &(start, len)) in span_li.iter().enumerate() {
      let Some(slice) = buf.get(start..start.saturating_add(len)) else {
        next_li.push(NO_NEXT);
        continue;
      };
      let hash = hash64(slice);
      let prev = head_map.insert(hash, idx).unwrap_or(NO_NEXT);
      next_li.push(prev);
    }
    Self { head_map, next_li }
  }
}

/// Appends `key` into the flat buffer and returns its new span index.
fn append_span(buf: &mut Vec<u8>, span_li: &mut Vec<(usize, usize)>, key: &[u8]) -> usize {
  let idx = span_li.len();
  let start = buf.len();
  buf.extend_from_slice(key);
  span_li.push((start, key.len()));
  idx
}

/// Checks whether the span at `idx` equals `key`.
fn span_key_eq(buf: &[u8], span_li: &[(usize, usize)], idx: usize, key: &[u8]) -> bool {
  span_li
    .get(idx)
    .and_then(|&(start, len)| buf.get(start..start.saturating_add(len)))
    == Some(key)
}

impl PointKeyBatch {
  /// Checks for `key` with an inline scan over small batches.
  fn contains_linear(&self, key: &[u8]) -> bool {
    self
      .span_li
      .iter()
      .any(|&(start, len)| self.buf.get(start..start.saturating_add(len)) == Some(key))
  }

  /// Inserts `key` if absent, promoting to a hash index above `LINEAR_DEDUP_LIMIT`.
  fn push_unique(&mut self, key: &[u8]) {
    if let Some(dedup) = self.dedup.as_deref_mut() {
      let hash = hash64(key);
      match dedup.head_map.entry(hash) {
        Entry::Occupied(mut occupied) => {
          let mut cursor = *occupied.get();
          while cursor != NO_NEXT {
            if span_key_eq(&self.buf, &self.span_li, cursor, key) {
              return;
            }
            let Some(&next) = dedup.next_li.get(cursor) else {
              break;
            };
            cursor = next;
          }
          let new_idx = append_span(&mut self.buf, &mut self.span_li, key);
          let prev_head = occupied.insert(new_idx);
          dedup.next_li.push(prev_head);
        }
        Entry::Vacant(vacant) => {
          let new_idx = append_span(&mut self.buf, &mut self.span_li, key);
          dedup.next_li.push(NO_NEXT);
          vacant.insert(new_idx);
        }
      }
      return;
    }

    if self.contains_linear(key) {
      return;
    }
    append_span(&mut self.buf, &mut self.span_li, key);
    if self.span_li.len() > LINEAR_DEDUP_LIMIT {
      self.dedup = Some(Box::new(PointKeyDedup::build(&self.buf, &self.span_li)));
    }
  }
}

impl PointKeySet {
  /// Builds an empty key set.
  pub(super) fn empty() -> Self {
    Self::Empty
  }

  /// Number of distinct keys.
  pub(super) fn len(&self) -> usize {
    match self {
      Self::Empty => 0,
      Self::Single(_) => 1,
      Self::Batch(batch) => batch.span_li.len(),
    }
  }

  /// Whether no key matched.
  pub(super) fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Borrows the key at `index`.
  pub(super) fn get(&self, index: usize) -> Option<&[u8]> {
    match self {
      Self::Empty => None,
      Self::Single(key) if index == 0 => Some(key.as_slice()),
      Self::Single(_) => None,
      Self::Batch(batch) => {
        let &(start, len) = batch.span_li.get(index)?;
        batch.buf.get(start..start.saturating_add(len))
      }
    }
  }

  /// Appends borrowed slices of every key in insertion order.
  pub(super) fn collect_slices<'a>(&'a self, out: &mut Vec<&'a [u8]>) -> Option<()> {
    match self {
      Self::Empty => Some(()),
      Self::Single(key) => {
        out.push(key.as_slice());
        Some(())
      }
      Self::Batch(batch) => {
        out.reserve(batch.span_li.len());
        for &(start, len) in &batch.span_li {
          out.push(batch.buf.get(start..start.saturating_add(len))?);
        }
        Some(())
      }
    }
  }

  /// Inserts one key while preserving first-occurrence order.
  pub(super) fn push_unique(&mut self, key: &[u8]) {
    match self {
      Self::Empty => {
        let mut single = ProbeKeyBuf::new();
        single.extend_from_slice(key);
        *self = Self::Single(single);
      }
      Self::Single(existing) => {
        if existing.as_slice() == key {
          return;
        }
        let first_len = existing.len();
        let mut buf = Vec::with_capacity(first_len.saturating_add(key.len()));
        buf.extend_from_slice(existing.as_slice());
        let second_start = buf.len();
        buf.extend_from_slice(key);
        *self = Self::Batch(PointKeyBatch {
          buf,
          span_li: vec![(0, first_len), (second_start, key.len())],
          dedup: None,
        });
      }
      Self::Batch(batch) => {
        batch.push_unique(key);
      }
    }
  }

  /// Sorts batch keys in encoded byte order (or reversed when `desc` is true).
  pub(super) fn sort(&mut self, desc: bool) {
    let Self::Batch(batch) = self else {
      return;
    };
    let buf = &batch.buf;
    batch
      .span_li
      .sort_unstable_by(|&(a_start, a_len), &(b_start, b_len)| {
        let ord = buf[a_start..a_start + a_len].cmp(&buf[b_start..b_start + b_len]);
        if desc { ord.reverse() } else { ord }
      });
    batch.dedup = None;
  }
}
