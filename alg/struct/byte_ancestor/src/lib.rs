//! Path-compressed radix tree for arbitrary byte prefixes with incremental updates.
#![no_std]
#![forbid(unsafe_code)]

extern crate alloc;

use alloc::{vec, vec::Vec};
use core::{iter::from_fn, ops::Range};

const ALPHABET: usize = 1 << u8::BITS;
const COMPACT_BYTE_THRESHOLD: usize = 4096;
const COMPACT_NODE_THRESHOLD: usize = 1024;

#[derive(Clone, Debug)]
struct Node<T> {
  label: Range<usize>,
  child: Vec<(u8, usize)>,
  value: Option<T>,
}

/// Path-compressed byte prefix index supporting batch build and incremental O(L) updates.
/// Collecting duplicate prefixes keeps the last value.
#[derive(Clone, Debug)]
pub struct PrefixIndex<T> {
  byte_li: Vec<u8>,
  dead_bytes: usize,
  node_li: Vec<Node<T>>,
  free_li: Vec<usize>,
  len: usize,
}

impl<T> Default for PrefixIndex<T> {
  fn default() -> Self {
    Self::new()
  }
}

impl<K: AsRef<[u8]>, T> FromIterator<(K, T)> for PrefixIndex<T> {
  fn from_iter<I: IntoIterator<Item = (K, T)>>(iter: I) -> Self {
    let mut row_li: Vec<_> = iter
      .into_iter()
      .map(|(key, value)| (key, Some(value)))
      .collect();
    if row_li.is_empty() {
      return Self::new();
    }
    row_li.sort_by(|a, b| a.0.as_ref().cmp(b.0.as_ref()));
    let mut byte_li = Vec::new();
    let mut node_li = vec![Node {
      label: 0..0,
      child: Vec::new(),
      value: None,
    }];
    let mut len = 0_usize;
    // Each work item consumes one sorted interval so child edges stay ordered by leading byte.
    let mut work = vec![(0_usize, 0_usize, 0..row_li.len())];
    while let Some((id, depth, range)) = work.pop() {
      let mut start = range.start;
      while start < range.end && row_li[start].0.as_ref().len() == depth {
        if let Some(val) = row_li[start].1.take()
          && node_li[id].value.replace(val).is_none()
        {
          len += 1;
        }
        start += 1;
      }
      let mut child_li = Vec::new();
      while start < range.end {
        let first = row_li[start].0.as_ref();
        let mut end = start + 1;
        while end < range.end && row_li[end].0.as_ref()[depth] == first[depth] {
          end += 1;
        }
        let head = first[depth];
        let offset = byte_li.len();
        let child_id = node_li.len();
        let value = if end == start + 1 {
          // A singleton is already a leaf, even when its suffix is long.
          byte_li.extend_from_slice(&first[depth..]);
          let val = row_li[start].1.take();
          if val.is_some() {
            len += 1;
          }
          val
        } else {
          // In lexicographic order the extremes bound the common prefix.
          let last = row_li[end - 1].0.as_ref();
          let shared = depth
            + 1
            + first[depth + 1..]
              .iter()
              .zip(&last[depth + 1..])
              .take_while(|(a, b)| a == b)
              .count();
          byte_li.extend_from_slice(&first[depth..shared]);
          work.push((child_id, shared, start..end));
          None
        };
        node_li.push(Node {
          label: offset..byte_li.len(),
          child: Vec::new(),
          value,
        });
        child_li.push((head, child_id));
        start = end;
      }
      node_li[id].child = child_li;
    }
    Self {
      byte_li,
      dead_bytes: 0,
      node_li,
      free_li: Vec::new(),
      len,
    }
  }
}

impl<T> PrefixIndex<T> {
  /// Creates an empty prefix index without allocating.
  #[inline]
  pub const fn new() -> Self {
    Self {
      byte_li: Vec::new(),
      dead_bytes: 0,
      node_li: Vec::new(),
      free_li: Vec::new(),
      len: 0,
    }
  }

  /// Returns the number of stored prefix entries.
  #[inline]
  pub const fn len(&self) -> usize {
    self.len
  }

  /// Returns `true` when no prefixes are stored.
  #[inline]
  pub const fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Removes all prefixes and releases internal buffers.
  pub fn clear(&mut self) {
    self.byte_li.clear();
    self.dead_bytes = 0;
    self.node_li.clear();
    self.free_li.clear();
    self.len = 0;
  }

  /// Inserts or replaces `prefix` in O(L) time, returning any previous value.
  #[inline]
  pub fn insert(&mut self, prefix: impl AsRef<[u8]>, value: T) -> Option<T> {
    self.insert_bytes(prefix.as_ref(), value)
  }

  fn insert_bytes(&mut self, prefix: &[u8], value: T) -> Option<T> {
    if self.node_li.is_empty() {
      self.node_li.push(Node {
        label: 0..0,
        child: Vec::new(),
        value: None,
      });
    }
    let mut cur = 0_usize;
    let mut rest = prefix;
    loop {
      if rest.is_empty() {
        let prev = self.node_li[cur].value.replace(value);
        if prev.is_none() {
          self.len += 1;
        }
        return prev;
      }
      let head = rest[0];
      let child_res = Self::find_child(&self.node_li[cur].child, head);
      match child_res {
        Err(pos) => {
          let label = self.push_label(rest);
          let leaf_id = self.alloc_node(Node {
            label,
            child: Vec::new(),
            value: Some(value),
          });
          self.node_li[cur].child.insert(pos, (head, leaf_id));
          self.len += 1;
          return None;
        }
        Ok(pos) => {
          let child_id = self.node_li[cur].child[pos].1;
          let label_range = self.node_li[child_id].label.clone();
          let label_slice = &self.byte_li[label_range.clone()];
          let lcp = label_slice
            .iter()
            .zip(rest.iter())
            .take_while(|(a, b)| a == b)
            .count();
          if lcp == label_range.len() {
            cur = child_id;
            rest = &rest[lcp..];
            continue;
          }
          // Split the existing edge at `lcp` so the shared prefix stays zero-copy.
          let split_point = label_range.start + lcp;
          let old_suffix_head = self.byte_li[split_point];
          self.node_li[child_id].label = split_point..label_range.end;
          let mid_id = if lcp == rest.len() {
            self.alloc_node(Node {
              label: label_range.start..split_point,
              child: vec![(old_suffix_head, child_id)],
              value: Some(value),
            })
          } else {
            let new_rest = &rest[lcp..];
            let new_head = new_rest[0];
            let leaf_label = self.push_label(new_rest);
            let leaf_id = self.alloc_node(Node {
              label: leaf_label,
              child: Vec::new(),
              value: Some(value),
            });
            let mid_child = if new_head < old_suffix_head {
              vec![(new_head, leaf_id), (old_suffix_head, child_id)]
            } else {
              vec![(old_suffix_head, child_id), (new_head, leaf_id)]
            };
            self.alloc_node(Node {
              label: label_range.start..split_point,
              child: mid_child,
              value: None,
            })
          };
          self.node_li[cur].child[pos].1 = mid_id;
          self.len += 1;
          return None;
        }
      }
    }
  }

  /// Removes `prefix` in O(L) time, collapsing redundant edges and returning any stored value.
  #[inline]
  pub fn remove(&mut self, prefix: impl AsRef<[u8]>) -> Option<T> {
    self.remove_bytes(prefix.as_ref())
  }

  fn remove_bytes(&mut self, prefix: &[u8]) -> Option<T> {
    if self.node_li.is_empty() {
      return None;
    }
    let mut grandparent: Option<(usize, usize)> = None;
    let mut parent: Option<(usize, usize)> = None;
    let mut cur = 0_usize;
    let mut rest = prefix;
    while !rest.is_empty() {
      let pos = Self::find_child(&self.node_li[cur].child, rest[0]).ok()?;
      let child_id = self.node_li[cur].child[pos].1;
      rest = rest.strip_prefix(&self.byte_li[self.node_li[child_id].label.clone()])?;
      grandparent = parent;
      parent = Some((cur, pos));
      cur = child_id;
    }
    let removed = self.node_li[cur].value.take()?;
    self.len -= 1;
    if self.len == 0 {
      self.clear();
      return Some(removed);
    }
    let Some((p_id, p_pos)) = parent else {
      return Some(removed);
    };
    match self.node_li[cur].child.len() {
      0 => {
        self.node_li[p_id].child.remove(p_pos);
        self.free_node(cur);
        // At most one non-root ancestor can drop below two children after a leaf deletion.
        if p_id != 0
          && self.node_li[p_id].value.is_none()
          && self.node_li[p_id].child.len() == 1
          && let Some((gp_id, gp_pos)) = grandparent
        {
          let sib_id = self.node_li[p_id].child[0].1;
          self.merge_into_child(p_id, sib_id);
          self.node_li[gp_id].child[gp_pos].1 = sib_id;
          self.free_node(p_id);
        }
      }
      1 => {
        let only_id = self.node_li[cur].child[0].1;
        self.merge_into_child(cur, only_id);
        self.node_li[p_id].child[p_pos].1 = only_id;
        self.free_node(cur);
      }
      _ => {}
    }
    self.maybe_compact_storage();
    Some(removed)
  }

  /// Yields matching prefix lengths and values, shortest first, without allocation.
  /// An empty prefix matches every key, including an empty key.
  pub fn matching(&self, key: &[u8]) -> impl Iterator<Item = (usize, &T)> {
    let mut next = self.node_li.first();
    let mut rest = key;
    from_fn(move || {
      loop {
        let node = next.take()?;
        let len = key.len() - rest.len();
        next = rest.first().and_then(|head| {
          let child = node.child.as_slice();
          let child_id = match child {
            [] => return None,
            [(_, only)] => *only,
            // Sorted, distinct leading bytes cover the entire alphabet here.
            _ if child.len() == ALPHABET => child[usize::from(*head)].1,
            _ => {
              let idx = child.binary_search_by_key(head, |&(b, _)| b).ok()?;
              child[idx].1
            }
          };
          let found = &self.node_li[child_id];
          rest = rest.strip_prefix(&self.byte_li[found.label.clone()])?;
          Some(found)
        });
        if let Some(value) = &node.value {
          return Some((len, value));
        }
      }
    })
  }

  #[inline]
  fn find_child(child: &[(u8, usize)], head: u8) -> Result<usize, usize> {
    if child.len() == ALPHABET {
      Ok(usize::from(head))
    } else {
      child.binary_search_by_key(&head, |&(b, _)| b)
    }
  }

  #[inline]
  fn push_label(&mut self, bytes: &[u8]) -> Range<usize> {
    let start = self.byte_li.len();
    self.byte_li.extend_from_slice(bytes);
    start..self.byte_li.len()
  }

  #[inline]
  fn alloc_node(&mut self, node: Node<T>) -> usize {
    if let Some(id) = self.free_li.pop() {
      self.node_li[id] = node;
      id
    } else {
      let id = self.node_li.len();
      self.node_li.push(node);
      id
    }
  }

  #[inline]
  fn free_node(&mut self, id: usize) {
    let node = &mut self.node_li[id];
    self.dead_bytes = self.dead_bytes.saturating_add(node.label.len());
    node.label = 0..0;
    node.child = Vec::new();
    node.value = None;
    self.free_li.push(id);
  }

  fn merge_into_child(&mut self, parent_id: usize, child_id: usize) {
    let parent_label = self.node_li[parent_id].label.clone();
    let child_label = self.node_li[child_id].label.clone();
    if parent_label.end == child_label.start {
      self.node_li[child_id].label = parent_label.start..child_label.end;
      self.node_li[parent_id].label = 0..0;
      return;
    }
    let start = self.byte_li.len();
    self.byte_li.reserve(parent_label.len() + child_label.len());
    self.byte_li.extend_from_within(parent_label.clone());
    self.byte_li.extend_from_within(child_label.clone());
    self.node_li[child_id].label = start..self.byte_li.len();
    self.dead_bytes = self.dead_bytes.saturating_add(child_label.len());
  }

  fn maybe_compact_storage(&mut self) {
    if self.free_li.len() > self.node_li.len() / 2 && self.node_li.len() > COMPACT_NODE_THRESHOLD {
      let mut remap = vec![0_usize; self.node_li.len()];
      let mut live_count = 0_usize;
      for (id, node) in self.node_li.iter().enumerate() {
        if id == 0 || !node.label.is_empty() {
          remap[id] = live_count;
          live_count += 1;
        }
      }
      let mut next_nodes = Vec::with_capacity(live_count);
      for (id, mut node) in self.node_li.drain(..).enumerate() {
        if id == 0 || !node.label.is_empty() {
          for (_, cid) in &mut node.child {
            *cid = remap[*cid];
          }
          next_nodes.push(node);
        }
      }
      self.node_li = next_nodes;
      self.free_li.clear();
    }
    if self.dead_bytes > self.byte_li.len() / 2 && self.byte_li.len() > COMPACT_BYTE_THRESHOLD {
      let live_bytes = self.byte_li.len().saturating_sub(self.dead_bytes);
      let mut next_bytes = Vec::with_capacity(live_bytes);
      for node in &mut self.node_li {
        if !node.label.is_empty() {
          let start = next_bytes.len();
          next_bytes.extend_from_slice(&self.byte_li[node.label.clone()]);
          node.label = start..next_bytes.len();
        }
      }
      self.byte_li = next_bytes;
      self.dead_bytes = 0;
    }
  }
}
