//! Internal single-core subscription tables, limits checks, and delivery routing.

use core::{
  cell::{Cell, RefCell},
  result::Result as CoreResult,
};
use std::rc::Rc;

use byte_wild::glob_match;
use hio_sync::Notify;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  auth::{channel_visible, check_channel_read, check_pattern_read, pattern_literal_prefix},
  frame::PubSubFrame,
  hub::{PubSubError, PubSubLimits, PubSubScope, PubSubStats, PublishOutcome},
  queue::SubQueue,
};
use crate::Access;

pub(super) struct SubRecord {
  pub(super) scope: PubSubScope,
  pub(super) access_read: bool,
  pub(super) prefix: Vec<u8>,
  pub(super) channels: HashSet<Rc<[u8]>>,
  pub(super) patterns: HashSet<Rc<[u8]>>,
  pub(super) queue: Rc<RefCell<SubQueue>>,
  pub(super) signal: Rc<Notify>,
  pub(super) overflowed: Rc<Cell<bool>>,
}

impl SubRecord {
  pub(super) fn sub_count(&self) -> usize {
    self.channels.len() + self.patterns.len()
  }
}

pub(super) struct ScopeTable {
  pub(super) subscribers: usize,
  pub(super) channels: HashMap<Rc<[u8]>, HashSet<u64>>,
  pub(super) patterns: HashMap<Rc<[u8]>, HashSet<u64>>,
}

impl ScopeTable {
  fn new() -> Self {
    Self {
      subscribers: 0,
      channels: HashMap::new(),
      patterns: HashMap::new(),
    }
  }

  fn is_empty(&self) -> bool {
    self.subscribers == 0 && self.channels.is_empty() && self.patterns.is_empty()
  }

  pub(super) fn stats(&self) -> PubSubStats {
    PubSubStats {
      subscribers: self.subscribers,
      scopes: usize::from(!self.is_empty()),
      channels: self.channels.len(),
      patterns: self.patterns.len(),
      total_channel_subs: self.channels.values().map(HashSet::len).sum(),
      pattern_subs: self.patterns.values().map(HashSet::len).sum(),
    }
  }
}

pub(super) struct SubHandleData {
  pub(super) id: u64,
  pub(super) scope: PubSubScope,
  pub(super) queue: Rc<RefCell<SubQueue>>,
  pub(super) signal: Rc<Notify>,
  pub(super) overflowed: Rc<Cell<bool>>,
}

pub(super) struct HubState {
  next_sub_id: u64,
  pub(super) subscribers: HashMap<u64, SubRecord>,
  pub(super) scopes: HashMap<PubSubScope, ScopeTable>,
}

impl HubState {
  pub(super) fn new() -> Self {
    Self {
      next_sub_id: 1,
      subscribers: HashMap::new(),
      scopes: HashMap::new(),
    }
  }

  fn take_id(&mut self) -> CoreResult<u64, PubSubError> {
    let id = self.next_sub_id;
    self.next_sub_id = id.checked_add(1).ok_or(PubSubError::IdExhausted)?;
    Ok(id)
  }

  pub(super) fn register(
    &mut self,
    limits: &PubSubLimits,
    scope: PubSubScope,
    access: &Access,
  ) -> CoreResult<SubHandleData, PubSubError> {
    if self.subscribers.len() >= limits.max_subscribers_global {
      return Err(PubSubError::LimitExceeded);
    }
    let cur_scope_subs = self.scopes.get(&scope).map_or(0, |s| s.subscribers);
    if cur_scope_subs >= limits.max_subscribers_per_scope {
      return Err(PubSubError::LimitExceeded);
    }
    let id = self.take_id()?;
    let queue = Rc::new(RefCell::new(SubQueue::new(
      limits.max_queue_msgs,
      limits.max_queue_bytes,
    )));
    let signal = Rc::new(Notify::new());
    let overflowed = Rc::new(Cell::new(false));
    let table = self.scopes.entry(scope).or_insert_with(ScopeTable::new);
    table.subscribers += 1;
    self.subscribers.insert(
      id,
      SubRecord {
        scope,
        access_read: access.read,
        prefix: access.prefix.clone(),
        channels: HashSet::new(),
        patterns: HashSet::new(),
        queue: Rc::clone(&queue),
        signal: Rc::clone(&signal),
        overflowed: Rc::clone(&overflowed),
      },
    );
    Ok(SubHandleData {
      id,
      scope,
      queue,
      signal,
      overflowed,
    })
  }

  /// Updates a subscriber's cached read privilege and prefix after a credential refresh.
  pub(super) fn update_access(&mut self, sub_id: u64, access: &Access) {
    let Some((scope, drop_channels, drop_patterns)) =
      self.subscribers.get_mut(&sub_id).map(|record| {
        record.access_read = access.read;
        record.prefix.clear();
        record.prefix.extend_from_slice(&access.prefix);
        if !access.read {
          record.queue.borrow_mut().clear();
          let chs: Vec<Rc<[u8]>> = record.channels.drain().collect();
          let pats: Vec<Rc<[u8]>> = record.patterns.drain().collect();
          (record.scope, chs, pats)
        } else {
          let stale_ch: Vec<Rc<[u8]>> = record
            .channels
            .iter()
            .filter(|ch| !channel_visible(access, ch))
            .cloned()
            .collect();
          for ch in &stale_ch {
            record.channels.remove(ch);
          }
          let stale_pat: Vec<Rc<[u8]>> = record
            .patterns
            .iter()
            .filter(|pat| !pattern_intersects_prefix(pat, &access.prefix))
            .cloned()
            .collect();
          for pat in &stale_pat {
            record.patterns.remove(pat);
          }
          record.queue.borrow_mut().retain(|frame| match frame {
            PubSubFrame::Message { channel, .. } => channel_visible(access, channel),
            PubSubFrame::Pmessage {
              pattern, channel, ..
            } => {
              channel_visible(access, channel) && pattern_intersects_prefix(pattern, &access.prefix)
            }
            PubSubFrame::Subscribe { .. }
            | PubSubFrame::Unsubscribe { .. }
            | PubSubFrame::Psubscribe { .. }
            | PubSubFrame::Punsubscribe { .. } => true,
          });
          (record.scope, stale_ch, stale_pat)
        }
      })
    else {
      return;
    };
    if let Some(table) = self.scopes.get_mut(&scope) {
      for ch in drop_channels {
        remove_from_bucket(&mut table.channels, &ch, sub_id);
      }
      for pat in drop_patterns {
        remove_from_bucket(&mut table.patterns, &pat, sub_id);
      }
      if table.is_empty() {
        self.scopes.remove(&scope);
      }
    }
  }

  /// Shared removal path for `Drop` and slow-subscriber overflow eviction.
  pub(super) fn remove_subscriber(
    &mut self,
    sub_id: u64,
    mark_overflow: bool,
  ) -> Option<Rc<Notify>> {
    let record = self.subscribers.remove(&sub_id)?;
    if mark_overflow {
      record.overflowed.set(true);
    }
    record.queue.borrow_mut().clear();
    if let Some(table) = self.scopes.get_mut(&record.scope) {
      for ch in &record.channels {
        remove_from_bucket(&mut table.channels, ch, sub_id);
      }
      for pat in &record.patterns {
        remove_from_bucket(&mut table.patterns, pat, sub_id);
      }
      table.subscribers = table.subscribers.saturating_sub(1);
      if table.is_empty() {
        self.scopes.remove(&record.scope);
      }
    }
    Some(record.signal)
  }

  fn check_subscribe_limits(
    &self,
    limits: &PubSubLimits,
    sub_id: u64,
    channels: &[&[u8]],
  ) -> CoreResult<(), PubSubError> {
    let record = self
      .subscribers
      .get(&sub_id)
      .ok_or(PubSubError::ClientClosed)?;
    let table = self
      .scopes
      .get(&record.scope)
      .ok_or(PubSubError::ClientClosed)?;
    let mut new_client_subs = 0_usize;
    let mut new_scope_channels = 0_usize;
    let mut seen: HashSet<&[u8]> = HashSet::with_capacity(channels.len());
    for &ch in channels {
      if !seen.insert(ch) || record.channels.contains(ch) {
        continue;
      }
      new_client_subs += 1;
      if !table.channels.contains_key(ch) {
        new_scope_channels += 1;
      }
    }
    if record.sub_count().saturating_add(new_client_subs) > limits.max_subs_per_client {
      return Err(PubSubError::LimitExceeded);
    }
    if table.channels.len().saturating_add(new_scope_channels) > limits.max_channels_per_scope {
      return Err(PubSubError::LimitExceeded);
    }
    Ok(())
  }

  fn check_psubscribe_limits(
    &self,
    limits: &PubSubLimits,
    sub_id: u64,
    patterns: &[&[u8]],
  ) -> CoreResult<(), PubSubError> {
    let record = self
      .subscribers
      .get(&sub_id)
      .ok_or(PubSubError::ClientClosed)?;
    let table = self
      .scopes
      .get(&record.scope)
      .ok_or(PubSubError::ClientClosed)?;
    let mut new_client_subs = 0_usize;
    let mut new_scope_patterns = 0_usize;
    let mut seen: HashSet<&[u8]> = HashSet::with_capacity(patterns.len());
    for &pat in patterns {
      if !seen.insert(pat) || record.patterns.contains(pat) {
        continue;
      }
      new_client_subs += 1;
      if !table.patterns.contains_key(pat) {
        new_scope_patterns += 1;
      }
    }
    if record.sub_count().saturating_add(new_client_subs) > limits.max_subs_per_client {
      return Err(PubSubError::LimitExceeded);
    }
    if table.patterns.len().saturating_add(new_scope_patterns) > limits.max_patterns_per_scope {
      return Err(PubSubError::LimitExceeded);
    }
    Ok(())
  }

  pub(super) fn subscribe(
    &mut self,
    limits: &PubSubLimits,
    sub_id: u64,
    access: &Access,
    channels: &[&[u8]],
  ) -> CoreResult<Vec<PubSubFrame>, PubSubError> {
    for &ch in channels {
      check_channel_read(access, ch)?;
    }
    self.check_subscribe_limits(limits, sub_id, channels)?;
    let scope = self
      .subscribers
      .get(&sub_id)
      .ok_or(PubSubError::ClientClosed)?
      .scope;
    let mut frames = Vec::with_capacity(channels.len());
    for &raw in channels {
      let key: Rc<[u8]> = Rc::from(raw);
      let table = self
        .scopes
        .get_mut(&scope)
        .ok_or(PubSubError::ClientClosed)?;
      table
        .channels
        .entry(Rc::clone(&key))
        .or_default()
        .insert(sub_id);
      let record = self
        .subscribers
        .get_mut(&sub_id)
        .ok_or(PubSubError::ClientClosed)?;
      record.channels.insert(Rc::clone(&key));
      frames.push(PubSubFrame::Subscribe {
        channel: key,
        count: record.sub_count(),
      });
    }
    Ok(frames)
  }

  pub(super) fn unsubscribe(&mut self, sub_id: u64, channels: &[&[u8]]) -> Vec<PubSubFrame> {
    let Some(scope) = self.subscribers.get(&sub_id).map(|r| r.scope) else {
      return unsubscribe_closed_frames(channels, false);
    };
    if channels.is_empty() {
      let mut all: Vec<Rc<[u8]>> = self
        .subscribers
        .get(&sub_id)
        .map(|r| r.channels.iter().cloned().collect())
        .unwrap_or_default();
      if all.is_empty() {
        let count = self
          .subscribers
          .get(&sub_id)
          .map_or(0, SubRecord::sub_count);
        return vec![PubSubFrame::Unsubscribe {
          channel: None,
          count,
        }];
      }
      all.sort_unstable_by(|a, b| a.as_ref().cmp(b.as_ref()));
      let mut frames = Vec::with_capacity(all.len());
      for ch in all {
        let count = self.remove_channel_sub(scope, sub_id, &ch);
        frames.push(PubSubFrame::Unsubscribe {
          channel: Some(ch),
          count,
        });
      }
      return frames;
    }
    let mut frames = Vec::with_capacity(channels.len());
    for &raw in channels {
      let key: Rc<[u8]> = Rc::from(raw);
      let count = self.remove_channel_sub(scope, sub_id, &key);
      frames.push(PubSubFrame::Unsubscribe {
        channel: Some(key),
        count,
      });
    }
    frames
  }

  pub(super) fn psubscribe(
    &mut self,
    limits: &PubSubLimits,
    sub_id: u64,
    access: &Access,
    patterns: &[&[u8]],
  ) -> CoreResult<Vec<PubSubFrame>, PubSubError> {
    for &pat in patterns {
      check_pattern_read(access, pat)?;
    }
    self.check_psubscribe_limits(limits, sub_id, patterns)?;
    let scope = self
      .subscribers
      .get(&sub_id)
      .ok_or(PubSubError::ClientClosed)?
      .scope;
    let mut frames = Vec::with_capacity(patterns.len());
    for &raw in patterns {
      let key: Rc<[u8]> = Rc::from(raw);
      let table = self
        .scopes
        .get_mut(&scope)
        .ok_or(PubSubError::ClientClosed)?;
      table
        .patterns
        .entry(Rc::clone(&key))
        .or_default()
        .insert(sub_id);
      let record = self
        .subscribers
        .get_mut(&sub_id)
        .ok_or(PubSubError::ClientClosed)?;
      record.patterns.insert(Rc::clone(&key));
      frames.push(PubSubFrame::Psubscribe {
        pattern: key,
        count: record.sub_count(),
      });
    }
    Ok(frames)
  }

  pub(super) fn punsubscribe(&mut self, sub_id: u64, patterns: &[&[u8]]) -> Vec<PubSubFrame> {
    let Some(scope) = self.subscribers.get(&sub_id).map(|r| r.scope) else {
      return unsubscribe_closed_frames(patterns, true);
    };
    if patterns.is_empty() {
      let mut all: Vec<Rc<[u8]>> = self
        .subscribers
        .get(&sub_id)
        .map(|r| r.patterns.iter().cloned().collect())
        .unwrap_or_default();
      if all.is_empty() {
        let count = self
          .subscribers
          .get(&sub_id)
          .map_or(0, SubRecord::sub_count);
        return vec![PubSubFrame::Punsubscribe {
          pattern: None,
          count,
        }];
      }
      all.sort_unstable_by(|a, b| a.as_ref().cmp(b.as_ref()));
      let mut frames = Vec::with_capacity(all.len());
      for pat in all {
        let count = self.remove_pattern_sub(scope, sub_id, &pat);
        frames.push(PubSubFrame::Punsubscribe {
          pattern: Some(pat),
          count,
        });
      }
      return frames;
    }
    let mut frames = Vec::with_capacity(patterns.len());
    for &raw in patterns {
      let key: Rc<[u8]> = Rc::from(raw);
      let count = self.remove_pattern_sub(scope, sub_id, &key);
      frames.push(PubSubFrame::Punsubscribe {
        pattern: Some(key),
        count,
      });
    }
    frames
  }

  fn remove_channel_sub(&mut self, scope: PubSubScope, sub_id: u64, channel: &[u8]) -> usize {
    if let Some(table) = self.scopes.get_mut(&scope) {
      remove_from_bucket(&mut table.channels, channel, sub_id);
      if table.is_empty() {
        self.scopes.remove(&scope);
      }
    }
    if let Some(record) = self.subscribers.get_mut(&sub_id) {
      record.channels.remove(channel);
      record.sub_count()
    } else {
      0
    }
  }

  fn remove_pattern_sub(&mut self, scope: PubSubScope, sub_id: u64, pattern: &[u8]) -> usize {
    if let Some(table) = self.scopes.get_mut(&scope) {
      remove_from_bucket(&mut table.patterns, pattern, sub_id);
      if table.is_empty() {
        self.scopes.remove(&scope);
      }
    }
    if let Some(record) = self.subscribers.get_mut(&sub_id) {
      record.patterns.remove(pattern);
      record.sub_count()
    } else {
      0
    }
  }

  pub(super) fn publish_collect(
    &mut self,
    scope: &PubSubScope,
    channel: &[u8],
    payload: &[u8],
  ) -> (PublishOutcome, Vec<Rc<Notify>>) {
    let Some(table) = self.scopes.get(scope) else {
      return (PublishOutcome::default(), Vec::new());
    };
    let shared_channel: Rc<[u8]> = Rc::from(channel);
    let shared_payload: Rc<[u8]> = Rc::from(payload);
    let mut receivers = 0_usize;
    let mut evicted: HashSet<u64> = HashSet::new();
    let mut delivered: Vec<(u64, Rc<Notify>)> = Vec::new();

    if let Some(subs) = table.channels.get(channel) {
      for &sub_id in subs {
        if evicted.contains(&sub_id) {
          continue;
        }
        let Some(record) = self.subscribers.get(&sub_id) else {
          continue;
        };
        if !record.access_read || !channel.starts_with(&record.prefix) {
          continue;
        }
        let frame = PubSubFrame::Message {
          channel: Rc::clone(&shared_channel),
          payload: Rc::clone(&shared_payload),
        };
        if record.queue.borrow_mut().try_push(frame) {
          receivers += 1;
          delivered.push((sub_id, Rc::clone(&record.signal)));
        } else {
          evicted.insert(sub_id);
        }
      }
    }

    for (pattern, subs) in &table.patterns {
      if !glob_match(pattern, channel) {
        continue;
      }
      for &sub_id in subs {
        if evicted.contains(&sub_id) {
          continue;
        }
        let Some(record) = self.subscribers.get(&sub_id) else {
          continue;
        };
        if !record.access_read || !channel.starts_with(&record.prefix) {
          continue;
        }
        let frame = PubSubFrame::Pmessage {
          pattern: Rc::clone(pattern),
          channel: Rc::clone(&shared_channel),
          payload: Rc::clone(&shared_payload),
        };
        if record.queue.borrow_mut().try_push(frame) {
          receivers += 1;
          delivered.push((sub_id, Rc::clone(&record.signal)));
        } else {
          evicted.insert(sub_id);
        }
      }
    }

    let mut to_wake = Vec::with_capacity(delivered.len() + evicted.len());
    if !evicted.is_empty() {
      let dropped_in_round = delivered
        .iter()
        .filter(|(sub_id, _)| evicted.contains(sub_id))
        .count();
      receivers = receivers.saturating_sub(dropped_in_round);
    }
    for (sub_id, signal) in delivered {
      if !evicted.contains(&sub_id) {
        to_wake.push(signal);
      }
    }
    let evicted_slow = evicted.len();
    for sub_id in evicted {
      if let Some(signal) = self.remove_subscriber(sub_id, true) {
        to_wake.push(signal);
      }
    }
    (
      PublishOutcome {
        receivers,
        evicted_slow,
      },
      to_wake,
    )
  }
}

fn pattern_has_wildcard(pattern: &[u8]) -> bool {
  let mut idx = 0;
  while let Some(&byte) = pattern.get(idx) {
    match byte {
      b'*' | b'?' | b'[' => return true,
      b'\\' => idx += 2,
      _ => idx += 1,
    }
  }
  false
}

fn pattern_intersects_prefix(pattern: &[u8], prefix: &[u8]) -> bool {
  if prefix.is_empty() {
    return true;
  }
  let lit = pattern_literal_prefix(pattern);
  let common = lit.len().min(prefix.len());
  if lit[..common] != prefix[..common] {
    return false;
  }
  lit.len() >= prefix.len() || pattern_has_wildcard(pattern)
}

type SubBuckets = HashMap<Rc<[u8]>, HashSet<u64>>;

fn remove_from_bucket(buckets: &mut SubBuckets, key: &[u8], sub_id: u64) {
  let empty = if let Some(subs) = buckets.get_mut(key) {
    subs.remove(&sub_id);
    subs.is_empty()
  } else {
    false
  };
  if empty {
    buckets.remove(key);
  }
}

fn unsubscribe_closed_frames(items: &[&[u8]], is_pattern: bool) -> Vec<PubSubFrame> {
  if items.is_empty() {
    return vec![if is_pattern {
      PubSubFrame::Punsubscribe {
        pattern: None,
        count: 0,
      }
    } else {
      PubSubFrame::Unsubscribe {
        channel: None,
        count: 0,
      }
    }];
  }
  items
    .iter()
    .map(|&raw| {
      let key: Rc<[u8]> = Rc::from(raw);
      if is_pattern {
        PubSubFrame::Punsubscribe {
          pattern: Some(key),
          count: 0,
        }
      } else {
        PubSubFrame::Unsubscribe {
          channel: Some(key),
          count: 0,
        }
      }
    })
    .collect()
}
