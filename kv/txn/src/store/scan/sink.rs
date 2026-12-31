//! Bounded scan sinks collecting pairs, keys, or batch rows with output projection.

use anydb_spi_kv::{KvBatch, KvBatchPushErr, KvErr, KvPair, KvResult, ScanStatus, ScanStop};

use super::project::ScanProjection;

pub(super) trait ScanSink {
  fn remaining(&self) -> usize;
  fn projection(&self) -> ScanProjection;
  fn push_entry(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<bool>;
  fn push_borrowed(&mut self, key: &[u8], val: &[u8]) -> KvResult<bool>;
}

pub(super) struct PairsSink {
  pub(super) out: Vec<KvPair>,
  pub(super) limit: usize,
}

impl ScanSink for PairsSink {
  fn remaining(&self) -> usize {
    self.limit.saturating_sub(self.out.len())
  }

  fn projection(&self) -> ScanProjection {
    ScanProjection::Values
  }

  fn push_entry(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<bool> {
    if self.out.len() >= self.limit {
      return Ok(false);
    }
    self.out.push(KvPair { key, val });
    Ok(true)
  }

  fn push_borrowed(&mut self, key: &[u8], val: &[u8]) -> KvResult<bool> {
    self.push_entry(key.to_vec(), val.to_vec())
  }
}

pub(super) struct KeysSink {
  pub(super) out: Vec<Vec<u8>>,
  pub(super) limit: usize,
  pub(super) byte_budget: usize,
  pub(super) used_bytes: usize,
  pub(super) truncated: bool,
}

impl KeysSink {
  fn push_key(&mut self, key: Vec<u8>) -> bool {
    let over_budget =
      !self.out.is_empty() && self.used_bytes.saturating_add(key.len()) > self.byte_budget;
    if self.out.len() >= self.limit || over_budget {
      self.truncated = true;
      return false;
    }
    self.used_bytes = self.used_bytes.saturating_add(key.len());
    self.out.push(key);
    true
  }
}

impl ScanSink for KeysSink {
  fn remaining(&self) -> usize {
    self.limit.saturating_sub(self.out.len())
  }

  fn projection(&self) -> ScanProjection {
    ScanProjection::Keys
  }

  fn push_entry(&mut self, key: Vec<u8>, _val: Vec<u8>) -> KvResult<bool> {
    Ok(self.push_key(key))
  }

  fn push_borrowed(&mut self, key: &[u8], _val: &[u8]) -> KvResult<bool> {
    Ok(self.push_key(key.to_vec()))
  }
}

pub(super) struct BatchSink<'a> {
  pub(super) out: &'a mut KvBatch,
  pub(super) limit: usize,
  pub(super) pushed: usize,
  pub(super) status: ScanStatus,
}

impl ScanSink for BatchSink<'_> {
  fn remaining(&self) -> usize {
    self.limit.saturating_sub(self.pushed)
  }

  fn projection(&self) -> ScanProjection {
    ScanProjection::Values
  }

  fn push_entry(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<bool> {
    self.push_borrowed(&key, &val)
  }

  fn push_borrowed(&mut self, key: &[u8], val: &[u8]) -> KvResult<bool> {
    if self.pushed >= self.limit {
      self.status = ScanStatus::More(ScanStop::Limit);
      return Ok(false);
    }
    match self.out.try_push_pair(key, val) {
      Ok(()) => {
        self.pushed += 1;
        Ok(true)
      }
      Err(KvBatchPushErr::BatchFull) => {
        self.status = ScanStatus::More(ScanStop::BatchFull);
        Ok(false)
      }
      Err(KvBatchPushErr::RowTooLarge) => {
        if self.pushed == 0 {
          return Err(KvErr::RowTooLarge);
        }
        self.status = ScanStatus::More(ScanStop::BatchFull);
        Ok(false)
      }
    }
  }
}
