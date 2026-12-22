//! Bounded constant-memory streaming cursor over a tenant system table.

use anydb_kv_spi::{KeyRange, KvPair, KvStore};
use anydb_tenant_spi::{SysPredOp, SysPredicate, SysRow, SysRowCursor, SysScanReq};
use anydb_tenant_spi::TableError;
use ordkey::next_key;

use crate::{Error, decode_stored, prefix_upper};
use crate::key::tenant_main_prefix;

/// Internal page size that bounds per-call KV scan amplification.
pub const CURSOR_PAGE: usize = 64;

/// Constant-memory async cursor over one tenant control-plane table.
pub struct SysCursor<S: KvStore + Clone> {
  store: S,
  start: Vec<u8>,
  end: Vec<u8>,
  next_start: Option<Vec<u8>>,
  remaining: usize,
  predicate_li: Vec<SysPredicate>,
  buf: Vec<KvPair>,
  pos: usize,
  exhausted: bool,
}

impl<S: KvStore + Clone> SysCursor<S> {
  /// Creates a cursor over the primary row range of `req`.
  pub async fn new(mut store: S, req: SysScanReq) -> crate::Result<Self> {
    if req.include_subtree {
      return Err(Error::Unsupported("subtree scan is resolved by the tenant core"));
    }
    let prefix = tenant_main_prefix(req.tenant_id, req.table);
    let end = match req.end {
      Some(end) => end,
      None => prefix_upper(&prefix).ok_or(Error::InvalidKey("unbounded table prefix"))?,
    };
    let start = match req.start {
      Some(start) if start.as_slice() >= prefix.as_slice() && start < end => start,
      _ => prefix,
    };
    if start >= end {
      return Ok(Self {
        store,
        start,
        end,
        next_start: None,
        remaining: 0,
        predicate_li: req.predicate_li,
        buf: Vec::new(),
        pos: 0,
        exhausted: true,
      });
    }
    let remaining = if req.limit == 0 {
      anydb_tenant_spi::DEFAULT_SCAN_LIMIT
    } else {
      req.limit
    };
    let _ = &mut store;
    Ok(Self {
      store,
      start,
      end,
      next_start: None,
      remaining,
      predicate_li: req.predicate_li,
      buf: Vec::new(),
      pos: 0,
      exhausted: false,
    })
  }

  /// Returns the next matching row.
  pub async fn next_row(&mut self) -> crate::Result<Option<SysRow>> {
    loop {
      if self.remaining == 0 || self.exhausted {
        return Ok(None);
      }
      if self.pos < self.buf.len() {
        let pair = self.buf[self.pos].clone();
        self.pos += 1;
        if !self.matches(&pair.val) {
          continue;
        }
        self.remaining -= 1;
        return Ok(Some(SysRow {
          key: pair.key,
          value: pair.val,
        }));
      }
      let page_limit = self.remaining.min(CURSOR_PAGE);
      let start = match self.next_start.take() {
        Some(key) => key,
        None => self.start.clone(),
      };
      if start >= self.end {
        self.exhausted = true;
        return Ok(None);
      }
      let range = KeyRange {
        start,
        end: self.end.clone(),
        reverse: false,
        limit: page_limit,
      };
      let pair_li = self.store.scan(&range, None, None).await?;
      if pair_li.is_empty() {
        self.exhausted = true;
        return Ok(None);
      }
      let last_key = pair_li
        .last()
        .map(|pair| next_key(&pair.key))
        .ok_or(Error::InvalidKey("empty scan page"))?;
      self.next_start = Some(last_key);
      self.buf = pair_li;
      self.pos = 0;
    }
  }

  /// Returns the next matching row through the SPI trait result type.
  pub async fn next_spi(&mut self) -> anydb_tenant_spi::TableResult<Option<SysRow>> {
    self
      .next_row()
      .await
      .map_err(|err| match err {
        Error::Kv(kv) => TableError::Backend(kv.to_string()),
        Error::Contract(err) => TableError::Contract(err),
        other => TableError::Cursor(other.to_string()),
      })
  }

  fn matches(&self, encoded_value: &[u8]) -> bool {
    if self.predicate_li.is_empty() {
      return true;
    }
    let payload = decode_stored(encoded_value)
      .map(|stored| stored.payload)
      .unwrap_or_else(|_| encoded_value.to_vec());
    self
      .predicate_li
      .iter()
      .all(|predicate| predicate_matches(&payload, predicate))
  }
}

impl<S: KvStore + Clone> SysRowCursor for SysCursor<S> {
  async fn next(&mut self) -> anydb_tenant_spi::TableResult<Option<SysRow>> {
    self.next_spi().await
  }
}

/// Applies one raw-value predicate. Column 0 addresses the stored payload.
fn predicate_matches(payload: &[u8], predicate: &SysPredicate) -> bool {
  if predicate.column != 0 {
    return true;
  }
  match predicate.op {
    SysPredOp::Eq => payload == predicate.value.as_slice(),
    SysPredOp::Ne => payload != predicate.value.as_slice(),
    SysPredOp::Prefix => payload.starts_with(&predicate.value),
    SysPredOp::Gte => payload >= predicate.value.as_slice(),
    SysPredOp::Lte => payload <= predicate.value.as_slice(),
  }
}

