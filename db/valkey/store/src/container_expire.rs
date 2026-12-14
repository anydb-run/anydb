//! Container expiry commands over the versioned metadata row.
//!
//! An absolute deadline already in the past deletes the container in the same
//! transaction that reads it, and the caller's secondary-index hook then
//! removes the document of the key. A future deadline only rewrites the
//! metadata row, so no index row changes.

use core::result::Result as CoreResult;

use anydb_kv::{KvClient, MutationEntry, TiKvTxn};

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore, container::ExpireCond, store::View,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `EXPIRE`: sets a relative TTL in seconds.
  pub async fn expire(&self, key: &[u8], seconds: i64) -> Result<bool> {
    self.expire_with_hook(key, seconds, &NoHook).await
  }

  /// `EXPIRE` with a secondary-index hook running in the same transaction.
  pub async fn expire_with_hook<H, E>(
    &self,
    key: &[u8],
    seconds: i64,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.expire_ms(key, seconds, 1000, hook).await
  }

  /// `PEXPIRE`: sets a relative TTL in milliseconds.
  pub async fn pexpire(&self, key: &[u8], millis: i64) -> Result<bool> {
    self.pexpire_with_hook(key, millis, &NoHook).await
  }

  /// `PEXPIRE` with a secondary-index hook running in the same transaction.
  pub async fn pexpire_with_hook<H, E>(
    &self,
    key: &[u8],
    millis: i64,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.expire_ms(key, millis, 1, hook).await
  }

  /// `EXPIREAT`: sets an absolute Unix-seconds deadline.
  pub async fn expire_at(&self, key: &[u8], seconds: i64) -> Result<bool> {
    self.expire_at_with_hook(key, seconds, &NoHook).await
  }

  /// `EXPIREAT` with a secondary-index hook running in the same transaction.
  pub async fn expire_at_with_hook<H, E>(
    &self,
    key: &[u8],
    seconds: i64,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.expire_at_ms(key, seconds, 1000, hook).await
  }

  /// `PEXPIREAT`: sets an absolute Unix-millisecond deadline.
  pub async fn pexpire_at(&self, key: &[u8], millis: i64) -> Result<bool> {
    self.pexpire_at_with_hook(key, millis, &NoHook).await
  }

  /// `PEXPIREAT` with a secondary-index hook running in the same transaction.
  pub async fn pexpire_at_with_hook<H, E>(
    &self,
    key: &[u8],
    millis: i64,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.expire_at_ms(key, millis, 1, hook).await
  }

  async fn expire_ms<H, E>(
    &self,
    key: &[u8],
    amount: i64,
    unit_ms: u64,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let Some(meta) = meta_li.pop().flatten() else {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(false);
    };
    if amount <= 0 {
      self.push_drop(key, &meta, &mut mutation_li).await?;
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(true);
    }
    let delta = u64::try_from(amount)
      .map_err(|_| Error::Overflow)?
      .checked_mul(unit_ms)
      .ok_or(Error::Overflow)?;
    let deadline = self
      .now_ms(&view)
      .checked_add(delta)
      .ok_or(Error::Overflow)?;
    let mut meta = meta;
    meta.expire_at_ms = deadline;
    Ok(self.store_expire(txn, mutation_li, key, meta).await?)
  }

  async fn expire_at_ms<H, E>(
    &self,
    key: &[u8],
    amount: i64,
    unit_ms: u64,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let Some(meta) = meta_li.pop().flatten() else {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(false);
    };
    if amount <= 0 {
      self.push_drop(key, &meta, &mut mutation_li).await?;
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(true);
    }
    let deadline = u64::try_from(amount)
      .map_err(|_| Error::Overflow)?
      .checked_mul(unit_ms)
      .ok_or(Error::Overflow)?;
    if deadline <= self.now_ms(&view) {
      self.push_drop(key, &meta, &mut mutation_li).await?;
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(true);
    }
    let mut meta = meta;
    meta.expire_at_ms = deadline;
    Ok(self.store_expire(txn, mutation_li, key, meta).await?)
  }

  /// Stores a future deadline; a TTL-only change leaves every index row as is.
  async fn store_expire(
    &self,
    txn: TiKvTxn<B>,
    mut mutation_li: Vec<MutationEntry>,
    key: &[u8],
    meta: ValkeyMeta,
  ) -> Result<bool> {
    self.push_meta(key, &meta, &mut mutation_li)?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(true)
  }

  /// `EXPIRE` with a NX/XX/GT/LT condition.
  pub async fn expire_cond(&self, key: &[u8], seconds: i64, cond: ExpireCond) -> Result<bool> {
    self
      .expire_cond_with_hook(key, seconds, cond, &NoHook)
      .await
  }

  /// `EXPIRE` with a condition and a secondary-index hook running in `txn`.
  pub async fn expire_cond_with_hook<H, E>(
    &self,
    key: &[u8],
    seconds: i64,
    cond: ExpireCond,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.expire_ms_cond(key, seconds, 1_000, cond, hook).await
  }

  /// `PEXPIRE` with a NX/XX/GT/LT condition.
  pub async fn pexpire_cond(&self, key: &[u8], millis: i64, cond: ExpireCond) -> Result<bool> {
    self
      .pexpire_cond_with_hook(key, millis, cond, &NoHook)
      .await
  }

  /// `PEXPIRE` with a condition and a secondary-index hook running in `txn`.
  pub async fn pexpire_cond_with_hook<H, E>(
    &self,
    key: &[u8],
    millis: i64,
    cond: ExpireCond,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.expire_ms_cond(key, millis, 1, cond, hook).await
  }

  async fn expire_ms_cond<H, E>(
    &self,
    key: &[u8],
    amount: i64,
    unit_ms: u64,
    cond: ExpireCond,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let Some(meta) = meta_li.pop().flatten() else {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(false);
    };
    let now = self.now_ms(&view);
    let deadline = if amount <= 0 {
      0
    } else {
      u64::try_from(amount)
        .map_err(|_| Error::Overflow)?
        .checked_mul(unit_ms)
        .and_then(|delta| now.checked_add(delta))
        .ok_or(Error::Overflow)?
    };
    if !cond.accepts(meta.expire_at_ms, deadline) {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(false);
    }
    if deadline == 0 || deadline <= now {
      self.push_drop(key, &meta, &mut mutation_li).await?;
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(true);
    }
    let mut meta = meta;
    meta.expire_at_ms = deadline;
    Ok(self.store_expire(txn, mutation_li, key, meta).await?)
  }
}
