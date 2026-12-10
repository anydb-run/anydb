//! `PFADD`, `PFCOUNT` and `PFMERGE` over inline sparse and dense HyperLogLogs.
//!
//! Sparse sketches stay inline in the metadata extension until their pair list
//! no longer fits. A dense sketch is exactly 12 KiB and also lives inline in
//! `ext_header`, so a HyperLogLog never owns external rows and `DEL` only drops
//! its metadata row. `PFCOUNT` caches the cardinality estimate in the metadata
//! length field and invalidates it on every add. `PFMERGE` loads every source
//! through one `batch_get` and takes the maximum register of every input.

use core::slice;

use anydb_kv::{KvClient, MutationEntry};

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore, ValkeyType,
  hll::{
    HLL_DENSE_BYTES, HLL_ENC_DENSE, HLL_ENC_SPARSE, HLL_REG_CNT, HllData, hll_estimate,
    hll_merge_into, hll_raw_dense, hll_raw_sparse, hll_sparse_decode, hll_sparse_encode,
    hll_sparse_fits, hll_sparse_raw,
  },
  store::View,
};

/// Stored sentinel of an invalidated `PFCOUNT` cache.
const HLL_CACHE_INVALID: i64 = -1;

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `PFADD`: adds elements and reports whether a register changed.
  pub async fn pfadd(&self, key: &[u8], item_li: &[Vec<u8>]) -> Result<bool> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta = self.hll_load_view(&view, key, &mut mutation_li).await?;
    let mut data = match &meta {
      Some(meta) => self.hll_data_view(meta)?,
      None => HllData::Sparse(Vec::new()),
    };
    let mut changed = meta.is_none();
    for item in item_li {
      changed |= data.add(item);
    }
    if !changed {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    }
    let expire_at_ms = meta.as_ref().map_or(0, |meta| meta.expire_at_ms);
    let version = match &meta {
      Some(meta) => meta.version,
      None => self.next_version(&txn, None).await?,
    };
    match data {
      HllData::Sparse(pair_li) if hll_sparse_fits(&pair_li) => {
        self.hll_push_sparse(key, version, &pair_li, expire_at_ms, &mut mutation_li)?;
      }
      HllData::Sparse(pair_li) => {
        let raw = hll_sparse_raw(&pair_li);
        let dense = hll_raw_dense(&raw);
        self.hll_push_dense(key, version, &dense, expire_at_ms, &mut mutation_li)?;
      }
      HllData::Dense(raw) => {
        self.hll_push_dense(key, version, &raw, expire_at_ms, &mut mutation_li)?;
      }
    }
    self.finish_txn(txn, mutation_li).await?;
    Ok(true)
  }

  /// `PFCOUNT`: estimated cardinality of one key or the union of several.
  pub async fn pfcount(&self, key_li: &[Vec<u8>]) -> Result<u64> {
    if key_li.is_empty() {
      return Ok(0);
    }
    let view = self.snapshot_view().await?;
    let (meta_li, expired_li) = self.load_meta_view(&view, key_li).await?;
    if key_li.len() == 1
      && let Some(Some(meta)) = meta_li.first()
    {
      hll_meta_check(meta)?;
      if let Some(cached) = hll_cached(meta)? {
        self.defer_expired(expired_li);
        return Ok(cached);
      }
    }
    let mut raw = vec![0_u8; HLL_REG_CNT];
    for meta in meta_li.iter().flatten() {
      hll_meta_check(meta)?;
      let data = self.hll_data_view(meta)?;
      hll_merge_into(&mut raw, &data);
    }
    let out = hll_estimate(&raw);
    self.defer_expired(expired_li);
    if key_li.len() == 1
      && let Some(Some(meta)) = meta_li.first()
    {
      self.hll_cache(key_li[0].clone(), meta, out).await?;
    }
    Ok(out)
  }

  /// `PFMERGE`: merges `dst` and every source into `dst`.
  ///
  /// Every metadata row is read through one `batch_get`; the dense payloads are
  /// inline, so merging never issues a per-source round trip.
  pub async fn pfmerge(&self, dst: &[u8], src_li: &[Vec<u8>]) -> Result<()> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut key_li = Vec::with_capacity(src_li.len() + 1);
    key_li.push(dst.to_vec());
    for src in src_li {
      if src.as_slice() != dst && !key_li.iter().any(|key| key == src) {
        key_li.push(src.clone());
      }
    }
    let (meta_li, expired_li) = self.load_meta_view(&view, &key_li).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li)?;
    }
    let dst_meta = meta_li.first().cloned().flatten();
    let mut raw = vec![0_u8; HLL_REG_CNT];
    for meta in meta_li.iter().flatten() {
      hll_meta_check(meta)?;
      let data = self.hll_data_view(meta)?;
      hll_merge_into(&mut raw, &data);
    }
    let expire_at_ms = dst_meta.as_ref().map_or(0, |meta| meta.expire_at_ms);
    let version = match &dst_meta {
      Some(meta) => meta.version,
      None => self.next_version(&txn, None).await?,
    };
    let pair_li = hll_raw_sparse(&raw);
    if !hll_sparse_fits(&pair_li) {
      let packed = hll_raw_dense(&raw);
      self.hll_push_dense(dst, version, &packed, expire_at_ms, &mut mutation_li)?;
    } else {
      self.hll_push_sparse(dst, version, &pair_li, expire_at_ms, &mut mutation_li)?;
    }
    self.finish_txn(txn, mutation_li).await
  }

  /// Loads one HyperLogLog metadata row and validates its encoding.
  pub(crate) async fn hll_load_view(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Option<ValkeyMeta>> {
    let (mut meta_li, expired_li) = self.load_meta_view(view, &[key.to_vec()]).await?;
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, mutation_li)?;
    }
    let meta = meta_li.pop().flatten();
    if let Some(meta) = &meta {
      hll_meta_check(meta)?;
    }
    Ok(meta)
  }

  /// Decodes the register payload carried inline by one live HyperLogLog.
  fn hll_data_view(&self, meta: &ValkeyMeta) -> Result<HllData> {
    match meta.encoding_tag() {
      HLL_ENC_SPARSE => Ok(HllData::Sparse(hll_sparse_decode(&meta.ext_header)?)),
      HLL_ENC_DENSE => {
        if meta.ext_header.len() != HLL_DENSE_BYTES {
          return Err(Error::CorruptHll);
        }
        Ok(HllData::Dense(meta.ext_header.clone()))
      }
      _ => Err(Error::CorruptMeta),
    }
  }

  /// Writes one sparse sketch back into its metadata row.
  fn hll_push_sparse(
    &self,
    key: &[u8],
    version: u64,
    pair_li: &[(u16, u8)],
    expire_at_ms: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let meta = ValkeyMeta {
      kind: ValkeyType::Hll,
      version,
      expire_at_ms,
      encoding: HLL_ENC_SPARSE,
      len_mode: 0,
      exact_len: HLL_CACHE_INVALID,
      ext_header: hll_sparse_encode(pair_li)?,
    };
    self.push_meta(key, &meta, mutation_li)
  }

  /// Writes one dense sketch inline in `ext_header`.
  fn hll_push_dense(
    &self,
    key: &[u8],
    version: u64,
    raw: &[u8],
    expire_at_ms: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    if raw.len() != HLL_DENSE_BYTES {
      return Err(Error::CorruptHll);
    }
    let meta = ValkeyMeta {
      kind: ValkeyType::Hll,
      version,
      expire_at_ms,
      encoding: HLL_ENC_DENSE,
      len_mode: 0,
      exact_len: HLL_CACHE_INVALID,
      ext_header: raw.to_vec(),
    };
    self.push_meta(key, &meta, mutation_li)
  }

  /// Persists one cardinality estimate when the cache is still stale.
  async fn hll_cache(&self, key: Vec<u8>, observed: &ValkeyMeta, estimate: u64) -> Result<()> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, slice::from_ref(&key)).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li)?;
    }
    let Some(mut meta) = meta_li.pop().flatten() else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    };
    // A concurrent `PFADD`/`PFMERGE` reuses the same container version but
    // rewrites the registers and resets the cached estimate. Comparing only the
    // version would therefore persist a stale estimate, so the register payload
    // and encoding must be unchanged as well.
    if hll_cache_stale(observed, &meta) || hll_cached(&meta)?.is_some() {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    }
    meta.exact_len = i64::try_from(estimate).unwrap_or(i64::MAX);
    self.push_meta(&key, &meta, &mut mutation_li)?;
    self.finish_txn(txn, mutation_li).await
  }
}

/// Whether the registers changed between the estimate read and the cache write.
///
/// `PFADD` and `PFMERGE` keep the container version but rewrite the register
/// payload and reset the cached estimate, so the version alone cannot tell
/// whether the observed estimate is still valid.
fn hll_cache_stale(observed: &ValkeyMeta, current: &ValkeyMeta) -> bool {
  current.version != observed.version
    || current.encoding != observed.encoding
    || current.ext_header != observed.ext_header
}

/// Validates one live HyperLogLog metadata row.
fn hll_meta_check(meta: &ValkeyMeta) -> Result<()> {
  if meta.kind != ValkeyType::Hll {
    return Err(Error::WrongType);
  }
  if meta.encoding_tag() != HLL_ENC_SPARSE && meta.encoding_tag() != HLL_ENC_DENSE {
    return Err(Error::CorruptMeta);
  }
  Ok(())
}

/// Cached cardinality of one HyperLogLog, or `None` when stale.
fn hll_cached(meta: &ValkeyMeta) -> Result<Option<u64>> {
  if meta.exact_len < 0 {
    return Ok(None);
  }
  Ok(Some(
    u64::try_from(meta.exact_len).map_err(|_| Error::CorruptHll)?,
  ))
}

#[cfg(test)]
mod tests {
  use super::hll_cache_stale;
  use crate::{ValkeyMeta, ValkeyType};

  #[test]
  fn cache_is_rejected_when_the_registers_change() {
    let observed = ValkeyMeta {
      kind: ValkeyType::Hll,
      version: 7,
      expire_at_ms: 0,
      encoding: 0,
      len_mode: 0,
      exact_len: -1,
      ext_header: vec![1, 2, 3],
    };
    assert!(!hll_cache_stale(&observed, &observed.clone()));

    let mut rewritten = observed.clone();
    rewritten.ext_header = vec![1, 2, 4];
    assert!(hll_cache_stale(&observed, &rewritten));

    let mut upgraded = observed.clone();
    upgraded.encoding = 1;
    assert!(hll_cache_stale(&observed, &upgraded));

    let mut replaced = observed.clone();
    replaced.version = 8;
    assert!(hll_cache_stale(&observed, &replaced));
  }
}
