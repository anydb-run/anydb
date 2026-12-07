//! `PFADD`, `PFCOUNT` and `PFMERGE` over sparse and dense HyperLogLogs.
//!
//! Sparse sketches stay inline in the metadata row until their pair list no
//! longer fits. Dense sketches are stored as three 4 KiB chunk rows under the
//! container version, so `DEL` only queues that version for lazy GC. Merging
//! takes the maximum register of every input without mutating any source.

use anydb_kv::{KvClient, MutationEntry};

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore, ValkeyType,
  hll::{
    HLL_DENSE_BYTES, HLL_DENSE_CHUNK_BYTES, HLL_DENSE_CHUNK_CNT, HLL_ENC_DENSE, HLL_ENC_SPARSE,
    HLL_REG_CNT, HllData, hll_estimate, hll_is_dense, hll_merge_into, hll_raw_dense,
    hll_raw_sparse, hll_sparse_decode, hll_sparse_encode, hll_sparse_fits, hll_sparse_raw,
  },
  key::chunk_key,
  store::View,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `PFADD`: adds elements and reports whether a register changed.
  pub async fn pfadd(&self, key: &[u8], item_li: &[Vec<u8>]) -> Result<bool> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta = self.hll_load_view(&view, key, &mut mutation_li).await?;
    let mut data = match &meta {
      Some(meta) => self.hll_data_view(&view, meta).await?,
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
    match data {
      HllData::Sparse(pair_li) => {
        if hll_sparse_fits(&pair_li) {
          let version = match &meta {
            Some(meta) => meta.version,
            None => self.next_version(None).await?,
          };
          self.hll_push_sparse(key, version, &pair_li, expire_at_ms, &mut mutation_li)?;
        } else {
          let raw = hll_sparse_raw(&pair_li);
          let dense = hll_raw_dense(&raw);
          self
            .hll_write_dense(key, meta.as_ref(), &dense, expire_at_ms, &mut mutation_li)
            .await?;
        }
      }
      HllData::Dense(raw) => {
        self
          .hll_write_dense(key, meta.as_ref(), &raw, expire_at_ms, &mut mutation_li)
          .await?;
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
    let mut raw = vec![0_u8; HLL_REG_CNT];
    for meta in meta_li.iter().flatten() {
      if let Err(err) = hll_meta_check(meta) {
        let _ = self.purge_expired(&expired_li).await;
        return Err(err);
      }
      let data = self.hll_data_view(&view, meta).await?;
      hll_merge_into(&mut raw, &data);
    }
    let out = hll_estimate(&raw);
    let _ = self.purge_expired(&expired_li).await;
    Ok(out)
  }

  /// `PFMERGE`: merges `dst` and every source into `dst`.
  pub async fn pfmerge(&self, dst: &[u8], src_li: &[Vec<u8>]) -> Result<()> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let dst_meta = self.hll_load_view(&view, dst, &mut mutation_li).await?;
    let mut raw = vec![0_u8; HLL_REG_CNT];
    if let Some(meta) = &dst_meta {
      let data = self.hll_data_view(&view, meta).await?;
      hll_merge_into(&mut raw, &data);
    }
    for src in src_li {
      if src.as_slice() == dst {
        continue;
      }
      let Some(meta) = self.hll_load_view(&view, src, &mut mutation_li).await? else {
        continue;
      };
      let data = self.hll_data_view(&view, &meta).await?;
      hll_merge_into(&mut raw, &data);
    }
    let expire_at_ms = dst_meta.as_ref().map_or(0, |meta| meta.expire_at_ms);
    let pair_li = hll_raw_sparse(&raw);
    let dense = dst_meta.as_ref().is_some_and(hll_is_dense);
    if dense || !hll_sparse_fits(&pair_li) {
      let packed = hll_raw_dense(&raw);
      self
        .hll_write_dense(
          dst,
          dst_meta.as_ref(),
          &packed,
          expire_at_ms,
          &mut mutation_li,
        )
        .await?;
    } else {
      let version = match &dst_meta {
        Some(meta) => meta.version,
        None => self.next_version(None).await?,
      };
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

  /// Loads the register payload of one live HyperLogLog.
  async fn hll_data_view(&self, view: &View<'_, B>, meta: &ValkeyMeta) -> Result<HllData> {
    if meta.encoding_tag() == HLL_ENC_SPARSE {
      return Ok(HllData::Sparse(hll_sparse_decode(&meta.ext_header)?));
    }
    let key_li: Vec<Vec<u8>> = (0..HLL_DENSE_CHUNK_CNT)
      .map(|idx| chunk_key(self.tenant_id, self.db_id, meta.version, idx as u32))
      .collect();
    let value_li = self.view_get_li(view, key_li).await?;
    let mut raw = vec![0_u8; HLL_DENSE_BYTES];
    for (idx, value) in value_li.into_iter().enumerate() {
      let Some(value) = value else {
        continue;
      };
      if value.len() != HLL_DENSE_CHUNK_BYTES {
        return Err(Error::CorruptHll);
      }
      let start = idx * HLL_DENSE_CHUNK_BYTES;
      raw
        .get_mut(start..start + HLL_DENSE_CHUNK_BYTES)
        .ok_or(Error::CorruptHll)?
        .copy_from_slice(&value);
    }
    Ok(HllData::Dense(raw))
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
      exact_len: i64::try_from(pair_li.len()).map_err(|_| Error::TooLarge)?,
      ext_header: hll_sparse_encode(pair_li)?,
    };
    self.push_meta(key, &meta, mutation_li)
  }

  /// Writes one dense sketch as three chunk rows.
  async fn hll_write_dense(
    &self,
    key: &[u8],
    old: Option<&ValkeyMeta>,
    raw: &[u8],
    expire_at_ms: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let version = match old {
      Some(meta) if hll_is_dense(meta) => meta.version,
      other => self.next_version(other).await?,
    };
    for idx in 0..HLL_DENSE_CHUNK_CNT {
      let start = idx * HLL_DENSE_CHUNK_BYTES;
      let chunk = raw
        .get(start..start + HLL_DENSE_CHUNK_BYTES)
        .ok_or(Error::CorruptHll)?;
      let row_key = chunk_key(self.tenant_id, self.db_id, version, idx as u32);
      mutation_li.push(MutationEntry::put(&row_key, chunk));
    }
    let meta = ValkeyMeta {
      kind: ValkeyType::Hll,
      version,
      expire_at_ms,
      encoding: HLL_ENC_DENSE,
      len_mode: 0,
      exact_len: HLL_REG_CNT as i64,
      ext_header: Vec::new(),
    };
    self.push_meta(key, &meta, mutation_li)?;
    if let Some(old) = old
      && old.version != version
    {
      self.push_gc(old, mutation_li)?;
    }
    Ok(())
  }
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
