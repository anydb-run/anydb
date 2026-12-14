//! Valkey Set membership commands over inline metadata and versioned rows.
//!
//! Every mutation runs in one optimistic transaction that also reads the
//! metadata row, so a concurrent writer of the same container forces a
//! prewrite conflict instead of losing an update. Reads use one snapshot and
//! defer expired containers to the background GC drain instead of committing
//! a delete.

use anydb_kv::{KvClient, MutationEntry};
use ihash::{HashMap, HashSet, HashSetExt};

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore,
  key::counter_shard_of,
  set::{set_inline_decode, set_is_inline, unique_member_li},
  store::View,
  store_ctx::{MetaDst, TxnCtx},
};
impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `SADD`: adds members and returns the number of newly inserted ones.
  pub async fn sadd(&self, key: &[u8], member_li: &[Vec<u8>]) -> Result<u64> {
    let member_li = unique_member_li(member_li);
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta = self.set_load_view(&view, key, &mut mutation_li).await?;
    if meta
      .as_ref()
      .is_some_and(|meta| meta.owns_external_rows() && meta.len_mode != 0)
    {
      self.share_meta(key, &mut mutation_li);
    }
    let ctx = TxnCtx {
      txn: &txn,
      view: &view,
    };
    let added = self
      .set_add_member_li(&ctx, key, meta.as_ref(), &member_li, &mut mutation_li)
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(added)
  }

  /// `SREM`: removes members and returns how many live members were removed.
  pub async fn srem(&self, key: &[u8], member_li: &[Vec<u8>]) -> Result<u64> {
    let member_li = unique_member_li(member_li);
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.set_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    if meta.owns_external_rows() && meta.len_mode != 0 {
      self.share_meta(key, &mut mutation_li);
    }
    let ctx = TxnCtx {
      txn: &txn,
      view: &view,
    };
    let removed = self
      .set_remove_member_li(&ctx, key, &meta, &member_li, &mut mutation_li)
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(removed)
  }

  /// `SISMEMBER`: whether one member belongs to the set.
  pub async fn sismember(&self, key: &[u8], member: &[u8]) -> Result<bool> {
    let view = self.snapshot_view().await?;
    let (meta, expired_li) = self.set_load_read(&view, key).await?;
    let Some(meta) = meta else {
      self.defer_expired(expired_li);
      return Ok(false);
    };
    let found = self.set_contains_member(&view, &meta, member).await;
    self.defer_expired(expired_li);
    found
  }

  /// `SMISMEMBER`: membership flags preserving request order.
  pub async fn smismember(&self, key: &[u8], member_li: &[Vec<u8>]) -> Result<Vec<bool>> {
    let view = self.snapshot_view().await?;
    let (meta, expired_li) = self.set_load_read(&view, key).await?;
    let Some(meta) = meta else {
      self.defer_expired(expired_li);
      return Ok(vec![false; member_li.len()]);
    };
    let found_li = self.set_contains_li(&view, &meta, member_li).await;
    self.defer_expired(expired_li);
    found_li
  }

  /// `SCARD`: number of live members.
  pub async fn scard(&self, key: &[u8]) -> Result<u64> {
    let view = self.snapshot_view().await?;
    let (meta, expired_li) = self.set_load_read(&view, key).await?;
    let Some(meta) = meta else {
      self.defer_expired(expired_li);
      return Ok(0);
    };
    let card = self.set_card_view(&view, &meta).await;
    self.defer_expired(expired_li);
    card
  }

  /// `SMEMBERS`: every live member.
  pub async fn smembers(&self, key: &[u8]) -> Result<Vec<Vec<u8>>> {
    let view = self.snapshot_view().await?;
    let (meta, expired_li) = self.set_load_read(&view, key).await?;
    let Some(meta) = meta else {
      self.defer_expired(expired_li);
      return Ok(Vec::new());
    };
    let member_li = self.set_member_li(&view, &meta).await;
    self.defer_expired(expired_li);
    member_li
  }

  /// `SMOVE`: moves one member atomically from `src` to `dst`.
  pub async fn smove(&self, src: &[u8], dst: &[u8], member: &[u8]) -> Result<bool> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let key_li = [src.to_vec(), dst.to_vec()];
    let mut meta_li = self
      .set_load_key_li(&view, &key_li, &mut mutation_li)
      .await?;
    let dst_meta = meta_li.pop().flatten();
    let Some(src_meta) = meta_li.pop().flatten() else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    };
    // Both sharded sets are mutated without rewriting their metadata rows, so
    // pin both under a shared lock to conflict with a concurrent `DEL` instead
    // of stranding rows on the source or destination version.
    if src_meta.owns_external_rows() && src_meta.len_mode != 0 {
      self.share_meta(src, &mut mutation_li);
    }
    if let Some(dst_meta) = dst_meta.as_ref()
      && dst_meta.owns_external_rows()
      && dst_meta.len_mode != 0
    {
      self.share_meta(dst, &mut mutation_li);
    }
    if src == dst {
      let found = self.set_contains_member(&view, &src_meta, member).await?;
      self.finish_txn(txn, mutation_li).await?;
      return Ok(found);
    }
    let found = self.set_contains_member(&view, &src_meta, member).await?;
    if !found {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    }
    let member_li = [member.to_vec()];
    let ctx = TxnCtx {
      txn: &txn,
      view: &view,
    };
    self
      .set_remove_member_li(&ctx, src, &src_meta, &member_li, &mut mutation_li)
      .await?;
    self
      .set_add_member_li(&ctx, dst, dst_meta.as_ref(), &member_li, &mut mutation_li)
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(true)
  }

  /// Adds members to one set that is already part of the transaction.
  pub(crate) async fn set_add_member_li(
    &self,
    ctx: &TxnCtx<'_, '_, B>,
    key: &[u8],
    meta: Option<&ValkeyMeta>,
    member_li: &[Vec<u8>],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    if member_li.is_empty() {
      return Ok(0);
    }
    match meta {
      None => {
        self
          .set_store(
            ctx.txn,
            key,
            MetaDst {
              old: None,
              expire_at_ms: 0,
            },
            member_li.to_vec(),
            mutation_li,
          )
          .await?;
        u64::try_from(member_li.len()).map_err(|_| Error::TooLarge)
      }
      Some(meta) if set_is_inline(meta) => {
        let mut live = set_inline_decode(&meta.ext_header)?;
        // Borrow the live members once so a batch add costs `O(N + M)` and
        // only the genuinely new members are cloned into the container.
        let mut seen: HashSet<&[u8]> = HashSet::with_capacity(live.len() + member_li.len());
        for member in &live {
          seen.insert(member.as_slice());
        }
        let mut new_li = Vec::new();
        for member in member_li {
          if seen.insert(member.as_slice()) {
            new_li.push(member.clone());
          }
        }
        drop(seen);
        let cnt = u64::try_from(new_li.len()).map_err(|_| Error::TooLarge)?;
        if cnt > 0 {
          live.extend(new_li);
          self
            .set_store(
              ctx.txn,
              key,
              MetaDst {
                old: Some(meta),
                expire_at_ms: meta.expire_at_ms,
              },
              live,
              mutation_li,
            )
            .await?;
        }
        Ok(cnt)
      }
      Some(meta) => {
        let row_li = self
          .set_member_row_li(ctx.view, meta.version, member_li)
          .await?;
        let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
        let mut cnt = 0_u64;
        for (member, exists) in member_li.iter().zip(row_li) {
          if exists {
            continue;
          }
          let data_key = self.set_data_key_of(meta.version, member);
          mutation_li.push(MutationEntry::put(&data_key, &[]));
          let index_key = self.set_index_key_of_member(meta.version, member);
          mutation_li.push(MutationEntry::put(&index_key, &[]));
          *delta_by_slot.entry(counter_shard_of(member)).or_insert(0) += 1;
          cnt += 1;
        }
        if !delta_by_slot.is_empty() {
          self
            .counter_apply(ctx.view, key, meta, &delta_by_slot, mutation_li)
            .await?;
        }
        Ok(cnt)
      }
    }
  }

  /// Removes members from one set that is already part of the transaction.
  pub(crate) async fn set_remove_member_li(
    &self,
    ctx: &TxnCtx<'_, '_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    member_li: &[Vec<u8>],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    if member_li.is_empty() {
      return Ok(0);
    }
    if set_is_inline(meta) {
      let live = set_inline_decode(&meta.ext_header)?;
      let requested: HashSet<&[u8]> = member_li.iter().map(Vec::as_slice).collect();
      let total = live.len();
      let kept: Vec<Vec<u8>> = live
        .into_iter()
        .filter(|member| !requested.contains(member.as_slice()))
        .collect();
      let removed = u64::try_from(total - kept.len()).map_err(|_| Error::TooLarge)?;
      if removed > 0 {
        self
          .set_store(
            ctx.txn,
            key,
            MetaDst {
              old: Some(meta),
              expire_at_ms: meta.expire_at_ms,
            },
            kept,
            mutation_li,
          )
          .await?;
      }
      return Ok(removed);
    }
    let row_li = self
      .set_member_row_li(ctx.view, meta.version, member_li)
      .await?;
    let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
    let mut cnt = 0_u64;
    for (member, exists) in member_li.iter().zip(row_li) {
      if !exists {
        continue;
      }
      let data_key = self.set_data_key_of(meta.version, member);
      mutation_li.push(MutationEntry::delete(&data_key));
      let index_key = self.set_index_key_of_member(meta.version, member);
      mutation_li.push(MutationEntry::delete(&index_key));
      *delta_by_slot.entry(counter_shard_of(member)).or_insert(0) -= 1;
      cnt += 1;
    }
    if !delta_by_slot.is_empty() {
      self
        .counter_apply(ctx.view, key, meta, &delta_by_slot, mutation_li)
        .await?;
    }
    Ok(cnt)
  }
}
