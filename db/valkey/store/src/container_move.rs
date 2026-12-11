//! Cross-database container moves.

use core::{marker::PhantomData, result::Result as CoreResult};

use anydb_base::DatabaseId;
use anydb_kv::{KvClient, MutationEntry, TiKvTxn};

use crate::{
  DbFence, Error, NoHook, Result, TxnHook, ValkeyStore, ValkeyType, container_copy::live_dst_meta,
  container_stream::RowRemap, encode_meta, key::meta_key, store::View,
};

/// Hooks and replacement policy of one cross-database move.
pub struct MoveCfg<'a, Hs, Hd> {
  /// Whether a live destination container may be replaced.
  pub replace: bool,
  /// Hook bound to the source database.
  pub src_hook: &'a Hs,
  /// Hook bound to the destination database.
  pub dst_hook: &'a Hd,
}

/// Source and destination hooks of one cross-database move.
struct MoveHook<'a, Hs, Hd, E> {
  /// Hook bound to the source database.
  src_hook: &'a Hs,
  /// Hook bound to the destination database.
  dst_hook: &'a Hd,
  /// Source key reported to the source hook.
  src_key: &'a [u8],
  /// Destination key reported to the destination hook.
  dst_key: &'a [u8],
  /// Combined error type of both hooks.
  error: PhantomData<E>,
}

impl<B, Hs, Hd, E> TxnHook<B> for MoveHook<'_, Hs, Hd, E>
where
  B: KvClient + 'static,
  Hs: TxnHook<B>,
  Hd: TxnHook<B>,
  E: From<Hs::Error> + From<Hd::Error>,
{
  type Error = E;

  async fn attach<'a>(
    &'a self,
    txn: &'a mut TiKvTxn<B>,
    _key_li: &'a [&'a [u8]],
  ) -> CoreResult<Vec<Box<str>>, E> {
    let mut out = self
      .src_hook
      .attach(txn, &[self.src_key])
      .await
      .map_err(E::from)?;
    out.extend(
      self
        .dst_hook
        .attach(txn, &[self.dst_key])
        .await
        .map_err(E::from)?,
    );
    Ok(out)
  }

  async fn after_commit<'a>(&'a self, name_li: &'a [Box<str>]) -> CoreResult<(), E> {
    self.src_hook.after_commit(name_li).await.map_err(E::from)?;
    self.dst_hook.after_commit(name_li).await.map_err(E::from)
  }
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `MOVE key db`: moves one container into another logical database.
  pub async fn move_to_db(
    &self,
    src: &[u8],
    dst_db: DatabaseId,
    dst: &[u8],
    replace: bool,
  ) -> Result<bool> {
    self
      .move_to_db_with_hook(
        src,
        dst_db,
        dst,
        MoveCfg {
          replace,
          src_hook: &NoHook,
          dst_hook: &NoHook,
        },
      )
      .await
  }

  /// `MOVE key db [REPLACE]` with the source and destination index hooks.
  ///
  /// The whole move runs inside one optimistic transaction: the source
  /// version rows are rewritten under the destination physical database with
  /// the same version, the destination metadata is written and the source
  /// metadata deleted. Reusing the version is safe because a version is a
  /// globally unique transaction timestamp, so no other container can own the
  /// same interval. A replaced destination is queued for GC; the source rows
  /// are owned by the destination afterwards and are never reclaimed.
  pub async fn move_to_db_with_hook<Hs, Hd, E>(
    &self,
    src: &[u8],
    dst_db: DatabaseId,
    dst: &[u8],
    cfg: MoveCfg<'_, Hs, Hd>,
  ) -> CoreResult<bool, E>
  where
    Hs: TxnHook<B>,
    Hd: TxnHook<B>,
    Hs::Error: From<Error>,
    Hd::Error: From<Error>,
    E: From<Error> + From<Hs::Error> + From<Hd::Error>,
  {
    let MoveCfg {
      replace,
      src_hook,
      dst_hook,
    } = cfg;
    if dst_db == self.db_id {
      return Err(Error::SameObject.into());
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    // Reading the map row through the same transaction makes the move conflict
    // with a concurrent `SWAPDB`/`FLUSHDB` instead of writing the old range.
    let dst_entry = self.db_entry_in_view(&view, dst_db.get()).await?;
    let dst_fence = DbFence {
      logical_db_id: dst_db.get(),
      entry: dst_entry,
    };
    let src_fence = self.bound_fence();
    let dst_phys = dst_entry.phys;
    let (mut src_li, expired_src) = self.load_meta_view(&view, &[src.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    let mut expired_key_li = Vec::with_capacity(expired_src.len());
    for (key, meta) in &expired_src {
      self.push_drop(key, meta, &mut mutation_li)?;
      expired_key_li.push(key.as_slice());
    }
    let Some(src_meta) = src_li.pop().flatten() else {
      self
        .finish_txn_fenced_with_hook(&[src_fence], txn, mutation_li, &expired_key_li, src_hook)
        .await?;
      return Ok(false);
    };
    let dst_meta_key = meta_key(self.tenant_id, dst_phys, dst);
    self
      .keyspace
      .guard_user_key(self.tenant_id, dst_phys, &dst_meta_key)?;
    let raw = self
      .view_get_raw(&view, vec![dst_meta_key.clone()])
      .await?
      .pop()
      .flatten();
    let now = self.now_ms(&view);
    let (dst_live, dst_expired) = live_dst_meta(raw, now)?;
    if dst_live.is_some() && !replace {
      self
        .finish_txn_fenced_with_hook(&[src_fence], txn, mutation_li, &expired_key_li, src_hook)
        .await?;
      return Ok(false);
    }
    // A moved container takes a fresh version: reusing the source version could
    // overwrite a newer target container and makes the version number regress.
    let old_meta = match (dst_live.as_ref(), dst_expired.as_ref()) {
      (Some(dst), Some(expired)) => Some(if dst.version >= expired.version {
        dst
      } else {
        expired
      }),
      (Some(dst), None) => Some(dst),
      (None, Some(expired)) => Some(expired),
      (None, None) => None,
    };
    let version_anchor = match old_meta {
      Some(dst) if dst.version >= src_meta.version => dst,
      _ => &src_meta,
    };
    let version = self.next_version(&txn, Some(version_anchor)).await?;
    let source_meta_key = meta_key(self.tenant_id, self.phys_db.get(), src);
    let mut moved = src_meta.clone();
    moved.version = version;
    let move_hook = MoveHook {
      src_hook,
      dst_hook,
      src_key: src,
      dst_key: dst,
      error: PhantomData::<E>,
    };
    if src_meta.owns_external_rows() {
      // Pre-commit the relocated rows page by page so a large container never
      // builds one unbounded write set, then publish the metadata atomically.
      let stream_plan = if src_meta.kind == ValkeyType::Stream {
        Some(
          self
            .stream_version_plan(&view, self.phys_db.get(), src_meta.version)
            .await?,
        )
      } else {
        None
      };
      let remap = stream_plan
        .as_ref()
        .map_or(RowRemap::Plain, RowRemap::StreamMain);
      let copy_result = match self
        .copy_version_row_li(&view, src_meta.version, dst_fence, version, remap)
        .await
      {
        Ok(()) => match &stream_plan {
          Some(plan) => self.copy_stream_versions(&view, dst_fence, plan).await,
          None => Ok(()),
        },
        Err(err) => Err(err),
      };
      if let Err(err) = copy_result {
        self.enqueue_gc_version_db(dst_phys, version).await?;
        if let Some(plan) = &stream_plan {
          self.reclaim_stream_plan(dst_phys, plan).await?;
        }
        return Err(err.into());
      }
      let commit_txn = self.begin_txn().await?;
      let commit_view = View::Txn(&commit_txn);
      let (mut check_src_li, check_expired) =
        self.load_meta_view(&commit_view, &[src.to_vec()]).await?;
      let mut mutation_li = Vec::new();
      let mut hook_key_li = Vec::with_capacity(check_expired.len() + 1);
      for (key, meta) in &check_expired {
        self
          .push_stream_gc_of(&commit_view, self.phys_db.get(), meta, &mut mutation_li)
          .await?;
        self.push_drop(key, meta, &mut mutation_li)?;
        hook_key_li.push(key.as_slice());
      }
      let check_src = check_src_li.pop().flatten();
      let raw = self
        .view_get_raw(&commit_view, vec![dst_meta_key.clone()])
        .await?
        .pop()
        .flatten();
      let now = self.now_ms(&commit_view);
      let (check_dst, check_expired_dst) = live_dst_meta(raw, now)?;
      if let Some(meta) = &check_expired_dst {
        self
          .push_stream_gc_of(&commit_view, dst_phys, meta, &mut mutation_li)
          .await?;
        self.push_drop_db(dst_phys, dst, meta, &mut mutation_li)?;
      }
      let source_changed = check_src
        .as_ref()
        .is_none_or(|meta| meta.version != src_meta.version);
      if check_dst.is_some() && !replace {
        self.enqueue_gc_version_db(dst_phys, version).await?;
        self
          .finish_txn_fenced_with_hook(
            &[src_fence, dst_fence],
            commit_txn,
            mutation_li,
            &hook_key_li,
            &move_hook,
          )
          .await?;
        return Ok(false);
      }
      if source_changed
        || check_dst
          .as_ref()
          .is_some_and(|meta| version <= meta.version)
      {
        self.enqueue_gc_version_db(dst_phys, version).await?;
        self
          .finish_txn_fenced_with_hook(
            &[src_fence, dst_fence],
            commit_txn,
            mutation_li,
            &hook_key_li,
            &move_hook,
          )
          .await?;
        return Err(Error::VersionReuse.into());
      }
      if let Some(meta) = &check_dst {
        self
          .push_stream_gc_of(&commit_view, dst_phys, meta, &mut mutation_li)
          .await?;
        self.push_drop_db(dst_phys, dst, meta, &mut mutation_li)?;
      }
      if !hook_key_li.contains(&src) {
        hook_key_li.push(src);
      }
      if !hook_key_li.contains(&dst) {
        hook_key_li.push(dst);
      }
      mutation_li.push(MutationEntry::put(&dst_meta_key, &encode_meta(&moved)?));
      // Dropping the source row also queues its old version interval for GC in
      // the source database, so no external row survives the move.
      self
        .push_stream_gc_of(&view, self.phys_db.get(), &src_meta, &mut mutation_li)
        .await?;
      self.push_drop(src, &src_meta, &mut mutation_li)?;
      let flush_li = match self
        .commit_txn_fenced_with_hook(
          &[src_fence, dst_fence],
          commit_txn,
          mutation_li,
          &hook_key_li,
          &move_hook,
        )
        .await
      {
        Ok(flush_li) => flush_li,
        Err(err) => {
          self.enqueue_gc_version_db(dst_phys, version).await?;
          return Err(err);
        }
      };
      move_hook.after_commit(&flush_li).await?;
      return Ok(true);
    }
    if let Some(meta) = &dst_expired {
      self
        .push_stream_gc_of(&view, dst_phys, meta, &mut mutation_li)
        .await?;
      self.push_drop_db(dst_phys, dst, meta, &mut mutation_li)?;
    }
    if let Some(meta) = &dst_live {
      self
        .push_stream_gc_of(&view, dst_phys, meta, &mut mutation_li)
        .await?;
      self.push_drop_db(dst_phys, dst, meta, &mut mutation_li)?;
    }
    mutation_li.push(MutationEntry::put(&dst_meta_key, &encode_meta(&moved)?));
    mutation_li.push(MutationEntry::delete(&source_meta_key));
    let flush_li = self
      .commit_txn_fenced_with_hook(
        &[src_fence, dst_fence],
        txn,
        mutation_li,
        &[src, dst],
        &move_hook,
      )
      .await?;
    move_hook.after_commit(&flush_li).await?;
    Ok(true)
  }
}
