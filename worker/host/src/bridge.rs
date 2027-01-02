//! Adapters bridging `ObjStore`, `KvStore`, and summary error records to worker SPI.

#[path = "obj.rs"]
mod obj;

use std::{
  cell::{RefCell, RefMut},
  future::Future,
  rc::Rc,
};

use anydb_rel_sys::{TRIGGER_ERROR_SCHEMA, TriggerErrorRecord};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::{
  DeleteCond, ObjErr, ObjKey, ObjMeta, ObjStore, ObjStreamStore, PutCond, PutMatch, RangeSpec,
};
use anydb_spi_rel::{RelStaticTable, RelTxn};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, SchemaId};
use anydb_spi_worker::{
  ErrorRecord, ErrorSink, ObjBody, ObjChunkSource, ObjGetExRes, ObjGetOpt, ObjGetRes, ObjHost,
  ObjListExOpt, ObjListExRes, ObjListOpt, ObjListRes, ObjOnlyIf, ObjPutExOpt, ObjPutOpt,
  ObjRichMeta, WorkerErr, WorkerResult, validate_rel_key,
};
use anydb_store::KvRelEngine;
use hio_exec::{ReclaimSlot, WeakReclaim};
pub use obj::{HttpMetaFields, ObjR2Meta, PutSidecarFields, ResolvedSidecar};
use obj::{
  MetaCacheCell, ObjStreamOps, R2_META_PREFIX, decode_sidecar, encode_sidecar, finish_put_sidecar,
  list_pages_raw, needs_uploaded_ms, only_if_matches, put_stream_payload, resolve_obj_key,
  sidecar_key, unwrap_sidecar,
};

fn opt_not_found<T>(res: Result<T, ObjErr>) -> WorkerResult<Option<T>> {
  match res {
    Ok(v) => Ok(Some(v)),
    Err(ObjErr::NotFound) => Ok(None),
    Err(e) => Err(WorkerErr::Obj(e.to_string().into())),
  }
}

type UploadClock = Rc<dyn Fn() -> u64>;
const INLINE_OBJ_BYTE: u64 = 16 * 1024;

/// Adapter implementing Cloudflare R2-compatible [`ObjHost`] directly over `ObjStore`.
#[derive(Clone)]
pub struct ObjHostAdapter<S> {
  store: S,
  scope_prefix: Option<Box<str>>,
  read_only: bool,
  clock: Option<UploadClock>,
  meta_cache: Rc<MetaCacheCell>,
  reclaim: Rc<ReclaimSlot>,
  stream_ops: Option<Rc<dyn ObjStreamOps>>,
}

impl<S: ObjStore> ObjHostAdapter<S> {
  fn with_scope(store: S, scope_prefix: Option<Box<str>>, read_only: bool) -> Self {
    Self {
      store,
      scope_prefix,
      read_only,
      clock: None,
      meta_cache: Rc::new(MetaCacheCell::default()),
      reclaim: Rc::new(ReclaimSlot::new()),
      stream_ops: None,
    }
  }

  /// Wraps an object store handle with unscoped read-write access (for system/bundle loading).
  pub fn new(store: S) -> Self {
    Self::with_scope(store, None, false)
  }

  /// Wraps an object store handle restricted to keys beneath `prefix` with optional read-only mode.
  pub fn scoped(store: S, prefix: &str, read_only: bool) -> WorkerResult<Self> {
    let trimmed = prefix.trim_matches('/');
    validate_rel_key(trimmed)?;
    let mut scope_full = String::with_capacity(trimmed.len() + 1);
    scope_full.push_str(trimmed);
    scope_full.push('/');
    if scope_full.starts_with(R2_META_PREFIX) {
      return Err(WorkerErr::EgressDenied(Box::from(
        "reserved r2 metadata scope prefix",
      )));
    }
    Ok(Self::with_scope(
      store,
      Some(scope_full.into_boxed_str()),
      read_only,
    ))
  }

  /// Clears every entry in this adapter's sidecar metadata cache and shrinks backing storage.
  pub fn clear_meta_cache(&self) {
    self.meta_cache.0.borrow_mut().clear();
  }

  /// Returns `(entry_count, tracked_bytes)` currently held by this adapter's sidecar cache.
  #[must_use]
  pub fn meta_cache_stats(&self) -> (usize, usize) {
    self.meta_cache.0.borrow().stats()
  }

  #[inline]
  fn cache(&self) -> RefMut<'_, obj::MetaCache> {
    self.meta_cache.0.borrow_mut()
  }

  #[inline]
  fn cache_insert(&self, full_key: &str, sidecar: Rc<ResolvedSidecar>) {
    if self.cache().insert(full_key, sidecar) && !self.reclaim.is_armed() {
      let _ = self
        .reclaim
        .arm(Rc::new(WeakReclaim::new(&self.meta_cache)));
    }
  }

  /// Enables chunked `ObjStreamStore::put_stream` backing when `S` implements `ObjStreamStore`.
  pub fn with_stream_store(mut self) -> Self
  where
    S: ObjStreamStore + Clone + 'static,
  {
    self.stream_ops = Some(Rc::new(self.store.clone()));
    self
  }

  /// Overrides the millisecond clock used to record upload timestamps on `put`.
  pub fn with_clock(mut self, clock: impl Fn() -> u64 + 'static) -> Self {
    self.clock = Some(Rc::new(clock));
    self
  }

  fn now_ms(&self) -> u64 {
    match &self.clock {
      Some(clock) => clock(),
      None => anydb_base::now_ms(),
    }
  }

  #[inline]
  fn resolve_key(&self, raw: &str) -> WorkerResult<ObjKey> {
    resolve_obj_key(self.scope_prefix.as_deref(), raw)
  }

  async fn resolve_sidecar_rc(
    &self,
    obj_key: &ObjKey,
    meta: &ObjMeta,
  ) -> WorkerResult<Rc<ResolvedSidecar>> {
    if let Some(cached) = self.cache().get_rc(obj_key.as_str(), meta.version) {
      return Ok(cached);
    }
    let meta_key = sidecar_key(obj_key)?;
    let resolved = match opt_not_found(self.store.get(&meta_key).await)? {
      Some(obj) => {
        let wire = decode_sidecar(&obj.data)?;
        if wire.obj_version.is_some_and(|ver| ver != meta.version) {
          ResolvedSidecar::empty(meta.version, None)
        } else {
          ResolvedSidecar::from_wire(meta.version, wire)
        }
      }
      None => ResolvedSidecar::empty(meta.version, None),
    };
    let rc = Rc::new(resolved);
    self.cache_insert(obj_key.as_str(), Rc::clone(&rc));
    Ok(rc)
  }

  /// Resolves sidecar metadata for a known object version using the cache before hitting `~r2meta/`.
  pub async fn resolve_sidecar(
    &self,
    obj_key: &ObjKey,
    meta: &ObjMeta,
  ) -> WorkerResult<ResolvedSidecar> {
    Ok(unwrap_sidecar(
      self.resolve_sidecar_rc(obj_key, meta).await?,
    ))
  }

  /// Reads persisted R2 HTTP/custom metadata (`content_type` and `custom_meta`) for `key`.
  ///
  /// Returns `Ok(None)` when the object does not exist.
  pub async fn r2_meta(&self, key: &str) -> WorkerResult<Option<ObjR2Meta>> {
    let obj_key = self.resolve_key(key)?;
    let meta_key = sidecar_key(&obj_key)?;
    let wire = match opt_not_found(self.store.get(&meta_key).await)? {
      Some(obj) => {
        let w = decode_sidecar(&obj.data)?;
        if w.obj_version.is_none() {
          return Ok(Some(ObjR2Meta {
            content_type: w.content_type,
            custom_meta: w.custom_meta,
          }));
        }
        Some(w)
      }
      None => None,
    };
    let Some(head_meta) = opt_not_found(self.store.head(&obj_key).await)? else {
      return Ok(None);
    };
    let sidecar = match wire {
      Some(w) if w.obj_version == Some(head_meta.version) => {
        ResolvedSidecar::from_wire(head_meta.version, w)
      }
      Some(_) => ResolvedSidecar::empty(head_meta.version, None),
      None => {
        let ts = self
          .cache()
          .get_uploaded_ms(obj_key.as_str(), head_meta.version);
        ResolvedSidecar::empty(head_meta.version, ts)
      }
    };
    let rc = Rc::new(sidecar);
    self.cache_insert(obj_key.as_str(), Rc::clone(&rc));
    Ok(Some(rc.to_r2_meta()))
  }

  async fn check_only_if(
    &self,
    obj_key: &ObjKey,
    meta: &ObjMeta,
    cond: ObjOnlyIf,
  ) -> WorkerResult<bool> {
    let uploaded_ms = if needs_uploaded_ms(cond) {
      self.resolve_sidecar_rc(obj_key, meta).await?.uploaded_ms
    } else {
      None
    };
    Ok(only_if_matches(meta, uploaded_ms, cond))
  }

  fn to_meta(&self, mut meta: ObjMeta) -> Option<ObjMeta> {
    let Some(prefix) = &self.scope_prefix else {
      return Some(meta);
    };
    let rel = meta.key.as_str().strip_prefix(prefix.as_ref())?;
    meta.key = ObjKey::parse(rel).ok()?;
    Some(meta)
  }

  fn ensure_writable(&self) -> WorkerResult<()> {
    if self.read_only {
      return Err(WorkerErr::EgressDenied(Box::from(
        "bucket binding is read-only",
      )));
    }
    Ok(())
  }

  /// Reads an exact byte slice from `key` without whole-object buffering.
  pub async fn read_range(&self, key: &str, range: RangeSpec) -> WorkerResult<Vec<u8>> {
    let obj_key = self.resolve_key(key)?;
    self
      .store
      .range_read(&obj_key, range)
      .await
      .map_err(|e| WorkerErr::Obj(e.to_string().into()))
  }

  fn preflight_sidecar(&self, fields: &PutSidecarFields, uploaded_ms: u64) -> WorkerResult<()> {
    if !fields.is_empty() && fields.estimated_max_bytes() > anydb_spi_obj::MAX_SMALL_OBJ_BYTE {
      drop(encode_sidecar(fields, uploaded_ms, None)?);
    }
    Ok(())
  }

  async fn finalize_put(
    &self,
    obj_key: &ObjKey,
    meta: ObjMeta,
    uploaded_ms: u64,
    fields: PutSidecarFields,
  ) -> WorkerResult<Option<(ObjMeta, Rc<ResolvedSidecar>)>> {
    let (resolved, _) =
      match finish_put_sidecar(&self.store, obj_key, &meta, uploaded_ms, fields).await {
        Ok(res) => res,
        Err(err) => {
          self.cache().remove(obj_key.as_str());
          return Err(err);
        }
      };
    let rc = Rc::new(resolved);
    self.cache_insert(obj_key.as_str(), Rc::clone(&rc));
    Ok(self.to_meta(meta).map(|m| (m, rc)))
  }

  async fn put_with_fields_rc(
    &self,
    obj_key: &ObjKey,
    cond: PutCond,
    data: &[u8],
    fields: PutSidecarFields,
  ) -> WorkerResult<Option<(ObjMeta, Rc<ResolvedSidecar>)>> {
    let uploaded_ms = self.now_ms();
    self.preflight_sidecar(&fields, uploaded_ms)?;
    let meta = match self.store.put(obj_key, data, cond).await {
      Ok(meta) => meta,
      Err(ObjErr::AlreadyExists) => return Ok(None),
      Err(e) => return Err(WorkerErr::Obj(e.to_string().into())),
    };
    self.finalize_put(obj_key, meta, uploaded_ms, fields).await
  }

  /// Writes an object with full HTTP/custom metadata, skipping `~r2meta/` when empty.
  pub async fn put_with_fields(
    &self,
    key: &str,
    data: &[u8],
    cond: PutCond,
    fields: PutSidecarFields,
  ) -> WorkerResult<Option<(ObjMeta, ResolvedSidecar)>> {
    self.ensure_writable()?;
    let obj_key = self.resolve_key(key)?;
    Ok(
      self
        .put_with_fields_rc(&obj_key, cond, data, fields)
        .await?
        .map(|(meta, rc)| (meta, unwrap_sidecar(rc))),
    )
  }

  async fn put_stream_with_fields_rc<F, Fut>(
    &self,
    obj_key: &ObjKey,
    cond: PutCond,
    fields: PutSidecarFields,
    next_chunk: F,
  ) -> WorkerResult<Option<(ObjMeta, Rc<ResolvedSidecar>)>>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = WorkerResult<Option<Vec<u8>>>>,
  {
    let uploaded_ms = self.now_ms();
    self.preflight_sidecar(&fields, uploaded_ms)?;
    let Some(meta) = put_stream_payload(
      &self.store,
      self.stream_ops.as_ref(),
      obj_key,
      cond,
      next_chunk,
    )
    .await?
    else {
      return Ok(None);
    };
    self.finalize_put(obj_key, meta, uploaded_ms, fields).await
  }

  /// Streams an object upload from chunks, using `ObjStreamStore` when enabled.
  pub async fn put_stream_with_fields<F, Fut>(
    &self,
    key: &str,
    cond: PutCond,
    fields: PutSidecarFields,
    next_chunk: F,
  ) -> WorkerResult<Option<(ObjMeta, ResolvedSidecar)>>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = WorkerResult<Option<Vec<u8>>>>,
  {
    self.ensure_writable()?;
    let obj_key = self.resolve_key(key)?;
    Ok(
      self
        .put_stream_with_fields_rc(&obj_key, cond, fields, next_chunk)
        .await?
        .map(|(meta, rc)| (meta, unwrap_sidecar(rc))),
    )
  }

  /// Deletes a batch of keys, returning the indices in `key_li` that actually existed.
  pub async fn delete_batch_idx(&self, key_li: &[&str]) -> WorkerResult<Vec<usize>> {
    self.ensure_writable()?;
    let mut deleted_idx_li = Vec::new();
    for (idx, raw) in key_li.iter().enumerate() {
      let obj_key = self.resolve_key(raw)?;
      self.cache().remove(obj_key.as_str());
      // Delete sidecar first so a failed sidecar removal cannot leave an orphaned `~r2meta/` row.
      let skey = sidecar_key(&obj_key)?;
      let _ = opt_not_found(self.store.delete(&skey, DeleteCond::any()).await)?;
      let existed = self
        .store
        .delete(&obj_key, DeleteCond::any())
        .await
        .map_err(|e| WorkerErr::Obj(e.to_string().into()))?;
      if existed {
        deleted_idx_li.push(idx);
      }
    }
    Ok(deleted_idx_li)
  }

  fn get_precond_fail(&self, meta: ObjMeta) -> ObjGetRes {
    match self.to_meta(meta) {
      Some(meta) => ObjGetRes::PreconditionFailed(meta),
      None => ObjGetRes::NotFound,
    }
  }

  async fn prepare_put_ex(
    &self,
    key: &str,
    cond: PutCond,
    only_if: Option<ObjOnlyIf>,
  ) -> WorkerResult<Option<(ObjKey, PutCond)>> {
    self.ensure_writable()?;
    let obj_key = self.resolve_key(key)?;
    Ok(
      self
        .resolve_put_cond(&obj_key, cond, only_if)
        .await?
        .map(|resolved| (obj_key, resolved)),
    )
  }

  async fn resolve_put_cond(
    &self,
    obj_key: &ObjKey,
    mut cond: PutCond,
    only_if: Option<ObjOnlyIf>,
  ) -> WorkerResult<Option<PutCond>> {
    let Some(oi) = only_if else {
      return Ok(Some(cond));
    };
    match self.store.head(obj_key).await {
      Ok(existing) => {
        if !self.check_only_if(obj_key, &existing, oi).await? {
          return Ok(None);
        }
        if matches!(cond.match_cond, PutMatch::Overwrite) {
          cond.match_cond = PutMatch::IfVersion(existing.version);
        }
        Ok(Some(cond))
      }
      Err(ObjErr::NotFound) => {
        if oi.etag_matches.is_some()
          || oi.uploaded_before_ms.is_some()
          || oi.uploaded_after_ms.is_some()
        {
          return Ok(None);
        }
        Ok(Some(cond))
      }
      Err(e) => Err(WorkerErr::Obj(e.to_string().into())),
    }
  }
}

impl<S: ObjStore> ObjHost for ObjHostAdapter<S> {
  async fn head(&self, key: &str) -> WorkerResult<Option<ObjMeta>> {
    let obj_key = self.resolve_key(key)?;
    Ok(opt_not_found(self.store.head(&obj_key).await)?.and_then(|meta| self.to_meta(meta)))
  }

  async fn get(&self, key: &str, opt: ObjGetOpt) -> WorkerResult<ObjGetRes> {
    let obj_key = self.resolve_key(key)?;
    let (meta, data) = match opt.range {
      Some(r) => {
        let Some(meta) = opt_not_found(self.store.head(&obj_key).await)? else {
          return Ok(ObjGetRes::NotFound);
        };
        if let Some(cond) = opt.only_if
          && !self.check_only_if(&obj_key, &meta, cond).await?
        {
          return Ok(self.get_precond_fail(meta));
        }
        let Some(data) = opt_not_found(self.store.range_read(&obj_key, r).await)? else {
          return Ok(ObjGetRes::NotFound);
        };
        (meta, data)
      }
      None => {
        let Some(obj) = opt_not_found(self.store.get(&obj_key).await)? else {
          return Ok(ObjGetRes::NotFound);
        };
        if let Some(cond) = opt.only_if
          && !self.check_only_if(&obj_key, &obj.meta, cond).await?
        {
          return Ok(self.get_precond_fail(obj.meta));
        }
        (obj.meta, obj.data)
      }
    };
    match self.to_meta(meta) {
      Some(meta) => Ok(ObjGetRes::Body(ObjBody {
        meta,
        range: opt.range,
        data,
      })),
      None => Ok(ObjGetRes::NotFound),
    }
  }

  async fn put(&self, key: &str, data: &[u8], opt: ObjPutOpt) -> WorkerResult<Option<ObjMeta>> {
    self.ensure_writable()?;
    let obj_key = self.resolve_key(key)?;
    let fields = PutSidecarFields {
      http_meta: HttpMetaFields {
        content_type: opt.content_type,
        ..HttpMetaFields::default()
      },
      custom_meta: opt.custom_meta,
      storage_class: None,
    };
    let res = self
      .put_with_fields_rc(&obj_key, opt.cond, data, fields)
      .await?;
    Ok(res.map(|(meta, _)| meta))
  }

  async fn delete_batch(&self, key_li: &[&str]) -> WorkerResult<usize> {
    Ok(self.delete_batch_idx(key_li).await?.len())
  }

  async fn list(&self, opt: ObjListOpt) -> WorkerResult<ObjListRes> {
    let (raw_meta_li, delimited_prefix_li, truncated, cursor) =
      list_pages_raw(&self.store, self.scope_prefix.as_deref(), &opt).await?;
    let object_li = raw_meta_li
      .into_iter()
      .filter_map(|m| self.to_meta(m))
      .collect();
    Ok(ObjListRes {
      object_li,
      delimited_prefix_li,
      truncated,
      cursor,
    })
  }

  async fn head_ex(&self, key: &str) -> WorkerResult<Option<ObjRichMeta>> {
    let obj_key = self.resolve_key(key)?;
    let Some(meta) = opt_not_found(self.store.head(&obj_key).await)? else {
      return Ok(None);
    };
    let sidecar = self.resolve_sidecar_rc(&obj_key, &meta).await?;
    Ok(
      self
        .to_meta(meta)
        .map(|m| sidecar.to_rich_meta(m, true, true)),
    )
  }

  async fn get_ex(&self, key: &str, opt: ObjGetOpt) -> WorkerResult<ObjGetExRes> {
    let obj_key = self.resolve_key(key)?;
    let Some(meta) = opt_not_found(self.store.head(&obj_key).await)? else {
      return Ok(ObjGetExRes::NotFound);
    };
    let pre = if opt.only_if.is_some_and(needs_uploaded_ms) {
      Some(self.resolve_sidecar_rc(&obj_key, &meta).await?)
    } else {
      None
    };
    let ts = pre.as_ref().and_then(|s| s.uploaded_ms);
    let matched = opt.only_if.is_none_or(|c| only_if_matches(&meta, ts, c));
    let sidecar = match pre {
      Some(s) => s,
      None => self.resolve_sidecar_rc(&obj_key, &meta).await?,
    };
    if !matched {
      return Ok(match self.to_meta(meta) {
        Some(m) => ObjGetExRes::PreconditionFailed(sidecar.to_rich_meta(m, true, true)),
        None => ObjGetExRes::NotFound,
      });
    }
    let total_len = meta.size_byte;
    let Some(rel_meta) = self.to_meta(meta) else {
      return Ok(ObjGetExRes::NotFound);
    };
    let rich = sidecar.to_rich_meta(rel_meta, true, true);
    let (off, end, range) = match opt.range {
      Some(r) => {
        let (off, end) = r
          .resolve(total_len)
          .map_err(|e| WorkerErr::Obj(e.to_string().into()))?;
        (off, end, Some(r))
      }
      None => (0, total_len, None),
    };
    let slice_len = end - off;
    if slice_len == 0 {
      return Ok(ObjGetExRes::Inline {
        meta: rich,
        range,
        data: Vec::new(),
      });
    }
    if slice_len <= INLINE_OBJ_BYTE {
      let data = match range {
        Some(r) => self.store.range_read(&obj_key, r).await,
        None => self.store.get(&obj_key).await.map(|o| o.data),
      };
      return Ok(match opt_not_found(data)? {
        Some(data) => ObjGetExRes::Inline {
          meta: rich,
          range,
          data,
        },
        None => ObjGetExRes::NotFound,
      });
    }
    Ok(ObjGetExRes::Stream {
      meta: rich,
      range,
      total_len,
      offset: off,
      remaining: slice_len,
    })
  }

  async fn read_chunk(&self, key: &str, offset: u64, len: usize) -> WorkerResult<Vec<u8>> {
    let len_u32 =
      u32::try_from(len).map_err(|_| WorkerErr::Obj(Box::from("read_chunk length exceeds u32")))?;
    self
      .read_range(
        key,
        RangeSpec {
          off: offset,
          len: len_u32,
        },
      )
      .await
  }

  async fn put_ex(
    &self,
    key: &str,
    data: &[u8],
    opt: ObjPutExOpt,
  ) -> WorkerResult<Option<ObjRichMeta>> {
    let fields = PutSidecarFields::from_put_ex(&opt);
    let Some((obj_key, cond)) = self.prepare_put_ex(key, opt.cond, opt.only_if).await? else {
      return Ok(None);
    };
    let res = self
      .put_with_fields_rc(&obj_key, cond, data, fields)
      .await?;
    Ok(res.map(|(meta, sidecar)| sidecar.to_rich_meta(meta, true, true)))
  }

  async fn put_stream<CS: ObjChunkSource>(
    &self,
    key: &str,
    opt: ObjPutExOpt,
    src: &mut CS,
  ) -> WorkerResult<Option<ObjRichMeta>> {
    let fields = PutSidecarFields::from_put_ex(&opt);
    let Some((obj_key, cond)) = self.prepare_put_ex(key, opt.cond, opt.only_if).await? else {
      return Ok(None);
    };
    let src_slot = Rc::new(RefCell::new(Some(src)));
    let res = self
      .put_stream_with_fields_rc(&obj_key, cond, fields, || {
        let src_slot = Rc::clone(&src_slot);
        async move {
          let s = src_slot
            .borrow_mut()
            .take()
            .ok_or_else(|| WorkerErr::Obj(Box::from("concurrent put_stream chunk read")))?;
          let res = s.next_chunk().await;
          *src_slot.borrow_mut() = Some(s);
          let chunk = res?;
          Ok((!chunk.is_empty()).then_some(chunk))
        }
      })
      .await?;
    Ok(res.map(|(meta, sidecar)| sidecar.to_rich_meta(meta, true, true)))
  }

  async fn list_ex(&self, opt: ObjListExOpt) -> WorkerResult<ObjListExRes> {
    let (raw_meta_li, delimited_prefix_li, truncated, cursor) =
      list_pages_raw(&self.store, self.scope_prefix.as_deref(), &opt.base).await?;
    let need_sidecar = opt.include_http_meta || opt.include_custom_meta;
    let mut object_li = Vec::with_capacity(raw_meta_li.len());
    for raw_meta in raw_meta_li {
      let row = if need_sidecar {
        let sidecar = self.resolve_sidecar_rc(&raw_meta.key, &raw_meta).await?;
        self.to_meta(raw_meta).map(|rel_meta| {
          sidecar.to_rich_meta(rel_meta, opt.include_http_meta, opt.include_custom_meta)
        })
      } else {
        let uploaded_ms = self
          .cache()
          .get_uploaded_ms(raw_meta.key.as_str(), raw_meta.version)
          .unwrap_or(0);
        self.to_meta(raw_meta).map(|rel_meta| ObjRichMeta {
          meta: rel_meta,
          uploaded_ms,
          http_meta: Default::default(),
          custom_meta: Vec::new(),
        })
      };
      if let Some(item) = row {
        object_li.push(item);
      }
    }
    Ok(ObjListExRes {
      object_li,
      delimited_prefix_li,
      truncated,
      cursor,
    })
  }
}

fn deterministic_err_code(code: &str) -> u16 {
  match code {
    "LOOP_DEPTH_EXCEEDED" => 1001,
    "TIMEOUT" => 1002,
    "EGRESS_DENIED" => 1003,
    "IO" => 1004,
    "HTTP_STATUS" | "HTTP_ERROR" => 1005,
    "BAD_RESPONSE" => 1006,
    "DB_ERROR" | "STORE_ERROR" => 1007,
    "EXEC_FAILED" | "INVOCATION_FAILED" => 1008,
    "REJECTED" | "RULE_REJECTED" => 1009,
    "CRON_EXEC_FAILED" => 1010,
    "CRON_EXEC_TIMEOUT" => 1011,
    "BATCH_SHORT_REPLY" => 1012,
    "RETRY_EXHAUSTED" => 1013,
    // Deterministic fallback code for unmapped worker error labels.
    _ => 1999,
  }
}

pub(crate) fn trigger_error_rel_engine<S: KvStore + Clone>(store: S) -> KvRelEngine<S> {
  let rel = KvRelEngine::new(store);
  rel.register_static_table(&TRIGGER_ERROR_SCHEMA);
  rel.register_table(TRIGGER_ERROR_SCHEMA.to_table_meta());
  rel
}

/// Persists terminal worker/trigger failures into the unified R03 `trigger_error` table (`8`).
#[derive(Clone)]
pub struct KvErrorSink<S> {
  rel: KvRelEngine<S>,
}

impl<S: KvStore + Clone> KvErrorSink<S> {
  /// Wraps a KV store handle used as the unified R03 `trigger_error` sink.
  pub fn new(store: S) -> Self {
    Self {
      rel: trigger_error_rel_engine(store),
    }
  }
}

impl<S: KvStore + Clone> ErrorSink for KvErrorSink<S> {
  async fn record_error(&self, rec: ErrorRecord) -> WorkerResult<()> {
    let row = TriggerErrorRecord {
      error_id: rec.event_id,
      tenant_id: rec.tenant_id.get(),
      rule_id: 0,
      event_id: rec.event_id,
      hop_depth: 0,
      code: deterministic_err_code(rec.err_code.as_ref()),
      message: format!(
        "{}: {} (attempt={})",
        rec.err_code, rec.err_msg, rec.attempt
      ),
      occurred_ms: rec.ts.physical_ms,
    };
    let mut txn = self
      .rel
      .begin(
        rec.tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::TRIGGER_ERROR,
      )
      .await
      .map_err(|e| WorkerErr::Db(e.to_string().into()))?;
    TriggerErrorRecord::put(&mut txn, &row)
      .await
      .map_err(|e| WorkerErr::Db(e.to_string().into()))?;
    txn
      .commit()
      .await
      .map(|_| ())
      .map_err(|e| WorkerErr::Db(e.to_string().into()))
  }
}
