//! Adapters bridging `ObjStore`, `KvStore`, and summary error records to worker SPI.

#[path = "obj.rs"]
mod obj;

use std::{cell::RefCell, future::Future, rc::Rc};

use anydb_rel_sys::{TRIGGER_ERROR_SCHEMA, TriggerErrorRecord};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::{
  DeleteCond, MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjMeta, ObjStore, ObjStreamStore, PutCond,
  PutMatch, RangeSpec, StreamPutInit,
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
use obj::{
  DynChunkReader, MetaCacheCell, ObjStreamOps, R2_META_PREFIX, decode_sidecar, encode_sidecar,
  finish_put_sidecar, list_pages_raw, needs_uploaded_ms, only_if_matches, sidecar_key,
};
pub use obj::{HttpMetaFields, ObjR2Meta, PutSidecarFields, ResolvedSidecar};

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
  /// Wraps an object store handle with unscoped read-write access (for system/bundle loading).
  pub fn new(store: S) -> Self {
    Self {
      store,
      scope_prefix: None,
      read_only: false,
      clock: None,
      meta_cache: Rc::new(MetaCacheCell::default()),
      reclaim: Rc::new(ReclaimSlot::new()),
      stream_ops: None,
    }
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
    Ok(Self {
      store,
      scope_prefix: Some(scope_full.into_boxed_str()),
      read_only,
      clock: None,
      meta_cache: Rc::new(MetaCacheCell::default()),
      reclaim: Rc::new(ReclaimSlot::new()),
      stream_ops: None,
    })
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
  fn cache_get_rc(&self, full_key: &str, version: u64) -> Option<Rc<ResolvedSidecar>> {
    self.meta_cache.0.borrow_mut().get_rc(full_key, version)
  }

  #[inline]
  fn cache_get_uploaded_ms(&self, full_key: &str, version: u64) -> Option<u64> {
    self
      .meta_cache
      .0
      .borrow_mut()
      .get_uploaded_ms(full_key, version)
  }

  #[inline]
  fn cache_insert(&self, full_key: &str, sidecar: Rc<ResolvedSidecar>) {
    if self.meta_cache.0.borrow_mut().insert(full_key, sidecar) && !self.reclaim.is_armed() {
      let _ = self
        .reclaim
        .arm(Rc::new(WeakReclaim::new(&self.meta_cache)));
    }
  }

  #[inline]
  fn cache_remove(&self, full_key: &str) {
    self.meta_cache.0.borrow_mut().remove(full_key);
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

  fn resolve_key(&self, raw: &str) -> WorkerResult<ObjKey> {
    validate_rel_key(raw)?;
    match &self.scope_prefix {
      Some(prefix) => {
        let mut full = String::with_capacity(prefix.len() + raw.len());
        full.push_str(prefix);
        full.push_str(raw);
        if full.starts_with(R2_META_PREFIX) {
          return Err(WorkerErr::EgressDenied(Box::from(
            "reserved r2 metadata key prefix",
          )));
        }
        ObjKey::parse(&full).map_err(|e| WorkerErr::Obj(e.to_string().into()))
      }
      None => {
        if raw.starts_with(R2_META_PREFIX) {
          return Err(WorkerErr::EgressDenied(Box::from(
            "reserved r2 metadata key prefix",
          )));
        }
        ObjKey::parse(raw).map_err(|e| WorkerErr::Obj(e.to_string().into()))
      }
    }
  }

  async fn resolve_sidecar_rc(
    &self,
    obj_key: &ObjKey,
    meta: &ObjMeta,
  ) -> WorkerResult<Rc<ResolvedSidecar>> {
    if let Some(cached) = self.cache_get_rc(obj_key.as_str(), meta.version) {
      return Ok(cached);
    }
    let meta_key = sidecar_key(obj_key)?;
    let resolved = match self.store.get(&meta_key).await {
      Ok(obj) => {
        let wire = decode_sidecar(&obj.data)?;
        if wire.obj_version.is_some_and(|ver| ver != meta.version) {
          ResolvedSidecar::empty(meta.version, None)
        } else {
          ResolvedSidecar::from_wire(meta.version, wire)
        }
      }
      Err(ObjErr::NotFound) => ResolvedSidecar::empty(meta.version, None),
      Err(e) => return Err(WorkerErr::Obj(e.to_string().into())),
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
    let rc = self.resolve_sidecar_rc(obj_key, meta).await?;
    Ok(Rc::try_unwrap(rc).unwrap_or_else(|shared| (*shared).clone()))
  }

  /// Reads persisted R2 HTTP/custom metadata (`content_type` and `custom_meta`) for `key`.
  ///
  /// Returns `Ok(None)` when the object does not exist.
  pub async fn r2_meta(&self, key: &str) -> WorkerResult<Option<ObjR2Meta>> {
    let obj_key = self.resolve_key(key)?;
    let meta_key = sidecar_key(&obj_key)?;
    match self.store.get(&meta_key).await {
      Ok(obj) => {
        let wire = decode_sidecar(&obj.data)?;
        if let Some(sidecar_ver) = wire.obj_version {
          match self.store.head(&obj_key).await {
            Ok(head_meta) if head_meta.version == sidecar_ver => {
              let rc = Rc::new(ResolvedSidecar::from_wire(head_meta.version, wire));
              self.cache_insert(obj_key.as_str(), Rc::clone(&rc));
              Ok(Some(rc.to_r2_meta()))
            }
            Ok(head_meta) => {
              self.cache_insert(
                obj_key.as_str(),
                Rc::new(ResolvedSidecar::empty(head_meta.version, None)),
              );
              Ok(Some(ObjR2Meta::default()))
            }
            Err(ObjErr::NotFound) => Ok(None),
            Err(e) => Err(WorkerErr::Obj(e.to_string().into())),
          }
        } else {
          Ok(Some(ObjR2Meta {
            content_type: wire.content_type,
            custom_meta: wire.custom_meta,
          }))
        }
      }
      Err(ObjErr::NotFound) => match self.store.head(&obj_key).await {
        Ok(head_meta) => {
          let existing_ts = self.cache_get_uploaded_ms(obj_key.as_str(), head_meta.version);
          self.cache_insert(
            obj_key.as_str(),
            Rc::new(ResolvedSidecar::empty(head_meta.version, existing_ts)),
          );
          Ok(Some(ObjR2Meta::default()))
        }
        Err(ObjErr::NotFound) => Ok(None),
        Err(e) => Err(WorkerErr::Obj(e.to_string().into())),
      },
      Err(e) => Err(WorkerErr::Obj(e.to_string().into())),
    }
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

  async fn put_with_fields_rc(
    &self,
    obj_key: &ObjKey,
    cond: PutCond,
    data: &[u8],
    fields: PutSidecarFields,
  ) -> WorkerResult<Option<(ObjMeta, Rc<ResolvedSidecar>)>> {
    let uploaded_ms = self.now_ms();
    if !fields.is_empty() && fields.estimated_max_bytes() > MAX_SMALL_OBJ_BYTE {
      let _ = encode_sidecar(&fields, uploaded_ms, None)?;
    }
    let meta = match self.store.put(obj_key, data, cond).await {
      Ok(meta) => meta,
      Err(ObjErr::AlreadyExists) => return Ok(None),
      Err(e) => return Err(WorkerErr::Obj(e.to_string().into())),
    };
    let (resolved, _) =
      match finish_put_sidecar(&self.store, obj_key, &meta, uploaded_ms, fields).await {
        Ok(res) => res,
        Err(err) => {
          self.cache_remove(obj_key.as_str());
          return Err(err);
        }
      };
    let rc = Rc::new(resolved);
    self.cache_insert(obj_key.as_str(), Rc::clone(&rc));
    Ok(self.to_meta(meta).map(|m| (m, rc)))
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
    let Some((meta, rc)) = self
      .put_with_fields_rc(&obj_key, cond, data, fields)
      .await?
    else {
      return Ok(None);
    };
    let resolved = Rc::try_unwrap(rc).unwrap_or_else(|shared| (*shared).clone());
    Ok(Some((meta, resolved)))
  }

  async fn put_stream_with_fields_rc<F, Fut>(
    &self,
    obj_key: &ObjKey,
    cond: PutCond,
    fields: PutSidecarFields,
    mut next_chunk: F,
  ) -> WorkerResult<Option<(ObjMeta, Rc<ResolvedSidecar>)>>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = WorkerResult<Option<Vec<u8>>>>,
  {
    let uploaded_ms = self.now_ms();
    if !fields.is_empty() && fields.estimated_max_bytes() > MAX_SMALL_OBJ_BYTE {
      let _ = encode_sidecar(&fields, uploaded_ms, None)?;
    }
    let meta = if let Some(stream_ops) = &self.stream_ops {
      let init = StreamPutInit::new(obj_key.clone(), cond);
      let reader: DynChunkReader<'_> = Box::new(move || {
        let fut = next_chunk();
        Box::pin(async move {
          fut
            .await
            .map_err(|err| ObjErr::InvalidArg(err.to_string().into()))
        })
      });
      match stream_ops.put_stream(init, reader).await {
        Ok(meta) => meta,
        Err(ObjErr::AlreadyExists) => return Ok(None),
        Err(e) => return Err(WorkerErr::Obj(e.to_string().into())),
      }
    } else {
      let mut assembled = Vec::new();
      while let Some(chunk) = next_chunk().await? {
        if assembled.len().saturating_add(chunk.len()) > MAX_SMALL_OBJ_BYTE {
          return Err(WorkerErr::Obj(
            format!("stream payload exceeds small-object limit {MAX_SMALL_OBJ_BYTE}").into(),
          ));
        }
        assembled.extend_from_slice(&chunk);
      }
      match self.store.put(obj_key, &assembled, cond).await {
        Ok(meta) => meta,
        Err(ObjErr::AlreadyExists) => return Ok(None),
        Err(e) => return Err(WorkerErr::Obj(e.to_string().into())),
      }
    };
    let (resolved, _) =
      match finish_put_sidecar(&self.store, obj_key, &meta, uploaded_ms, fields).await {
        Ok(res) => res,
        Err(err) => {
          self.cache_remove(obj_key.as_str());
          return Err(err);
        }
      };
    let rc = Rc::new(resolved);
    self.cache_insert(obj_key.as_str(), Rc::clone(&rc));
    Ok(self.to_meta(meta).map(|m| (m, rc)))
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
    let Some((meta, rc)) = self
      .put_stream_with_fields_rc(&obj_key, cond, fields, next_chunk)
      .await?
    else {
      return Ok(None);
    };
    let resolved = Rc::try_unwrap(rc).unwrap_or_else(|shared| (*shared).clone());
    Ok(Some((meta, resolved)))
  }

  /// Deletes a batch of keys, returning the indices in `key_li` that actually existed.
  pub async fn delete_batch_idx(&self, key_li: &[&str]) -> WorkerResult<Vec<usize>> {
    self.ensure_writable()?;
    let mut deleted_idx_li = Vec::new();
    for (idx, raw) in key_li.iter().enumerate() {
      let obj_key = self.resolve_key(raw)?;
      self.cache_remove(obj_key.as_str());
      // Delete sidecar first so a failed sidecar removal cannot leave an orphaned `~r2meta/` row.
      let skey = sidecar_key(&obj_key)?;
      match self.store.delete(&skey, DeleteCond::any()).await {
        Ok(_) | Err(ObjErr::NotFound) => {}
        Err(e) => return Err(WorkerErr::Obj(e.to_string().into())),
      }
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
    match self.store.head(&obj_key).await {
      Ok(meta) => Ok(self.to_meta(meta)),
      Err(ObjErr::NotFound) => Ok(None),
      Err(e) => Err(WorkerErr::Obj(e.to_string().into())),
    }
  }

  async fn get(&self, key: &str, opt: ObjGetOpt) -> WorkerResult<ObjGetRes> {
    let obj_key = self.resolve_key(key)?;
    let (meta, data) = match opt.range {
      Some(r) => {
        let meta = match self.store.head(&obj_key).await {
          Ok(meta) => meta,
          Err(ObjErr::NotFound) => return Ok(ObjGetRes::NotFound),
          Err(e) => return Err(WorkerErr::Obj(e.to_string().into())),
        };
        if let Some(cond) = opt.only_if
          && !self.check_only_if(&obj_key, &meta, cond).await?
        {
          return match self.to_meta(meta) {
            Some(meta) => Ok(ObjGetRes::PreconditionFailed(meta)),
            None => Ok(ObjGetRes::NotFound),
          };
        }
        let data = match self.store.range_read(&obj_key, r).await {
          Ok(data) => data,
          Err(ObjErr::NotFound) => return Ok(ObjGetRes::NotFound),
          Err(e) => return Err(WorkerErr::Obj(e.to_string().into())),
        };
        (meta, data)
      }
      None => {
        let obj = match self.store.get(&obj_key).await {
          Ok(obj) => obj,
          Err(ObjErr::NotFound) => return Ok(ObjGetRes::NotFound),
          Err(e) => return Err(WorkerErr::Obj(e.to_string().into())),
        };
        if let Some(cond) = opt.only_if
          && !self.check_only_if(&obj_key, &obj.meta, cond).await?
        {
          return match self.to_meta(obj.meta) {
            Some(meta) => Ok(ObjGetRes::PreconditionFailed(meta)),
            None => Ok(ObjGetRes::NotFound),
          };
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
    match self.store.head(&obj_key).await {
      Ok(meta) => {
        let sidecar = self.resolve_sidecar_rc(&obj_key, &meta).await?;
        Ok(
          self
            .to_meta(meta)
            .map(|m| sidecar.to_rich_meta(m, true, true)),
        )
      }
      Err(ObjErr::NotFound) => Ok(None),
      Err(e) => Err(WorkerErr::Obj(e.to_string().into())),
    }
  }

  async fn get_ex(&self, key: &str, opt: ObjGetOpt) -> WorkerResult<ObjGetExRes> {
    let obj_key = self.resolve_key(key)?;
    let meta = match self.store.head(&obj_key).await {
      Ok(meta) => meta,
      Err(ObjErr::NotFound) => return Ok(ObjGetExRes::NotFound),
      Err(e) => return Err(WorkerErr::Obj(e.to_string().into())),
    };
    let pre_sidecar = if let Some(cond) = opt.only_if {
      if needs_uploaded_ms(cond) {
        let sidecar = self.resolve_sidecar_rc(&obj_key, &meta).await?;
        if !only_if_matches(&meta, sidecar.uploaded_ms, cond) {
          return Ok(match self.to_meta(meta) {
            Some(m) => ObjGetExRes::PreconditionFailed(sidecar.to_rich_meta(m, true, true)),
            None => ObjGetExRes::NotFound,
          });
        }
        Some(sidecar)
      } else {
        if !only_if_matches(&meta, None, cond) {
          let sidecar = self.resolve_sidecar_rc(&obj_key, &meta).await?;
          return Ok(match self.to_meta(meta) {
            Some(m) => ObjGetExRes::PreconditionFailed(sidecar.to_rich_meta(m, true, true)),
            None => ObjGetExRes::NotFound,
          });
        }
        None
      }
    } else {
      None
    };
    let sidecar = match pre_sidecar {
      Some(s) => s,
      None => self.resolve_sidecar_rc(&obj_key, &meta).await?,
    };
    let total_len = meta.size_byte;
    let Some(rel_meta) = self.to_meta(meta) else {
      return Ok(ObjGetExRes::NotFound);
    };
    let rich = sidecar.to_rich_meta(rel_meta, true, true);
    if let Some(r) = opt.range {
      let (off, end) = r
        .resolve(total_len)
        .map_err(|e| WorkerErr::Obj(e.to_string().into()))?;
      let slice_len = end - off;
      if slice_len <= INLINE_OBJ_BYTE {
        let data = match self.store.range_read(&obj_key, r).await {
          Ok(data) => data,
          Err(ObjErr::NotFound) => return Ok(ObjGetExRes::NotFound),
          Err(e) => return Err(WorkerErr::Obj(e.to_string().into())),
        };
        return Ok(ObjGetExRes::Inline {
          meta: rich,
          range: Some(r),
          data,
        });
      }
      return Ok(ObjGetExRes::Stream {
        meta: rich,
        range: Some(r),
        total_len,
        offset: off,
        remaining: slice_len,
      });
    }
    if total_len == 0 {
      return Ok(ObjGetExRes::Inline {
        meta: rich,
        range: None,
        data: Vec::new(),
      });
    }
    if total_len <= INLINE_OBJ_BYTE {
      let obj = match self.store.get(&obj_key).await {
        Ok(obj) => obj,
        Err(ObjErr::NotFound) => return Ok(ObjGetExRes::NotFound),
        Err(e) => return Err(WorkerErr::Obj(e.to_string().into())),
      };
      return Ok(ObjGetExRes::Inline {
        meta: rich,
        range: None,
        data: obj.data,
      });
    }
    Ok(ObjGetExRes::Stream {
      meta: rich,
      range: None,
      total_len,
      offset: 0,
      remaining: total_len,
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
    self.ensure_writable()?;
    let obj_key = self.resolve_key(key)?;
    let fields = PutSidecarFields::from_put_ex(&opt);
    let Some(cond) = self
      .resolve_put_cond(&obj_key, opt.cond, opt.only_if)
      .await?
    else {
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
    self.ensure_writable()?;
    let obj_key = self.resolve_key(key)?;
    let fields = PutSidecarFields::from_put_ex(&opt);
    let Some(cond) = self
      .resolve_put_cond(&obj_key, opt.cond, opt.only_if)
      .await?
    else {
      return Ok(None);
    };
    let src_slot = Rc::new(RefCell::new(Some(src)));
    let res = self
      .put_stream_with_fields_rc(&obj_key, cond, fields, || {
        let src_slot = Rc::clone(&src_slot);
        async move {
          let taken = src_slot.borrow_mut().take();
          let Some(s) = taken else {
            return Err(WorkerErr::Obj(Box::from(
              "concurrent put_stream chunk read",
            )));
          };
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
      if need_sidecar {
        let sidecar = self.resolve_sidecar_rc(&raw_meta.key, &raw_meta).await?;
        if let Some(rel_meta) = self.to_meta(raw_meta) {
          object_li.push(sidecar.to_rich_meta(
            rel_meta,
            opt.include_http_meta,
            opt.include_custom_meta,
          ));
        }
      } else {
        let uploaded_ms = self
          .cache_get_uploaded_ms(raw_meta.key.as_str(), raw_meta.version)
          .unwrap_or(0);
        if let Some(rel_meta) = self.to_meta(raw_meta) {
          object_li.push(ObjRichMeta {
            meta: rel_meta,
            uploaded_ms,
            http_meta: Default::default(),
            custom_meta: Vec::new(),
          });
        }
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

/// Deterministic fallback numeric code for unmapped worker error labels.
const ERR_CODE_UNKNOWN: u16 = 1999;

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
    _ => ERR_CODE_UNKNOWN,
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
