//! R2 sidecar encoding, bounded metadata cache, and optional streaming backend helpers.

use std::{cell::RefCell, collections::VecDeque, future::Future, pin::Pin, rc::Rc};

use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjMeta, ObjStore,
  ObjStreamStore, PutCond, StreamPutInit,
};
use anydb_spi_worker::{
  ObjHttpMeta, ObjListOpt, ObjOnlyIf, ObjPutExOpt, ObjRichMeta, WorkerErr, WorkerResult,
  decode_magic_frame, encode_magic_frame, validate_rel_key,
};
use hio_exec::{RECLAIM_INTERVAL_NS, try_cached_now_ns, try_now_ns};
use hio_trait::ReclaimHook;
use ihash::{HashMap, HashSet, HashSetExt};

/// Internal key prefix storing R2 HTTP/custom metadata sidecars.
pub(crate) const R2_META_PREFIX: &str = "~r2meta/";
/// Fixed magic and format version header prefixing every persisted R2 sidecar value.
const R2_META_MAGIC_VER: [u8; 4] = *b"R2M\x01";
/// Maximum entries kept in the per-adapter metadata/sidecar presence cache.
pub(crate) const META_CACHE_CAP: usize = 8192;
/// Maximum heap bytes retained by a single adapter metadata cache (4 MiB).
pub(crate) const META_CACHE_MAX_BYTES: usize = 4 * 1024 * 1024;
/// Single sidecar entries larger than this threshold bypass the cache (64 KiB).
pub(crate) const META_CACHE_ENTRY_MAX_BYTES: usize = 64 * 1024;
/// Entries retained when soft-trimming an idle metadata cache.
const META_CACHE_IDLE_KEEP: usize = 256;
/// Byte budget retained when soft-trimming an idle metadata cache.
const META_CACHE_IDLE_MAX_BYTES: usize = 256 * 1024;
/// Idle duration before soft-trimming excess metadata cache entries (15s).
const META_CACHE_SOFT_IDLE_NS: u64 = 15 * RECLAIM_INTERVAL_NS;
/// Idle duration after which the metadata cache drains completely to release RSS (60s).
const META_CACHE_DRAIN_NS: u64 = 60 * RECLAIM_INTERVAL_NS;

/// Key/value custom metadata pair stored alongside an object.
pub type ObjMetaPair = (Box<str>, Box<str>);
/// Ordered list of key/value custom metadata pairs stored alongside an object.
pub type ObjMetaPairList = Vec<ObjMetaPair>;

/// R2 HTTP and user-defined custom metadata persisted alongside an object.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ObjR2Meta {
  /// MIME content type supplied on `put`, if any.
  pub content_type: Option<Box<str>>,
  /// Custom key/value metadata pairs supplied on `put`.
  pub custom_meta: ObjMetaPairList,
}

/// Full R2 HTTP metadata fields stored in sidecars.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HttpMetaFields {
  /// Content-Type header value.
  pub content_type: Option<Box<str>>,
  /// Content-Language header value.
  pub content_language: Option<Box<str>>,
  /// Content-Disposition header value.
  pub content_disposition: Option<Box<str>>,
  /// Content-Encoding header value.
  pub content_encoding: Option<Box<str>>,
  /// Cache-Control header value.
  pub cache_control: Option<Box<str>>,
  /// Cache expiry timestamp in epoch milliseconds.
  pub cache_expiry_ms: Option<u64>,
}

impl HttpMetaFields {
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.content_type.is_none()
      && self.content_language.is_none()
      && self.content_disposition.is_none()
      && self.content_encoding.is_none()
      && self.cache_control.is_none()
      && self.cache_expiry_ms.is_none()
  }

  #[inline]
  fn str_bytes(&self) -> usize {
    let n = |s: &Option<Box<str>>| s.as_ref().map_or(0, |b| b.len());
    n(&self.content_type)
      .saturating_add(n(&self.content_language))
      .saturating_add(n(&self.content_disposition))
      .saturating_add(n(&self.content_encoding))
      .saturating_add(n(&self.cache_control))
  }
}

/// Full R2 HTTP, custom, and storage-class metadata attached to a `put` operation.
#[derive(Debug, Clone, Default)]
pub struct PutSidecarFields {
  /// HTTP metadata fields.
  pub http_meta: HttpMetaFields,
  /// Custom key/value metadata pairs.
  pub custom_meta: ObjMetaPairList,
  /// Optional storage class hint.
  pub storage_class: Option<Box<str>>,
}

impl PutSidecarFields {
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.http_meta.is_empty() && self.custom_meta.is_empty() && self.storage_class.is_none()
  }

  /// Conservative upper bound on the encoded sidecar frame size in bytes.
  #[inline]
  pub(crate) fn estimated_max_bytes(&self) -> usize {
    let custom_bytes: usize = self
      .custom_meta
      .iter()
      .map(|(k, v)| k.len().saturating_add(v.len()).saturating_add(16))
      .sum();
    self
      .http_meta
      .str_bytes()
      .saturating_add(self.storage_class.as_ref().map_or(0, |b| b.len()))
      .saturating_add(custom_bytes)
      .saturating_add(128)
  }

  pub(crate) fn from_put_ex(opt: &ObjPutExOpt) -> Self {
    Self {
      http_meta: HttpMetaFields {
        content_type: opt.http_meta.content_type.clone(),
        content_language: opt.http_meta.content_language.clone(),
        content_disposition: opt.http_meta.content_disposition.clone(),
        content_encoding: opt.http_meta.content_encoding.clone(),
        cache_control: opt.http_meta.cache_control.clone(),
        cache_expiry_ms: opt.http_meta.cache_expiry_ms,
      },
      custom_meta: opt.custom_meta.clone(),
      storage_class: None,
    }
  }
}

#[derive(icode::Encode)]
struct WireR2MetaRef<'a> {
  content_type: Option<&'a str>,
  custom_meta: Vec<(&'a str, &'a str)>,
  uploaded_ms: Option<u64>,
  content_language: Option<&'a str>,
  content_disposition: Option<&'a str>,
  content_encoding: Option<&'a str>,
  cache_control: Option<&'a str>,
  cache_expiry_ms: Option<u64>,
  storage_class: Option<&'a str>,
  obj_version: Option<u64>,
}

#[derive(icode::Decode)]
#[icode(default)]
pub(crate) struct WireR2Meta {
  pub(crate) content_type: Option<Box<str>>,
  pub(crate) custom_meta: ObjMetaPairList,
  pub(crate) uploaded_ms: Option<u64>,
  pub(crate) content_language: Option<Box<str>>,
  pub(crate) content_disposition: Option<Box<str>>,
  pub(crate) content_encoding: Option<Box<str>>,
  pub(crate) cache_control: Option<Box<str>>,
  pub(crate) cache_expiry_ms: Option<u64>,
  pub(crate) storage_class: Option<Box<str>>,
  pub(crate) obj_version: Option<u64>,
}

pub(crate) fn encode_sidecar(
  fields: &PutSidecarFields,
  uploaded_ms: u64,
  obj_version: Option<u64>,
) -> WorkerResult<Vec<u8>> {
  let wire = WireR2MetaRef {
    content_type: fields.http_meta.content_type.as_deref(),
    custom_meta: fields
      .custom_meta
      .iter()
      .map(|(k, v)| (k.as_ref(), v.as_ref()))
      .collect(),
    uploaded_ms: Some(uploaded_ms),
    content_language: fields.http_meta.content_language.as_deref(),
    content_disposition: fields.http_meta.content_disposition.as_deref(),
    content_encoding: fields.http_meta.content_encoding.as_deref(),
    cache_control: fields.http_meta.cache_control.as_deref(),
    cache_expiry_ms: fields.http_meta.cache_expiry_ms,
    storage_class: fields.storage_class.as_deref(),
    obj_version,
  };
  let buf = encode_magic_frame(R2_META_MAGIC_VER, &wire);
  if buf.len() > MAX_SMALL_OBJ_BYTE {
    return Err(WorkerErr::Obj(Box::from(
      "r2 metadata exceeds max object size",
    )));
  }
  Ok(buf)
}

pub(crate) fn decode_sidecar(raw: &[u8]) -> WorkerResult<WireR2Meta> {
  if raw.len() > MAX_SMALL_OBJ_BYTE {
    return Err(WorkerErr::Obj(Box::from(
      "r2 metadata exceeds max object size",
    )));
  }
  decode_magic_frame(R2_META_MAGIC_VER, raw)
    .map_err(|e| WorkerErr::Obj(format!("corrupt r2 metadata: {e}").into()))
}

/// Resolved sidecar metadata paired with upload timestamp.
#[derive(Debug, Clone, Default)]
pub struct ResolvedSidecar {
  /// Version of the object when this sidecar state was resolved.
  pub version: u64,
  /// Whether a persisted `~r2meta/` sidecar exists for this version.
  pub has_sidecar: bool,
  /// Upload epoch milliseconds if known.
  pub uploaded_ms: Option<u64>,
  /// HTTP metadata fields.
  pub http_meta: HttpMetaFields,
  /// Custom key/value metadata pairs.
  pub custom_meta: ObjMetaPairList,
  /// Storage class hint if provided.
  pub storage_class: Option<Box<str>>,
}

impl ResolvedSidecar {
  pub(crate) fn from_wire(version: u64, wire: WireR2Meta) -> Self {
    Self {
      version,
      has_sidecar: true,
      uploaded_ms: wire.uploaded_ms,
      http_meta: HttpMetaFields {
        content_type: wire.content_type,
        content_language: wire.content_language,
        content_disposition: wire.content_disposition,
        content_encoding: wire.content_encoding,
        cache_control: wire.cache_control,
        cache_expiry_ms: wire.cache_expiry_ms,
      },
      custom_meta: wire.custom_meta,
      storage_class: wire.storage_class,
    }
  }

  pub(crate) fn empty(version: u64, uploaded_ms: Option<u64>) -> Self {
    Self {
      version,
      has_sidecar: false,
      uploaded_ms,
      ..Self::default()
    }
  }

  pub(crate) fn heap_bytes(&self) -> usize {
    let custom: usize = self
      .custom_meta
      .iter()
      .map(|(k, v)| k.len().saturating_add(v.len()).saturating_add(32))
      .sum();
    self
      .http_meta
      .str_bytes()
      .saturating_add(self.storage_class.as_ref().map_or(0, |b| b.len()))
      .saturating_add(custom)
      .saturating_add(64)
  }

  pub(crate) fn to_r2_meta(&self) -> ObjR2Meta {
    if !self.has_sidecar {
      return ObjR2Meta::default();
    }
    ObjR2Meta {
      content_type: self.http_meta.content_type.clone(),
      custom_meta: self.custom_meta.clone(),
    }
  }

  pub(crate) fn to_rich_meta(
    &self,
    meta: ObjMeta,
    include_http: bool,
    include_custom: bool,
  ) -> ObjRichMeta {
    let http_meta = if include_http && self.has_sidecar {
      ObjHttpMeta {
        content_type: self.http_meta.content_type.clone(),
        content_language: self.http_meta.content_language.clone(),
        content_disposition: self.http_meta.content_disposition.clone(),
        content_encoding: self.http_meta.content_encoding.clone(),
        cache_control: self.http_meta.cache_control.clone(),
        cache_expiry_ms: self.http_meta.cache_expiry_ms,
      }
    } else {
      ObjHttpMeta::default()
    };
    let custom_meta = if include_custom && self.has_sidecar {
      self.custom_meta.clone()
    } else {
      Vec::new()
    };
    ObjRichMeta {
      meta,
      uploaded_ms: self.uploaded_ms.unwrap_or(0),
      http_meta,
      custom_meta,
    }
  }
}

#[inline]
fn current_now_ns() -> u64 {
  try_cached_now_ns()
    .or_else(|| try_now_ns().ok())
    .unwrap_or(0)
}

struct MetaCacheEntry {
  entry_gen: u64,
  bytes: usize,
  sidecar: Rc<ResolvedSidecar>,
}

#[derive(Default)]
pub(crate) struct MetaCache {
  map: HashMap<Rc<str>, MetaCacheEntry>,
  order: VecDeque<(Rc<str>, u64)>,
  next_gen: u64,
  total_bytes: usize,
  last_used_ns: u64,
}

impl MetaCache {
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.map.is_empty()
  }

  #[inline]
  pub(crate) fn stats(&self) -> (usize, usize) {
    (self.map.len(), self.total_bytes)
  }

  pub(crate) fn get_rc(&mut self, full_key: &str, version: u64) -> Option<Rc<ResolvedSidecar>> {
    let sidecar = self
      .map
      .get(full_key)
      .filter(|entry| entry.sidecar.version == version)
      .map(|entry| Rc::clone(&entry.sidecar))?;
    self.last_used_ns = current_now_ns();
    Some(sidecar)
  }

  pub(crate) fn get_uploaded_ms(&mut self, full_key: &str, version: u64) -> Option<u64> {
    let entry = self
      .map
      .get(full_key)
      .filter(|entry| entry.sidecar.version == version)?;
    self.last_used_ns = current_now_ns();
    entry.sidecar.uploaded_ms
  }

  fn evict_one(&mut self) -> bool {
    while let Some((evict_key, evict_gen)) = self.order.pop_front() {
      if self
        .map
        .get(evict_key.as_ref())
        .is_some_and(|entry| entry.entry_gen == evict_gen)
        && let Some(removed) = self.map.remove(evict_key.as_ref())
      {
        self.total_bytes = self.total_bytes.saturating_sub(removed.bytes);
        return true;
      }
    }
    false
  }

  fn compact_order(&mut self) {
    if self.order.len() <= META_CACHE_CAP.saturating_mul(2) {
      return;
    }
    self.order.retain(|(key, entry_gen)| {
      self
        .map
        .get(key.as_ref())
        .is_some_and(|entry| entry.entry_gen == *entry_gen)
    });
    if self.order.capacity() > META_CACHE_CAP.saturating_mul(4) {
      self.order.shrink_to(META_CACHE_CAP.saturating_mul(2));
    }
  }

  pub(crate) fn insert(&mut self, full_key: &str, sidecar: Rc<ResolvedSidecar>) -> bool {
    let bytes = full_key.len().saturating_add(sidecar.heap_bytes());
    if bytes > META_CACHE_ENTRY_MAX_BYTES {
      self.remove(full_key);
      return false;
    }
    self.last_used_ns = current_now_ns();
    self.next_gen = self.next_gen.wrapping_add(1).max(1);
    let entry_gen = self.next_gen;

    let key_rc = if let Some((existing_key, _)) = self.map.get_key_value(full_key) {
      let key_rc = Rc::clone(existing_key);
      if let Some(prev) = self.map.remove(full_key) {
        self.total_bytes = self.total_bytes.saturating_sub(prev.bytes);
      }
      key_rc
    } else {
      Rc::from(full_key)
    };

    while self.map.len() >= META_CACHE_CAP
      || self.total_bytes.saturating_add(bytes) > META_CACHE_MAX_BYTES
    {
      if !self.evict_one() {
        self.map.clear();
        self.total_bytes = 0;
        break;
      }
    }
    self.order.push_back((Rc::clone(&key_rc), entry_gen));
    self.total_bytes = self.total_bytes.saturating_add(bytes);
    self.map.insert(
      key_rc,
      MetaCacheEntry {
        entry_gen,
        bytes,
        sidecar,
      },
    );
    self.compact_order();
    true
  }

  pub(crate) fn remove(&mut self, full_key: &str) {
    if let Some(removed) = self.map.remove(full_key) {
      self.total_bytes = self.total_bytes.saturating_sub(removed.bytes);
    }
    if self.map.is_empty() {
      self.clear();
    }
  }

  pub(crate) fn clear(&mut self) {
    self.map.clear();
    self.order.clear();
    self.order.shrink_to(0);
    self.map.shrink_to(0);
    self.total_bytes = 0;
  }

  pub(crate) fn reclaim_idle(&mut self, now_ns: u64) {
    if self.map.is_empty() {
      return;
    }
    let idle_ns = now_ns.saturating_sub(self.last_used_ns);
    if idle_ns >= META_CACHE_DRAIN_NS {
      self.clear();
    } else if idle_ns >= META_CACHE_SOFT_IDLE_NS {
      while self.map.len() > META_CACHE_IDLE_KEEP || self.total_bytes > META_CACHE_IDLE_MAX_BYTES {
        if !self.evict_one() {
          break;
        }
      }
      self.compact_order();
      if self.map.is_empty() {
        self.clear();
      }
    }
  }
}

#[derive(Default)]
pub(crate) struct MetaCacheCell(pub(crate) RefCell<MetaCache>);

impl ReclaimHook for MetaCacheCell {
  fn on_reclaim(&self, now_ns: u64) {
    if let Ok(mut cache) = self.0.try_borrow_mut() {
      cache.reclaim_idle(now_ns);
    }
  }

  #[inline]
  fn has_reclaim(&self) -> bool {
    self.0.try_borrow().is_ok_and(|cache| !cache.is_empty())
  }
}

pub(crate) type DynChunkFuture<'a> =
  Pin<Box<dyn Future<Output = Result<Option<Vec<u8>>, ObjErr>> + 'a>>;
pub(crate) type DynChunkReader<'a> = Box<dyn FnMut() -> DynChunkFuture<'a> + 'a>;
pub(crate) type DynPutStreamFuture<'a> =
  Pin<Box<dyn Future<Output = Result<ObjMeta, ObjErr>> + 'a>>;

pub(crate) trait ObjStreamOps {
  fn put_stream<'a>(
    &'a self,
    init: StreamPutInit,
    next_chunk: DynChunkReader<'a>,
  ) -> DynPutStreamFuture<'a>;
}

impl<S: ObjStreamStore + 'static> ObjStreamOps for S {
  fn put_stream<'a>(
    &'a self,
    init: StreamPutInit,
    next_chunk: DynChunkReader<'a>,
  ) -> DynPutStreamFuture<'a> {
    let reader = Rc::new(RefCell::new(next_chunk));
    Box::pin(async move {
      <Self as ObjStreamStore>::put_stream(self, init, || {
        let reader = Rc::clone(&reader);
        async move {
          let fut = {
            let mut guard = reader.borrow_mut();
            guard()
          };
          fut.await
        }
      })
      .await
    })
  }
}

#[inline]
pub(crate) fn needs_uploaded_ms(cond: ObjOnlyIf) -> bool {
  cond.uploaded_before_ms.is_some() || cond.uploaded_after_ms.is_some()
}

#[inline]
pub(crate) fn only_if_matches(meta: &ObjMeta, uploaded_ms: Option<u64>, cond: ObjOnlyIf) -> bool {
  let match_ok = cond.etag_matches.is_none_or(|etag| meta.etag == etag);
  let not_match_ok = cond
    .etag_does_not_match
    .is_none_or(|etag| meta.etag != etag);
  let before_ok = cond
    .uploaded_before_ms
    .is_none_or(|limit| uploaded_ms.is_some_and(|ts| ts < limit));
  let after_ok = cond
    .uploaded_after_ms
    .is_none_or(|limit| uploaded_ms.is_some_and(|ts| ts > limit));
  match_ok && not_match_ok && before_ok && after_ok
}

pub(crate) fn validate_prefix_segments(raw: &str) -> WorkerResult<()> {
  if raw.starts_with('/') || raw.bytes().any(|b| b.is_ascii_control() || b == b'\\') {
    return Err(WorkerErr::EgressDenied(
      format!("invalid prefix `{raw}`").into(),
    ));
  }
  if raw.split('/').any(|seg| seg == "." || seg == "..") {
    return Err(WorkerErr::EgressDenied(
      format!("path traversal in prefix `{raw}`").into(),
    ));
  }
  Ok(())
}

pub(crate) fn sidecar_key(obj_key: &ObjKey) -> WorkerResult<ObjKey> {
  let raw = obj_key.as_str();
  let mut full = String::with_capacity(R2_META_PREFIX.len() + raw.len());
  full.push_str(R2_META_PREFIX);
  full.push_str(raw);
  ObjKey::parse(&full).map_err(|e| WorkerErr::Obj(e.to_string().into()))
}

pub(crate) async fn finish_put_sidecar<S: ObjStore>(
  store: &S,
  obj_key: &ObjKey,
  meta: &ObjMeta,
  uploaded_ms: u64,
  fields: PutSidecarFields,
) -> WorkerResult<(ResolvedSidecar, bool)> {
  if fields.is_empty() {
    let resolved = ResolvedSidecar::empty(meta.version, Some(uploaded_ms));
    return Ok((resolved, false));
  }
  let payload = encode_sidecar(&fields, uploaded_ms, Some(meta.version))?;
  let skey = sidecar_key(obj_key)?;
  if let Err(err) = store.put(&skey, &payload, PutCond::overwrite()).await {
    // Compensate on sidecar failure so the main object and metadata never diverge silently.
    let _ = store.delete(obj_key, DeleteCond::any()).await;
    return Err(WorkerErr::Obj(err.to_string().into()));
  }
  let resolved = ResolvedSidecar {
    version: meta.version,
    has_sidecar: true,
    uploaded_ms: Some(uploaded_ms),
    http_meta: fields.http_meta,
    custom_meta: fields.custom_meta,
    storage_class: fields.storage_class,
  };
  Ok((resolved, true))
}

pub(crate) async fn list_pages_raw<S: ObjStore>(
  store: &S,
  scope_prefix: Option<&str>,
  opt: &ObjListOpt,
) -> WorkerResult<(Vec<ObjMeta>, Vec<Box<str>>, bool, Option<Box<str>>)> {
  if opt.limit == 0 {
    return Ok((Vec::new(), Vec::new(), false, None));
  }
  let rel = opt.prefix.as_deref().unwrap_or("");
  if !rel.is_empty() {
    validate_prefix_segments(rel)?;
  }
  let scope = scope_prefix.unwrap_or("");
  let full_prefix_box: Box<str> = if scope.is_empty() {
    rel.into()
  } else {
    format!("{scope}{rel}").into_boxed_str()
  };
  let mut cursor_full = opt
    .cursor
    .as_deref()
    .map(|cursor| {
      validate_rel_key(cursor)?;
      Ok::<_, WorkerErr>(ListCursor::new(format!("{scope}{cursor}")))
    })
    .transpose()?;
  let mut raw_meta_li = Vec::new();
  let mut delimited_prefix_li = Vec::new();
  let delim = opt.delimiter.as_deref().filter(|d| !d.is_empty());
  let mut seen_prefix: Option<HashSet<Box<str>>> = delim.map(|_| HashSet::new());
  let mut truncated = false;
  let mut last_rel_opt = opt.cursor.as_deref().map(str::to_owned);
  let mut page_last_full = String::new();

  loop {
    let remaining = opt
      .limit
      .saturating_sub(raw_meta_li.len() + delimited_prefix_li.len());
    if remaining == 0 {
      break;
    }
    let page = store
      .list_page(&ListPageReq {
        prefix: full_prefix_box.clone(),
        start_after: cursor_full,
        limit: remaining,
      })
      .await
      .map_err(|e| WorkerErr::Obj(e.to_string().into()))?;
    if page.item_li.is_empty() {
      break;
    }
    let mut stopped = false;
    page_last_full.clear();
    for meta in page.item_li {
      let key_str = meta.key.as_str();
      if key_str.starts_with(R2_META_PREFIX) {
        page_last_full.replace_range(.., key_str);
        continue;
      }
      let Some(stripped) = (match scope_prefix {
        Some(prefix) => key_str.strip_prefix(prefix),
        None => Some(key_str),
      }) else {
        continue;
      };
      page_last_full.replace_range(.., key_str);
      let at_limit = raw_meta_li.len() + delimited_prefix_li.len() >= opt.limit;
      if let Some(delim) = delim
        && let Some(rest) = stripped.strip_prefix(rel)
        && let Some(pos) = rest.find(delim)
      {
        let mut group = String::with_capacity(rel.len() + pos + delim.len());
        group.push_str(rel);
        group.push_str(&rest[..pos + delim.len()]);
        let seen = seen_prefix.get_or_insert_with(HashSet::new);
        if !seen.contains(group.as_str()) {
          if at_limit {
            stopped = true;
            truncated = true;
            break;
          }
          let group_box = group.into_boxed_str();
          seen.insert(group_box.clone());
          delimited_prefix_li.push(group_box);
        }
        last_rel_opt
          .get_or_insert_with(String::new)
          .replace_range(.., stripped);
      } else if at_limit {
        stopped = true;
        truncated = true;
        break;
      } else {
        last_rel_opt
          .get_or_insert_with(String::new)
          .replace_range(.., stripped);
        raw_meta_li.push(meta);
      }
    }
    if stopped || !page.truncated {
      break;
    }
    if raw_meta_li.len() + delimited_prefix_li.len() >= opt.limit {
      truncated = true;
      break;
    }
    cursor_full = page
      .next_cursor
      .or_else(|| (!page_last_full.is_empty()).then(|| ListCursor::new(page_last_full.clone())));
    if cursor_full.is_none() {
      break;
    }
  }

  let cursor = truncated
    .then_some(last_rel_opt)
    .flatten()
    .map(String::into_boxed_str);
  Ok((raw_meta_li, delimited_prefix_li, truncated, cursor))
}

#[inline]
pub(crate) fn unwrap_sidecar(rc: Rc<ResolvedSidecar>) -> ResolvedSidecar {
  Rc::try_unwrap(rc).unwrap_or_else(|shared| (*shared).clone())
}

pub(crate) fn resolve_obj_key(scope_prefix: Option<&str>, raw: &str) -> WorkerResult<ObjKey> {
  validate_rel_key(raw)?;
  let mut owned = String::new();
  let full = match scope_prefix {
    Some(prefix) => {
      owned.reserve(prefix.len() + raw.len());
      owned.push_str(prefix);
      owned.push_str(raw);
      owned.as_str()
    }
    None => raw,
  };
  if full.starts_with(R2_META_PREFIX) {
    return Err(WorkerErr::EgressDenied(Box::from(
      "reserved r2 metadata key prefix",
    )));
  }
  ObjKey::parse(full).map_err(|e| WorkerErr::Obj(e.to_string().into()))
}

pub(crate) async fn put_stream_payload<S: ObjStore, F, Fut>(
  store: &S,
  stream_ops: Option<&Rc<dyn ObjStreamOps>>,
  obj_key: &ObjKey,
  cond: PutCond,
  mut next_chunk: F,
) -> WorkerResult<Option<ObjMeta>>
where
  F: FnMut() -> Fut,
  Fut: Future<Output = WorkerResult<Option<Vec<u8>>>>,
{
  let meta = if let Some(ops) = stream_ops {
    let init = StreamPutInit::new(obj_key.clone(), cond);
    let reader: DynChunkReader<'_> = Box::new(move || {
      let fut = next_chunk();
      Box::pin(async move {
        fut
          .await
          .map_err(|err| ObjErr::InvalidArg(err.to_string().into()))
      })
    });
    ops.put_stream(init, reader).await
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
    store.put(obj_key, &assembled, cond).await
  };
  match meta {
    Ok(meta) => Ok(Some(meta)),
    Err(ObjErr::AlreadyExists) => Ok(None),
    Err(e) => Err(WorkerErr::Obj(e.to_string().into())),
  }
}
