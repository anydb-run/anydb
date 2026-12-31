//! Adapters bridging `ObjStore`, `KvStore`, and summary error records to worker SPI.

use std::rc::Rc;

use anydb_rel_sys::{TRIGGER_ERROR_SCHEMA, TriggerErrorRecord};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjMeta, ObjStore,
  PutCond,
};
use anydb_spi_rel::{RelStaticTable, RelTxn};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, SchemaId};
use anydb_spi_worker::{
  ErrorRecord, ErrorSink, ObjBody, ObjGetOpt, ObjGetRes, ObjHost, ObjListOpt, ObjListRes,
  ObjOnlyIf, ObjPutOpt, WorkerErr, WorkerResult, decode_magic_frame, encode_magic_frame,
  validate_rel_key,
};
use anydb_store::KvRelEngine;
use ihash::{HashSet, HashSetExt};

/// Internal key prefix storing R2 HTTP/custom metadata sidecars (`content_type` and `custom_meta`).
const R2_META_PREFIX: &str = "~r2meta/";
/// Fixed magic and format version header prefixing every persisted R2 sidecar value.
const R2_META_MAGIC_VER: [u8; 4] = *b"R2M\x01";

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

#[derive(icode::Encode)]
struct WireR2MetaRef<'a> {
  content_type: Option<&'a str>,
  custom_meta: Vec<(&'a str, &'a str)>,
  uploaded_ms: Option<u64>,
}

#[derive(icode::Decode)]
#[icode(default)]
struct WireR2Meta {
  content_type: Option<Box<str>>,
  custom_meta: ObjMetaPairList,
  uploaded_ms: Option<u64>,
}

impl ObjR2Meta {
  fn encode_with_uploaded_ms(&self, uploaded_ms: u64) -> WorkerResult<Vec<u8>> {
    let wire = WireR2MetaRef {
      content_type: self.content_type.as_deref(),
      custom_meta: self
        .custom_meta
        .iter()
        .map(|(k, v)| (k.as_ref(), v.as_ref()))
        .collect(),
      uploaded_ms: Some(uploaded_ms),
    };
    let buf = encode_magic_frame(R2_META_MAGIC_VER, &wire);
    if buf.len() > MAX_SMALL_OBJ_BYTE {
      return Err(WorkerErr::Obj(Box::from(
        "r2 metadata exceeds max object size",
      )));
    }
    Ok(buf)
  }

  fn decode_wire(raw: &[u8]) -> WorkerResult<WireR2Meta> {
    if raw.len() > MAX_SMALL_OBJ_BYTE {
      return Err(WorkerErr::Obj(Box::from(
        "r2 metadata exceeds max object size",
      )));
    }
    decode_magic_frame(R2_META_MAGIC_VER, raw)
      .map_err(|e| WorkerErr::Obj(format!("corrupt r2 metadata: {e}").into()))
  }
}

type UploadClock = Rc<dyn Fn() -> u64>;

fn needs_uploaded_ms(cond: ObjOnlyIf) -> bool {
  cond.uploaded_before_ms.is_some() || cond.uploaded_after_ms.is_some()
}

fn only_if_matches(meta: &ObjMeta, uploaded_ms: Option<u64>, cond: ObjOnlyIf) -> bool {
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

/// Adapter implementing Cloudflare R2-compatible [`ObjHost`] directly over `ObjStore`.
#[derive(Clone)]
pub struct ObjHostAdapter<S> {
  store: S,
  scope_prefix: Option<Box<str>>,
  read_only: bool,
  clock: Option<UploadClock>,
}

impl<S: ObjStore> ObjHostAdapter<S> {
  /// Wraps an object store handle with unscoped read-write access (for system/bundle loading).
  pub fn new(store: S) -> Self {
    Self {
      store,
      scope_prefix: None,
      read_only: false,
      clock: None,
    }
  }

  /// Wraps an object store handle restricted to keys beneath `prefix` with optional read-only mode.
  pub fn scoped(store: S, prefix: &str, read_only: bool) -> WorkerResult<Self> {
    let trimmed = prefix.trim_matches('/');
    validate_rel_key(trimmed)?;
    let scope_full = format!("{trimmed}/");
    if scope_full.starts_with(R2_META_PREFIX) {
      return Err(WorkerErr::EgressDenied(Box::from(
        "reserved r2 metadata scope prefix",
      )));
    }
    Ok(Self {
      store,
      scope_prefix: Some(Box::from(scope_full)),
      read_only,
      clock: None,
    })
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
    let full = match &self.scope_prefix {
      Some(prefix) => format!("{prefix}{raw}"),
      None => raw.to_owned(),
    };
    if full.starts_with(R2_META_PREFIX) {
      return Err(WorkerErr::EgressDenied(Box::from(
        "reserved r2 metadata key prefix",
      )));
    }
    ObjKey::parse(&full).map_err(|e| WorkerErr::Obj(e.to_string().into()))
  }

  fn sidecar_key(obj_key: &ObjKey) -> WorkerResult<ObjKey> {
    ObjKey::parse(&format!("{R2_META_PREFIX}{}", obj_key.as_str()))
      .map_err(|e| WorkerErr::Obj(e.to_string().into()))
  }

  /// Reads persisted R2 HTTP/custom metadata (`content_type` and `custom_meta`) for `key`.
  ///
  /// Returns `Ok(None)` when the object does not exist.
  pub async fn r2_meta(&self, key: &str) -> WorkerResult<Option<ObjR2Meta>> {
    let obj_key = self.resolve_key(key)?;
    let meta_key = Self::sidecar_key(&obj_key)?;
    match self.store.get(&meta_key).await {
      Ok(obj) => {
        let wire = ObjR2Meta::decode_wire(&obj.data)?;
        Ok(Some(ObjR2Meta {
          content_type: wire.content_type,
          custom_meta: wire.custom_meta,
        }))
      }
      Err(ObjErr::NotFound) => match self.store.head(&obj_key).await {
        Ok(_) => Ok(Some(ObjR2Meta::default())),
        Err(ObjErr::NotFound) => Ok(None),
        Err(e) => Err(WorkerErr::Obj(e.to_string().into())),
      },
      Err(e) => Err(WorkerErr::Obj(e.to_string().into())),
    }
  }

  async fn read_uploaded_ms(&self, obj_key: &ObjKey) -> WorkerResult<Option<u64>> {
    let meta_key = Self::sidecar_key(obj_key)?;
    match self.store.get(&meta_key).await {
      Ok(obj) => Ok(ObjR2Meta::decode_wire(&obj.data)?.uploaded_ms),
      Err(ObjErr::NotFound) => Ok(None),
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
      self.read_uploaded_ms(obj_key).await?
    } else {
      None
    };
    Ok(only_if_matches(meta, uploaded_ms, cond))
  }

  fn resolve_prefix(&self, raw: Option<&str>) -> WorkerResult<String> {
    let rel = raw.unwrap_or("");
    if !rel.is_empty() {
      validate_prefix_segments(rel)?;
    }
    Ok(match &self.scope_prefix {
      Some(prefix) => format!("{prefix}{rel}"),
      None => rel.to_owned(),
    })
  }

  fn strip_scope<'a>(&self, full: &'a str) -> Option<&'a str> {
    match &self.scope_prefix {
      Some(prefix) => full.strip_prefix(prefix.as_ref()),
      None => Some(full),
    }
  }

  fn to_meta(&self, mut meta: ObjMeta) -> Option<ObjMeta> {
    let rel = self.strip_scope(meta.key.as_str())?;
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

  /// Deletes a batch of keys, returning the indices in `key_li` that actually existed.
  pub async fn delete_batch_idx(&self, key_li: &[&str]) -> WorkerResult<Vec<usize>> {
    self.ensure_writable()?;
    let mut deleted_idx_li = Vec::new();
    for (idx, raw) in key_li.iter().enumerate() {
      let obj_key = self.resolve_key(raw)?;
      // Delete sidecar first so a failed sidecar removal cannot leave an orphaned `~r2meta/` row.
      let sidecar_key = Self::sidecar_key(&obj_key)?;
      match self.store.delete(&sidecar_key, DeleteCond::any()).await {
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
}

fn validate_prefix_segments(raw: &str) -> WorkerResult<()> {
  if raw.starts_with('/') || raw.bytes().any(|b| b.is_ascii_control() || b == b'\\') {
    return Err(WorkerErr::EgressDenied(
      format!("invalid prefix `{raw}`").into(),
    ));
  }
  for seg in raw.split('/') {
    if seg == "." || seg == ".." {
      return Err(WorkerErr::EgressDenied(
        format!("path traversal in prefix `{raw}`").into(),
      ));
    }
  }
  Ok(())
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
    let r2_meta = ObjR2Meta {
      content_type: opt.content_type,
      custom_meta: opt.custom_meta,
    };
    let payload = r2_meta.encode_with_uploaded_ms(self.now_ms())?;
    let meta = match self.store.put(&obj_key, data, opt.cond).await {
      Ok(meta) => meta,
      Err(ObjErr::AlreadyExists) => return Ok(None),
      Err(e) => return Err(WorkerErr::Obj(e.to_string().into())),
    };
    let sidecar_key = Self::sidecar_key(&obj_key)?;
    if let Err(err) = self
      .store
      .put(&sidecar_key, &payload, PutCond::overwrite())
      .await
    {
      // Compensate on sidecar failure so the main object and metadata never diverge silently.
      let _ = self.store.delete(&obj_key, DeleteCond::any()).await;
      return Err(WorkerErr::Obj(err.to_string().into()));
    }
    Ok(self.to_meta(meta))
  }

  async fn delete_batch(&self, key_li: &[&str]) -> WorkerResult<usize> {
    Ok(self.delete_batch_idx(key_li).await?.len())
  }

  async fn list(&self, opt: ObjListOpt) -> WorkerResult<ObjListRes> {
    if opt.limit == 0 {
      return Ok(ObjListRes::default());
    }
    let full_prefix = self.resolve_prefix(opt.prefix.as_deref())?;
    let scope_prefix = self.scope_prefix.as_deref().unwrap_or("");
    let mut cursor_full = match opt.cursor.as_deref() {
      Some(cursor) => {
        validate_rel_key(cursor)?;
        Some(ListCursor::new(format!("{scope_prefix}{cursor}")))
      }
      None => None,
    };
    let mut object_li = Vec::new();
    let mut delimited_prefix_li = Vec::new();
    let mut seen_prefix: HashSet<String> = HashSet::new();
    let mut truncated = false;
    let mut last_rel: Option<Box<str>> = opt.cursor.clone();
    let base_rel = opt.prefix.as_deref().unwrap_or("");

    loop {
      let remaining = opt
        .limit
        .saturating_sub(object_li.len() + delimited_prefix_li.len());
      if remaining == 0 {
        break;
      }
      let page = self
        .store
        .list_page(&ListPageReq {
          prefix: full_prefix.clone().into_boxed_str(),
          start_after: cursor_full,
          limit: remaining,
        })
        .await
        .map_err(|e| WorkerErr::Obj(e.to_string().into()))?;
      let page_len = page.item_li.len();
      if page_len == 0 {
        break;
      }
      let mut stopped = false;
      let mut page_last_full: Option<String> = None;
      let mut page_last_rel: Option<Box<str>> = None;
      for meta in page.item_li {
        if meta.key.as_str().starts_with(R2_META_PREFIX) {
          page_last_full = Some(meta.key.as_str().to_owned());
          continue;
        }
        let Some(info) = self.to_meta(meta.clone()) else {
          continue;
        };
        page_last_full = Some(meta.key.as_str().to_owned());
        page_last_rel = Some(Box::from(info.key.as_str()));
        if let Some(delim) = opt.delimiter.as_deref()
          && !delim.is_empty()
          && let Some(rest) = info.key.as_str().strip_prefix(base_rel)
          && let Some(pos) = rest.find(delim)
        {
          let group = format!("{base_rel}{}", &rest[..pos + delim.len()]);
          if !seen_prefix.contains(&group) {
            if object_li.len() + delimited_prefix_li.len() >= opt.limit {
              stopped = true;
              truncated = true;
              break;
            }
            seen_prefix.insert(group.clone());
            delimited_prefix_li.push(group.into_boxed_str());
          }
          last_rel = page_last_rel.clone();
          continue;
        }
        if object_li.len() + delimited_prefix_li.len() >= opt.limit {
          stopped = true;
          truncated = true;
          break;
        }
        last_rel = page_last_rel.clone();
        object_li.push(info);
      }
      if stopped {
        break;
      }
      if let Some(last) = page_last_rel {
        last_rel = Some(last);
      }
      if !page.truncated {
        break;
      }
      if object_li.len() + delimited_prefix_li.len() >= opt.limit {
        truncated = true;
        break;
      }
      cursor_full = page
        .next_cursor
        .or_else(|| page_last_full.map(ListCursor::new));
      if cursor_full.is_none() || page_len == 0 {
        break;
      }
    }

    Ok(ObjListRes {
      object_li,
      delimited_prefix_li,
      truncated,
      cursor: if truncated { last_rel } else { None },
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
