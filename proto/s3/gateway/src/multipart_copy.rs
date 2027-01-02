//! S3 `UploadPartCopy` (`PUT /{bucket}/{key}?partNumber={n}&uploadId={id}` with `x-amz-copy-source`).

mod reclaim;

use core::cell::RefCell;

use anydb_base::crypto::ct_eq;
pub use anydb_obj_s3::key::OBJ_WRITE_INTENT;
use anydb_obj_s3::{INLINE_MAX_BYTE, key::write_intent_parts_key};
use anydb_spi_kv::{CdcSource, KeyVersion, KvErr, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{ObjKey, ObjStore, ObjStreamStore};
use anydb_spi_tenant::{AuthSession, CapMask};
use crc32c_simd::crc32c;
use hio::srv::{Ctx, Response, StatusCode};
use hio_http_base::{RangeError, parse_copy_source_range as parse_http_copy_source_range};
use icode::{Decode, Encode};
use ihash::{HashMap, HashSet};

use crate::{
  auth::{CAP_S3_READ, CAP_S3_WRITE, now_ms},
  checksum::{
    SSEC_CHUNK_BYTE, SseEnvScope, chunked_sealed_total_len, parse_sse_c_headers,
    seal_sse_c_chunked, sse_part_aad, verify_ssec_object_headers,
  },
  error::{S3ErrCode, S3Error, S3Result},
  meta::{
    BLOB_KIND_OBJECT, BLOB_KIND_PART, MultipartPartRecord, S3Store, ScopedBlobCoord, SseCAlg,
    compute_etag_bytes, etag_bytes_from_halves, format_etag_bytes, format_upload_id, mp_part_key,
    parse_upload_id,
  },
  multipart::{MAX_PART_NUMBER, PartTarget, apply_sse_headers},
  object::{check_read_preconditions, validate_object_key},
  object_copy::parse_copy_source,
  ssec_copy::ReencryptSourceReq,
  usage_ops::PartQuotaReq,
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
  writer_lifecycle::WriterLifecycleTracker,
  xml_version::render_copy_part_result,
};

fn parse_copy_source_range(raw: &str, total: u64) -> S3Result<(u64, u64)> {
  parse_http_copy_source_range(raw, total).map_err(|err| {
    let msg = match err {
      RangeError::UnsupportedUnit | RangeError::Malformed => "invalid x-amz-copy-source-range",
      RangeError::InvalidStart => "invalid copy source range start",
      RangeError::InvalidEnd => "invalid copy source range end",
      _ => "x-amz-copy-source-range out of object bounds",
    };
    S3Error::new(S3ErrCode::InvalidArgument, msg)
  })
}

/// Lifecycle state of one persistent write intent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Encode, Decode)]
#[repr(u8)]
pub enum WriteIntentState {
  /// Reserved for an in-flight publication that may still commit.
  #[default]
  Armed = 0,
  /// Publication outcome unknown; the payload stays until reclamation proves it unused.
  Uncertain = 1,
  /// Reclamation revoked publication eligibility and deletes the payload next round.
  Revoked = 2,
}

/// Role of the blob guarded by one write intent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Encode, Decode)]
#[repr(u8)]
pub enum WriteIntentTarget {
  /// Payload of the pending publication.
  #[default]
  NewBlob = 0,
  /// Object blob replaced by a publication whose outcome is unknown.
  RetiredBlob = 1,
  /// Multipart part blob replaced by a part publication whose outcome is unknown.
  ReplacedPart = 2,
}

/// Persistent intent recording one `ObjStore` blob a publication may reference.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct WriteIntentRecord {
  /// Blob coordinate guarded by this intent.
  pub coord: ScopedBlobCoord,
  /// Current lifecycle state.
  pub state: WriteIntentState,
  /// Role of `coord` in its publication.
  pub target: WriteIntentTarget,
  /// Identity of the writer that registered the intent.
  pub writer_id: u64,
  /// Write-intent key of the publication blob paired with a retired or replaced target.
  pub paired_key: Vec<u8>,
  /// KV key of the live row referencing `coord` (`BlobEntry` row or part row).
  pub ref_key: Vec<u8>,
  /// Registration timestamp in epoch ms.
  pub created_ms: u64,
}

/// Encodes the write-intent key guarding `coord`.
#[must_use]
pub fn write_intent_key(coord: &ScopedBlobCoord) -> Vec<u8> {
  write_intent_parts_key(
    coord.tenant_id,
    coord.bucket_id,
    coord.kind,
    &coord.key_hash,
    coord.ver,
  )
}

/// Parses the `ScopedBlobCoord` encoded by `ScopedBlobCoord::to_obj_key`.
#[must_use]
pub fn coord_from_obj_key(ok: &ObjKey) -> Option<ScopedBlobCoord> {
  let mut seg = ok.as_str().split('/');
  if seg.next()? != "tenant" {
    return None;
  }
  let tenant_id = seg.next()?.parse().ok()?;
  if seg.next()? != "bucket" {
    return None;
  }
  let bucket_id = seg.next()?.parse().ok()?;
  let kind = match seg.next()? {
    "o" => BLOB_KIND_OBJECT,
    "mp" => BLOB_KIND_PART,
    _ => return None,
  };
  let key_hash = u128::from_str_radix(seg.next()?, 16).ok()?.to_be_bytes();
  let ver = seg.next()?.parse().ok()?;
  if seg.next().is_some() {
    return None;
  }
  Some(ScopedBlobCoord {
    tenant_id,
    bucket_id,
    kind,
    key_hash,
    ver,
  })
}

/// Blob handed to two-round reclamation after an undetermined publication.
pub(crate) struct ReplacedBlobIntent {
  /// Replaced blob coordinate.
  pub coord: ScopedBlobCoord,
  /// Role describing which publication replaced it.
  pub target: WriteIntentTarget,
  /// KV key of the live row that still references `coord` when the commit rolled back.
  pub ref_key: Vec<u8>,
}

#[derive(Default)]
struct InflightIntentState {
  writers: WriterLifecycleTracker,
  active: HashMap<u64, HashSet<u64>>,
}

thread_local! {
  static INFLIGHT_INTENTS: RefCell<InflightIntentState> =
    RefCell::new(InflightIntentState::default());
}

pub(crate) fn inflight_register_writer(writer_id: u64) {
  INFLIGHT_INTENTS.with(|cell| {
    cell.borrow_mut().writers.register(writer_id);
  });
}

pub(crate) fn inflight_unregister_writer(writer_id: u64) {
  INFLIGHT_INTENTS.with(|cell| {
    let mut st = cell.borrow_mut();
    if !st.active.contains_key(&writer_id) {
      st.writers.unregister(writer_id);
    } else {
      st.writers.forget_local(writer_id);
    }
  });
}

fn inflight_note_active(writer_id: u64, blob_id: u64) {
  INFLIGHT_INTENTS.with(|cell| {
    cell
      .borrow_mut()
      .active
      .entry(writer_id)
      .or_default()
      .insert(blob_id);
  });
}

fn inflight_note_released(writer_id: u64, blob_id: u64) {
  INFLIGHT_INTENTS.with(|cell| {
    let mut st = cell.borrow_mut();
    let idle = match st.active.get_mut(&writer_id) {
      Some(set) => {
        set.remove(&blob_id);
        set.is_empty()
      }
      None => false,
    };
    if !idle {
      return;
    }
    st.active.remove(&writer_id);
    if !st.writers.is_local(writer_id) {
      st.writers.mark_dropped(writer_id);
    }
  });
}

fn inflight_blob_active(writer_id: u64, blob_id: u64) -> bool {
  INFLIGHT_INTENTS.with(|cell| {
    cell
      .borrow()
      .active
      .get(&writer_id)
      .is_some_and(|set| set.contains(&blob_id))
  })
}

fn writer_known_local_or_dropped(writer_id: u64) -> bool {
  INFLIGHT_INTENTS.with(|cell| cell.borrow().writers.is_known_local_or_dropped(writer_id))
}

/// RAII marker keeping a locally written blob out of premature reclamation.
pub(crate) struct InflightBlobGuard {
  writer_id: u64,
  blob_id: u64,
}

impl InflightBlobGuard {
  pub(crate) fn new(writer_id: u64, blob_id: u64) -> Self {
    inflight_note_active(writer_id, blob_id);
    Self { writer_id, blob_id }
  }
}

impl Drop for InflightBlobGuard {
  fn drop(&mut self) {
    inflight_note_released(self.writer_id, self.blob_id);
  }
}

pub(crate) async fn put_intent_version<B: KvStore>(
  kv: &B,
  key: &[u8],
  rec: &WriteIntentRecord,
  ver: KeyVersion,
) -> S3Result<bool> {
  let fence = kv.shard_fence(key)?;
  let item = WriteItem {
    key: key.to_vec(),
    op: WriteOp::Put(icode::encode(rec)),
    cond: WriteCond::IfVersion(ver),
  };
  match kv.write_batch(&[fence], &[item], None).await {
    Ok(_) => Ok(true),
    Err(KvErr::VersionMismatch | KvErr::KeyNotFound) => Ok(false),
    Err(err) => Err(err.into()),
  }
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  /// `PUT /{bucket}/{key}?partNumber={n}&uploadId={id}` with `x-amz-copy-source`.
  pub async fn upload_part_copy<G>(
    &self,
    ctx: &Ctx<G>,
    session: &AuthSession,
    target: PartTarget<'_>,
    copy_source: &str,
  ) -> S3Result<Response> {
    let PartTarget {
      bucket: dst_bucket,
      key: dst_key,
      part_number,
      upload_id: upload_id_raw,
    } = target;
    validate_object_key(dst_key)?;
    if !(1..=MAX_PART_NUMBER).contains(&part_number) {
      return Err(S3Error::new(
        S3ErrCode::InvalidArgument,
        "partNumber must be between 1 and 10000",
      ));
    }
    let upload_id = parse_upload_id(upload_id_raw)?;
    let (src_bucket, src_key, src_vid) = parse_copy_source(copy_source)?;
    validate_object_key(&src_key)?;
    let src_action = if src_vid.is_some() {
      "s3:GetObjectVersion"
    } else {
      "s3:GetObject"
    };
    let src_res = self
      .authorize_object(
        session,
        &src_bucket,
        &src_key,
        src_action,
        CapMask::from_raw(CAP_S3_READ),
      )
      .await?;
    let dst_res = self
      .authorize_object(
        session,
        dst_bucket,
        dst_key,
        "s3:PutObject",
        CapMask::from_raw(CAP_S3_WRITE),
      )
      .await?;
    let dst_bucket_id = dst_res.resource_id;
    let (up, _) = self.load_upload(dst_bucket_id, upload_id, dst_key).await?;

    let Some((src_cur, src_ex_opt, is_dm)) = self
      .load_object_by_version(src_res.resource_id, &src_key, src_vid.as_deref())
      .await?
    else {
      return Err(S3Error::new(
        S3ErrCode::NoSuchKey,
        "copy source does not exist",
      ));
    };
    if is_dm {
      return Err(S3Error::new(
        S3ErrCode::NoSuchKey,
        "copy source resolves to a delete marker",
      ));
    }

    let src_etag = format_etag_bytes(&src_cur.etag, src_cur.multipart_parts);
    if let Some(cond_resp) = check_read_preconditions(ctx, &src_etag, src_cur.updated_ms, true)? {
      return Ok(cond_resp);
    }

    let src_ssec = parse_sse_c_headers(ctx, true)?;
    verify_ssec_object_headers(
      src_ssec.as_ref(),
      src_ex_opt
        .as_ref()
        .map_or(SseCAlg::None, |e| e.sse.sse_c_alg()),
      src_ex_opt.as_ref().and_then(|e| e.sse.sse_c_key_md5()),
      true,
    )?;

    let dst_ssec = parse_sse_c_headers(ctx, false)?;
    let dst_enc_key: Option<[u8; 32]> = if !up.sse.sse_c_alg().is_none() {
      let valid = dst_ssec.as_ref().is_some_and(|dk| {
        up.sse
          .sse_c_key_md5()
          .is_some_and(|exp| ct_eq(&dk.key_md5_raw, &exp))
      });
      if !valid {
        return Err(S3Error::new(
          S3ErrCode::InvalidRequest,
          "missing or mismatched SSE-C headers for multipart upload",
        ));
      }
      dst_ssec.as_ref().map(|dk| dk.key)
    } else if dst_ssec.is_some() {
      return Err(S3Error::new(
        S3ErrCode::InvalidRequest,
        "SSE-C headers cannot be added to an unencrypted multipart upload",
      ));
    } else if !up.sse.sse_alg().is_none() {
      let dek = self.sse_provider.borrow().unwrap_dek_for_tenant(
        dst_res.tenant_id,
        dst_bucket_id,
        up.sse.sse_alg(),
        up.sse.kms_key_id(),
        SseEnvScope::MultipartUpload {
          key: dst_key,
          upload_id,
        },
        up.sse.envelope_bytes().unwrap_or(&[]),
      )?;
      Some(*dek.as_bytes())
    } else {
      None
    };

    let src_cipher = self.resolve_read_cipher(
      src_res.tenant_id,
      src_res.resource_id,
      &src_key,
      &src_cur,
      src_ex_opt.as_ref(),
      src_ssec.as_ref(),
    )?;

    let range_bounds = match ctx.header("x-amz-copy-source-range") {
      Some(hdr) => Some(parse_copy_source_range(hdr, src_cur.size_byte)?),
      None => None,
    };
    let size_byte = match range_bounds {
      Some((start, end)) => end - start + 1,
      None => src_cur.size_byte,
    };
    let part_quota_guard = self
      .reserve_part_write_quota(PartQuotaReq {
        session,
        res: &dst_res,
        key: dst_key,
        upload_id,
        part_number,
        new_part_size: size_byte,
      })
      .await?;
    let dst_aad = if dst_enc_key.is_some() {
      Some(sse_part_aad(
        dst_bucket_id,
        dst_key,
        up.sse.sse_alg(),
        up.sse.kms_key_id(),
        &format_upload_id(upload_id),
        part_number,
      )?)
    } else {
      None
    };
    let dst_cipher_ref = dst_enc_key.as_ref().zip(dst_aad.as_deref());
    let dst_stored_len = if dst_enc_key.is_some() {
      chunked_sealed_total_len(size_byte, SSEC_CHUNK_BYTE as u32)?
    } else {
      size_byte
    };

    let src_ver_id = src_vid.as_deref().map(str::to_owned).or_else(|| {
      src_ex_opt.as_ref().and_then(|e| {
        e.stored_version(src_cur.updated_ms, src_cur.version_seq)
          .format_http()
      })
    });
    let mut source = self
      .prepare_reencrypt_source_range(ReencryptSourceReq {
        src_bucket_id: src_res.resource_id,
        src_key: &src_key,
        src_version_id: src_ver_id.as_deref(),
        src_cur: &src_cur,
        src_ex: src_ex_opt.as_ref(),
        src_cipher,
        range_bounds,
      })
      .await?;

    let (inline_data, blob_coord, new_ok, _intent_guard, crc, stored_byte, etag) =
      if dst_stored_len <= INLINE_MAX_BYTE {
        let cap = usize::try_from(size_byte)
          .map_err(|_| S3Error::new(S3ErrCode::InternalError, "inline part length overflow"))?;
        let mut plain = Vec::with_capacity(cap);
        while let Some(chunk) = source.next_plain_chunk(self).await? {
          plain.extend_from_slice(&chunk);
        }
        if plain.len() as u64 != size_byte {
          return Err(S3Error::new(
            S3ErrCode::InternalError,
            "copy source inline plaintext length mismatch",
          ));
        }
        let etag = compute_etag_bytes(&plain);
        let stored = if let Some((enc_key, aad)) = dst_cipher_ref {
          seal_sse_c_chunked(enc_key, aad, &plain)?
        } else {
          plain
        };
        let crc = crc32c(&stored);
        let stored_len = stored.len() as u64;
        (stored, None, None, None, crc, stored_len, etag)
      } else {
        let part_seq = self.alloc_blob_id().await?;
        let coord = ScopedBlobCoord::new_part(
          session.tenant_id,
          dst_bucket_id,
          upload_id,
          part_number,
          part_seq,
        );
        let ok = coord.to_obj_key()?;
        let guard = self
          .arm_write_intent(
            coord,
            WriteIntentTarget::NewBlob,
            mp_part_key(dst_bucket_id, upload_id, part_number),
          )
          .await?;
        let stream_res = self
          .stream_reencrypt_to_obj(source, &ok, dst_cipher_ref, size_byte)
          .await;
        let ((ehi, elo), crc, stored_len) = match stream_res {
          Ok(res) => res,
          Err(err) => {
            self.reclaim_aborted_blob(Some(coord), Some(ok)).await;
            return Err(err);
          }
        };
        let etag = etag_bytes_from_halves(ehi, elo);
        (
          Vec::new(),
          Some(coord),
          Some(ok),
          Some(guard),
          crc,
          stored_len,
          etag,
        )
      };

    let etag_str = format_etag_bytes(&etag, 0);

    let now = now_ms();
    let part_rec = MultipartPartRecord {
      part_number,
      size_byte,
      etag,
      crc32c: crc,
      checksum: None,
      blob_coord,
      inline_data,
      stored_byte,
      updated_ms: now,
    };

    self
      .commit_part_record(
        session,
        &dst_res,
        upload_id,
        &part_rec,
        new_ok,
        part_quota_guard,
      )
      .await?;
    let xml = render_copy_part_result(now, &etag_str);
    let mut resp = Response::new(StatusCode::OK)
      .header("content-type", "application/xml")
      .body(xml.into_bytes());
    if let Some(sv) = src_ex_opt.as_ref().and_then(|e| {
      e.stored_version(src_cur.updated_ms, src_cur.version_seq)
        .format_http()
    }) {
      resp = resp.header("x-amz-copy-source-version-id", sv);
    }
    Ok(apply_sse_headers(
      resp,
      up.sse.sse_alg(),
      up.sse.kms_key_id(),
      up.sse.sse_c_alg(),
      up.sse.sse_c_key_md5(),
    ))
  }
}
