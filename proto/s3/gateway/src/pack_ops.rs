//! Packed needle read paths, copy re-encryption helpers, and pack volume compaction.

use anydb_obj_s3::{BlobRef, ObjectCurrentRecord};
use anydb_spi_kv::{CdcSource, KvErr, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, ObjStreamStore, PackedNeedleRef, RangeSpec};
use anydb_spi_tenant::{AuthSession, CapMask};
use crc32c_simd::crc32c;
use hio::srv::{Response, StatusCode};

mod compact;
mod retired;
mod target;
mod target_occupancy;

pub(crate) use retired::{next_scan_cursor, retired_pack_intent_key};

use crate::{
  auth::{CAP_S3_READ, CAP_S3_WRITE, denied, now_ms},
  checksum::{ChunkedOpenReq, open_chunked_stored_checked, seal_sse_c_chunked},
  error::{S3ErrCode, S3Error, S3Result},
  keys::pack_obj_key,
  meta::{
    BLOB_KIND_OBJECT, BlobEntry, ObjectExtraMeta, OrphanBlob, S3Store, ScopedBlobCoord, SseAlg,
    WriteIntentTarget, blob_entry_key, compute_etag_bytes, parse_upload_id,
  },
  multipart_copy::{
    InflightBlobGuard, ReplacedBlobIntent, WriteIntentRecord, WriteIntentState, coord_from_obj_key,
    write_intent_key,
  },
  object::validate_object_key,
  object_copy::parse_copy_source,
  pack::PackSubmitResult,
  ssec_copy::CopyPlainSource,
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

/// Rebuilds the physical needle locator of one packed blob reference.
fn packed_needle(bref: &BlobRef) -> S3Result<PackedNeedleRef> {
  let len = u32::try_from(bref.len)
    .map_err(|_| S3Error::new(S3ErrCode::InternalError, "packed needle length exceeds u32"))?;
  Ok(PackedNeedleRef {
    blob_id: bref.blob_id,
    pack_id: bref.pack_id,
    offset: bref.offset,
    len,
  })
}

/// Request inputs of one packed plaintext `GET`.
pub(crate) struct PackedPlainServe<'a> {
  pub(crate) bucket_id: u64,
  pub(crate) key: &'a str,
  pub(crate) version_id: Option<&'a str>,
  pub(crate) version_seq: u64,
  pub(crate) bref: &'a BlobRef,
  pub(crate) crc32c: u32,
}

/// Request inputs of one packed encrypted `GET`.
pub(crate) struct PackedEncServe<'a> {
  pub(crate) bucket_id: u64,
  pub(crate) key: &'a str,
  pub(crate) version_id: Option<&'a str>,
  pub(crate) version_seq: u64,
  pub(crate) bref: &'a BlobRef,
  pub(crate) crc32c: u32,
  pub(crate) dec_key: &'a [u8; 32],
  pub(crate) aad: &'a [u8],
  pub(crate) sse_alg: SseAlg,
  pub(crate) kms_key_id: &'a str,
  pub(crate) multipart_parts: u32,
  pub(crate) plain_len: u64,
  pub(crate) status: StatusCode,
  pub(crate) range_bounds: Option<(u64, u64)>,
}

/// Request inputs of one re-encrypting copy into `Placement::Pack`.
pub(crate) struct PackedCopyReq<'a> {
  pub(crate) session: &'a AuthSession,
  pub(crate) dst_bucket_id: u64,
  pub(crate) dst_key: &'a str,
  pub(crate) dst_cipher: Option<&'a ([u8; 32], Vec<u8>)>,
  pub(crate) dst_content_type: &'a str,
  pub(crate) plain_size: u64,
  pub(crate) source: CopyPlainSource,
}

/// Request inputs for checking `UploadPartCopy` source size against `max_object_bytes`.
pub(crate) struct UploadPartCopyMaxBytesReq<'a> {
  pub(crate) dst_bucket: &'a str,
  pub(crate) dst_key: &'a str,
  pub(crate) upload_id_raw: &'a str,
  pub(crate) copy_source: &'a str,
  pub(crate) max_object_bytes: u64,
}

struct PackedReloadReq<'a> {
  bucket_id: u64,
  key: &'a str,
  version_id: Option<&'a str>,
  version_seq: u64,
  old_pack_id: u64,
  fallback_crc: u32,
}

struct PackedCopyWriteReq<'a> {
  session: &'a AuthSession,
  dst_bucket_id: u64,
  dst_key: &'a str,
  stored: Vec<u8>,
  etag: [u8; 16],
  already_encrypted: bool,
  content_type: &'a str,
}

/// Destination facts of one re-encrypting copy into `Placement::Pack`.
pub(crate) struct PackedCopyDst {
  pub(crate) blob_ref: BlobRef,
  pub(crate) blob_entry: BlobEntry,
  pub(crate) obj_cleanup: Option<ObjKey>,
  pub(crate) coord: Option<ScopedBlobCoord>,
  pub(crate) release_len: Option<u64>,
  pub(crate) etag: [u8; 16],
  pub(crate) crc32c: u32,
  /// Armed publication intent kept alive until the destination write commits.
  pub(crate) intent_guard: Option<InflightBlobGuard>,
}

impl<B, O, S, L> S3Store<B, O, S, L>
where
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
{
  /// Reads one packed plaintext object, reloading once when compaction relocated the needle.
  pub(crate) async fn serve_packed_plain_object(
    &self,
    req: PackedPlainServe<'_>,
    range_bounds: Option<(u64, u64)>,
    slice_len: u64,
  ) -> S3Result<Vec<u8>> {
    let mut bref = req.bref.clone();
    let mut expected_crc = req.crc32c;
    for attempt in 0..2_u8 {
      let _lease = self.acquire_pack_read_lease(bref.pack_id);
      let pack_key = pack_obj_key(bref.pack_id)?;
      let needle = packed_needle(&bref)?;
      let read_res = match range_bounds {
        Some((start, _end)) => {
          let len = u32::try_from(slice_len)
            .map_err(|_| S3Error::new(S3ErrCode::InvalidRange, "range exceeds u32"))?;
          self
            .obj
            .range_read_packed_needle_at(&pack_key, needle, RangeSpec { off: start, len })
            .await
        }
        None => self.obj.get_packed_needle_at(&pack_key, needle).await,
      };
      match read_res {
        Ok(payload) => {
          if range_bounds.is_none() && expected_crc != 0 && crc32c(&payload) != expected_crc {
            return Err(S3Error::new(
              S3ErrCode::InternalError,
              "packed payload failed CRC32C integrity check",
            ));
          }
          return Ok(payload);
        }
        Err(ObjErr::NotFound) if attempt == 0 => {
          let (next, next_crc) = self
            .reload_packed_bref(PackedReloadReq {
              bucket_id: req.bucket_id,
              key: req.key,
              version_id: req.version_id,
              version_seq: req.version_seq,
              old_pack_id: bref.pack_id,
              fallback_crc: expected_crc,
            })
            .await?;
          expected_crc = next_crc;
          bref = next;
        }
        Err(err) => return Err(err.into()),
      }
    }
    Err(S3Error::new(
      S3ErrCode::InternalError,
      "packed needle read retry exhausted",
    ))
  }

  /// Serves one packed encrypted object without probing `ScopedBlobCoord` object keys.
  pub(crate) async fn serve_packed_encrypted_object(
    &self,
    req: PackedEncServe<'_>,
  ) -> S3Result<Response> {
    let stored = {
      let _lease = self.acquire_pack_read_lease(req.bref.pack_id);
      let pack_key = pack_obj_key(req.bref.pack_id)?;
      let needle = packed_needle(req.bref)?;
      match self.obj.get_packed_needle_at(&pack_key, needle).await {
        Ok(bytes) => bytes,
        Err(ObjErr::NotFound) => {
          drop(_lease);
          self.reload_packed_ciphertext(&req).await?
        }
        Err(err) => return Err(err.into()),
      }
    };
    if req.crc32c != 0 && crc32c(&stored) != req.crc32c {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "packed payload failed CRC32C integrity check",
      ));
    }
    let plain = open_chunked_stored_checked(
      &ChunkedOpenReq {
        key: req.dec_key,
        bucket_id: req.bucket_id,
        obj_key: req.key,
        sse_alg: req.sse_alg,
        kms_key_id: req.kms_key_id,
        aad: req.aad,
        multipart_parts: req.multipart_parts,
        expected_plain_len: Some(req.plain_len),
      },
      &stored,
    )?;
    let payload = match req.range_bounds {
      Some((start, end)) => plain
        .get(start as usize..=end as usize)
        .ok_or_else(|| S3Error::new(S3ErrCode::InvalidRange, "encrypted slice out of bounds"))?
        .to_vec(),
      None => plain,
    };
    Ok(Response::from_vec(req.status, payload))
  }

  async fn reload_packed_bref(&self, req: PackedReloadReq<'_>) -> S3Result<(BlobRef, u32)> {
    let PackedReloadReq {
      bucket_id,
      key,
      version_id,
      version_seq,
      old_pack_id,
      fallback_crc,
    } = req;
    let loaded = match version_id {
      Some(vid) => {
        let Some((cur, ex, is_dm)) = self
          .load_object_by_version(bucket_id, key, Some(vid))
          .await?
        else {
          return Err(ObjErr::NotFound.into());
        };
        (!is_dm).then_some((cur, ex))
      }
      None => self.load_current_object(bucket_id, key).await?,
    };
    let Some((cur, ex)) = loaded else {
      return Err(ObjErr::NotFound.into());
    };
    let Some(next) = cur
      .blob_ref
      .filter(|b| b.packed && b.pack_id != old_pack_id)
      .filter(|_| cur.version_seq == version_seq)
    else {
      return Err(ObjErr::NotFound.into());
    };
    Ok((next, ex.map_or(fallback_crc, |e| e.crc32c)))
  }

  async fn reload_packed_ciphertext(&self, req: &PackedEncServe<'_>) -> S3Result<Vec<u8>> {
    let (bref, _) = self
      .reload_packed_bref(PackedReloadReq {
        bucket_id: req.bucket_id,
        key: req.key,
        version_id: req.version_id,
        version_seq: req.version_seq,
        old_pack_id: req.bref.pack_id,
        fallback_crc: req.crc32c,
      })
      .await?;
    let pack_key = pack_obj_key(bref.pack_id)?;
    let _lease = self.acquire_pack_read_lease(bref.pack_id);
    self
      .obj
      .get_packed_needle_at(&pack_key, packed_needle(&bref)?)
      .await
      .map_err(S3Error::from)
  }

  /// Reads and decrypts one packed copy source into plaintext bytes.
  pub(crate) async fn read_packed_plain_for_copy(
    &self,
    cur: &ObjectCurrentRecord,
    ex_opt: Option<&ObjectExtraMeta>,
    src_bucket_id: u64,
    src_key: &str,
    src_version_id: Option<&str>,
    src_cipher: Option<&([u8; 32], Vec<u8>)>,
  ) -> S3Result<Vec<u8>> {
    let Some(bref) = cur.blob_ref.clone().filter(|b| b.packed) else {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "copy source is not packed",
      ));
    };
    let stored = {
      let _lease = self.acquire_pack_read_lease(bref.pack_id);
      let pack_key = pack_obj_key(bref.pack_id)?;
      match self
        .obj
        .get_packed_needle_at(&pack_key, packed_needle(&bref)?)
        .await
      {
        Ok(bytes) => bytes,
        Err(ObjErr::NotFound) => {
          drop(_lease);
          let (next_bref, _) = self
            .reload_packed_bref(PackedReloadReq {
              bucket_id: src_bucket_id,
              key: src_key,
              version_id: src_version_id,
              version_seq: cur.version_seq,
              old_pack_id: bref.pack_id,
              fallback_crc: ex_opt.map_or(0, |e| e.crc32c),
            })
            .await?;
          let next_lease = self.acquire_pack_read_lease(next_bref.pack_id);
          let next_key = pack_obj_key(next_bref.pack_id)?;
          let bytes = self
            .obj
            .get_packed_needle_at(&next_key, packed_needle(&next_bref)?)
            .await?;
          drop(next_lease);
          bytes
        }
        Err(err) => return Err(err.into()),
      }
    };
    let expected_crc = ex_opt.map_or(0, |e| e.crc32c);
    if expected_crc != 0 && crc32c(&stored) != expected_crc {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "copy source payload failed CRC32C integrity check",
      ));
    }
    let Some((dec_key, base_aad)) = src_cipher else {
      return Ok(stored);
    };
    let sse_alg = ex_opt.map_or(SseAlg::None, |e| e.sse.sse_alg());
    let kms_key_id = ex_opt.map_or("", |e| e.sse.kms_key_id()).to_owned();
    open_chunked_stored_checked(
      &ChunkedOpenReq {
        key: dec_key,
        bucket_id: src_bucket_id,
        obj_key: src_key,
        sse_alg,
        kms_key_id: &kms_key_id,
        aad: base_aad,
        multipart_parts: cur.multipart_parts,
        expected_plain_len: Some(cur.size_byte),
      },
      &stored,
    )
  }

  /// Seals one stored payload into a pack volume, falling back to a striped object on `Unsupported`.
  async fn write_packed_for_copy(&self, req: PackedCopyWriteReq<'_>) -> S3Result<PackedCopyDst> {
    let PackedCopyWriteReq {
      session,
      dst_bucket_id,
      dst_key,
      stored,
      etag,
      already_encrypted,
      content_type,
    } = req;
    let crc = crc32c(&stored);
    let stored_size = stored.len() as u64;
    let blob_id = self.alloc_blob_id().await?;
    let coord = ScopedBlobCoord::new(
      session.tenant_id,
      dst_bucket_id,
      BLOB_KIND_OBJECT,
      dst_key,
      blob_id,
    );
    let ok = coord.to_obj_key()?;
    match self.submit_packed_needle(blob_id, stored).await? {
      PackSubmitResult::Packed {
        pack_id, offset, ..
      } => {
        let guard = self
          .arm_packed_intent_or_release(
            coord,
            WriteIntentTarget::NewBlob,
            blob_entry_key(blob_id),
            pack_id,
            stored_size,
          )
          .await?;
        let entry = BlobEntry {
          blob_id,
          blob_coord: coord,
          ref_cnt: 1,
          crc32c: crc,
          size_byte: stored_size,
        };
        Ok(PackedCopyDst {
          blob_ref: BlobRef {
            blob_id,
            pack_id,
            offset,
            len: stored_size,
            packed: true,
            pool_id: 0,
          },
          blob_entry: entry,
          obj_cleanup: None,
          coord: Some(coord),
          release_len: Some(stored_size),
          etag,
          crc32c: crc,
          intent_guard: Some(guard),
        })
      }
      PackSubmitResult::Unsupported(data) => {
        let guard = self
          .arm_write_intent(coord, WriteIntentTarget::NewBlob, blob_entry_key(blob_id))
          .await?;
        let stored_size = data.len() as u64;
        let vcrc = match self
          .store_large_payload(&ok, &data, already_encrypted, content_type)
          .await
        {
          Ok(vcrc) => vcrc,
          Err(err) => {
            self.reclaim_aborted_blob(Some(coord), Some(ok)).await;
            return Err(err);
          }
        };
        let entry = BlobEntry {
          blob_id,
          blob_coord: coord,
          ref_cnt: 1,
          crc32c: vcrc,
          size_byte: stored_size,
        };
        Ok(PackedCopyDst {
          blob_ref: BlobRef {
            blob_id,
            pack_id: 0,
            offset: 0,
            len: stored_size,
            packed: false,
            pool_id: 0,
          },
          blob_entry: entry,
          obj_cleanup: Some(ok),
          coord: Some(coord),
          release_len: None,
          etag,
          crc32c: vcrc,
          intent_guard: Some(guard),
        })
      }
    }
  }

  /// Reads and re-encrypts one copy source into `Placement::Pack`.
  pub(crate) async fn write_packed_copy_reencrypted(
    &self,
    req: PackedCopyReq<'_>,
  ) -> S3Result<PackedCopyDst> {
    let PackedCopyReq {
      session,
      dst_bucket_id,
      dst_key,
      dst_cipher,
      dst_content_type,
      plain_size,
      mut source,
    } = req;
    let mut plain = Vec::with_capacity(usize::try_from(plain_size).unwrap_or(0));
    while let Some(chunk) = source.next_plain_chunk(self).await? {
      plain.extend_from_slice(&chunk);
    }
    let etag = compute_etag_bytes(&plain);
    let stored = match dst_cipher {
      Some((enc_key, aad)) => seal_sse_c_chunked(enc_key, aad, &plain)?,
      None => plain,
    };
    self
      .write_packed_for_copy(PackedCopyWriteReq {
        session,
        dst_bucket_id,
        dst_key,
        stored,
        etag,
        already_encrypted: dst_cipher.is_some(),
        content_type: dst_content_type,
      })
      .await
  }

  /// Enforces `max_object_bytes` on the copy source of an `UploadPartCopy` request.
  pub(crate) async fn check_upload_part_copy_max_bytes(
    &self,
    session: &AuthSession,
    req: UploadPartCopyMaxBytesReq<'_>,
  ) -> S3Result<()> {
    let UploadPartCopyMaxBytesReq {
      dst_bucket,
      dst_key,
      upload_id_raw,
      copy_source,
      max_object_bytes,
    } = req;
    validate_object_key(dst_key)?;
    let upload_id = parse_upload_id(upload_id_raw)?;
    let (src_bucket, src_key, src_vid) = parse_copy_source(copy_source)?;
    validate_object_key(&src_key)?;
    let src_action = if src_vid.is_some() {
      "s3:GetObjectVersion"
    } else {
      "s3:GetObject"
    };
    let read = CapMask::from_raw(CAP_S3_READ);
    let write = CapMask::from_raw(CAP_S3_WRITE);
    let src_res = self
      .authorize_object(session, &src_bucket, &src_key, src_action, read)
      .await?;
    let dst_res = self
      .authorize_object(session, dst_bucket, dst_key, "s3:PutObject", write)
      .await?;
    let _ = self
      .load_upload(dst_res.resource_id, upload_id, dst_key)
      .await?;
    let Some((src_cur, _, is_dm)) = self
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
    if src_cur.size_byte > max_object_bytes {
      return Err(denied("copy source exceeds scoped max_object_bytes"));
    }
    Ok(())
  }

  /// Turns replaced object blobs into `RetiredBlob` reclamation targets.
  pub(crate) fn retired_object_intents(&self, ok_li: &[OrphanBlob]) -> Vec<ReplacedBlobIntent> {
    ok_li
      .iter()
      .filter_map(|blob| coord_from_obj_key(blob.obj_key()))
      .map(|coord| ReplacedBlobIntent {
        ref_key: blob_entry_key(coord.ver),
        coord,
        target: WriteIntentTarget::RetiredBlob,
      })
      .collect()
  }

  /// Builds a `ReplacedPart` reclamation target for a replaced multipart part blob.
  pub(crate) fn replaced_part_intent(
    &self,
    coord: ScopedBlobCoord,
    part_key: Vec<u8>,
  ) -> ReplacedBlobIntent {
    ReplacedBlobIntent {
      coord,
      target: WriteIntentTarget::ReplacedPart,
      ref_key: part_key,
    }
  }

  /// Releases one aborted packed needle when its parent write transaction fails or aborts.
  pub async fn release_packed_needle(&self, packed: Option<(u64, u64)>) {
    if let Some((pack_id, len)) = packed
      && !self.release_aborted_packed_needle(pack_id, len).await
    {
      log::warn!("s3 failed to persist aborted packed needle release (pack_id={pack_id})");
    }
  }

  /// Releases a definitely aborted packed needle only when its armed write
  /// intent row was actually removed by this call (`Ok(true)`). A missing row
  /// means the publication already decided, so the needle must stay referenced.
  pub(crate) async fn reclaim_aborted_packed_publication(
    &self,
    coord: Option<ScopedBlobCoord>,
    packed: Option<(u64, u64)>,
  ) {
    let (Some((pack_id, len)), Some(coord)) = (packed, coord) else {
      return;
    };
    match self.delete_write_intent_row(&coord).await {
      Ok(true) => {
        if !self.release_aborted_packed_needle(pack_id, len).await {
          log::warn!("s3 failed to persist aborted packed needle release (pack_id={pack_id})");
        }
      }
      Ok(false) => {}
      Err(err) => log::warn!(
        "s3 failed deleting aborted packed write intent: {}",
        err.message()
      ),
    }
  }

  /// Persists an `Armed` intent for a packed needle and releases the packed
  /// needle immediately only when the intent write definitely failed pre-commit.
  /// `KvErr::Undetermined` and `KvErr::AlreadyExists` leave any persisted intent
  /// row to `sweep_write_intents` so shared pack `live_byte` is never decremented twice.
  pub(crate) async fn arm_packed_intent_or_release(
    &self,
    coord: ScopedBlobCoord,
    target: WriteIntentTarget,
    ref_key: Vec<u8>,
    pack_id: u64,
    packed_len: u64,
  ) -> S3Result<InflightBlobGuard> {
    let guard = InflightBlobGuard::new(self.writer_id, coord.ver);
    let key = write_intent_key(&coord);
    let rec = WriteIntentRecord {
      coord,
      state: WriteIntentState::Armed,
      target,
      writer_id: self.writer_id,
      paired_key: encode_packed_intent_pair(pack_id, packed_len),
      ref_key,
      created_ms: now_ms(),
    };
    let kv = self.plane.store();
    let fence = kv.shard_fence(&key)?;
    let item = WriteItem {
      key,
      op: WriteOp::Put(icode::encode(&rec)),
      cond: WriteCond::IfAbsent,
    };
    match kv.write_batch(&[fence], &[item], None).await {
      Ok(_) => Ok(guard),
      Err(err) => {
        if !matches!(err, KvErr::Undetermined | KvErr::AlreadyExists)
          && !self
            .release_aborted_packed_needle(pack_id, packed_len)
            .await
        {
          log::warn!("s3 failed to persist aborted packed needle release (pack_id={pack_id})");
        }
        Err(err.into())
      }
    }
  }

  /// Deletes one armed write intent row after a definite publication failure.
  ///
  /// Returns `true` only when this call actually removed the row; `false` means
  /// the row was already consumed or removed, so no packed needle may be freed.
  pub(crate) async fn delete_write_intent_row(&self, coord: &ScopedBlobCoord) -> S3Result<bool> {
    let kv = self.plane.store();
    let key = write_intent_key(coord);
    let fence = kv.shard_fence(&key)?;
    let item = WriteItem {
      key,
      op: WriteOp::Delete,
      cond: WriteCond::IfPresent,
    };
    match kv.write_batch(&[fence], &[item], None).await {
      Ok(_) => Ok(true),
      Err(KvErr::KeyNotFound | KvErr::VersionMismatch) => Ok(false),
      Err(err) => Err(err.into()),
    }
  }
}

const PACKED_INTENT_PAIR_BYTE: usize = 16;

fn encode_packed_intent_pair(pack_id: u64, len: u64) -> Vec<u8> {
  let mut raw = Vec::with_capacity(PACKED_INTENT_PAIR_BYTE);
  raw.extend_from_slice(&pack_id.to_be_bytes());
  raw.extend_from_slice(&len.to_be_bytes());
  raw
}

/// Decodes the packed `(pack_id, len)` pair stored in a `NewBlob` intent `paired_key`.
pub(crate) fn decode_packed_intent_pair(raw: &[u8]) -> Option<(u64, u64)> {
  if raw.len() != PACKED_INTENT_PAIR_BYTE {
    return None;
  }
  let pack_id = u64::from_be_bytes(raw.get(..8)?.try_into().ok()?);
  let len = u64::from_be_bytes(raw.get(8..16)?.try_into().ok()?);
  Some((pack_id, len))
}
