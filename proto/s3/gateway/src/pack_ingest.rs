//! Bounded payload ingestion and outcome normalization for `Placement::Pack` `PUT`s.

use anydb_obj_s3::{BlobRef, INLINE_MAX_BYTE, ObjectCurrentRecord, PACK_MAX_BYTE, Placement};
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_tenant::AuthSession;
use anydb_tenant::ResourceRecord;
use crc32c_simd::crc32c;
use hio::srv::Ctx;

use crate::{
  auth::refresh_tenant_state,
  bucket_cfg::BucketVersioningState,
  checksum::{SSEC_CHUNK_BYTE, chunked_sealed_total_len, seal_sse_c_chunked},
  error::{S3ErrCode, S3Error, S3Result},
  meta::{
    BLOB_KIND_OBJECT, BlobEntry, ChecksumDigest, S3Store, ScopedBlobCoord, WriteIntentTarget,
    blob_entry_key,
  },
  multipart_copy::InflightBlobGuard,
  object_stream::{IngestedPayload, PreflightQuota},
  pack::PackSubmitResult,
  sha256_stream::PayloadDigestAcc,
  sigv4_chunked::ReqPayloadStream,
  usage_ops::WriteQuotaReq,
  usage_quota::{QuotaReservation, S3QuotaLeaseSpi, S3UsageSink},
};

fn invalid(msg: &'static str) -> S3Error {
  S3Error::new(S3ErrCode::InvalidArgument, msg)
}

/// Normalized payload facts consumed by the object publication transaction.
pub(crate) struct PutIngestOutcome<L: S3QuotaLeaseSpi + 'static> {
  pub(crate) placement: Placement,
  pub(crate) crc32c: u32,
  pub(crate) size_byte: u64,
  pub(crate) etag: [u8; 16],
  pub(crate) checksum: Option<ChecksumDigest>,
  pub(crate) quota_guard: Option<QuotaReservation<L>>,
  pub(crate) inline_data: Vec<u8>,
  pub(crate) blob_entry: Option<BlobEntry>,
  pub(crate) blob_ref: Option<BlobRef>,
  pub(crate) new_obj_key: Option<anydb_spi_obj::ObjKey>,
  pub(crate) intent_guard: Option<InflightBlobGuard>,
  /// Packed needle `(pack_id, len)` to release when the KV commit fails.
  pub(crate) packed_release: Option<(u64, u64)>,
}

/// Request inputs of one bounded packed `PUT` ingestion.
pub(crate) struct PackPutReq<'a> {
  pub(crate) session: &'a AuthSession,
  pub(crate) res: &'a ResourceRecord,
  pub(crate) bucket_id: u64,
  pub(crate) key: &'a str,
  pub(crate) versioning: BucketVersioningState,
  pub(crate) cipher: Option<(&'a [u8; 32], &'a [u8])>,
  pub(crate) max_body_len: Option<u64>,
  pub(crate) declared_plain_len: u64,
  pub(crate) content_type: &'a str,
  pub(crate) known_prev: Option<Option<&'a ObjectCurrentRecord>>,
}

/// Returns `(plain_len, stored_len)` when a declared payload belongs to `Placement::Pack`.
pub(crate) fn pack_put_target(
  declared_plain_len: Option<u64>,
  encrypted: bool,
) -> Option<(u64, u64)> {
  let plain = declared_plain_len?;
  let stored = if encrypted {
    chunked_sealed_total_len(plain, SSEC_CHUNK_BYTE as u32).ok()?
  } else {
    plain
  };
  if stored > INLINE_MAX_BYTE && stored <= PACK_MAX_BYTE {
    Some((plain, stored))
  } else {
    None
  }
}

impl<B, O, S, L> S3Store<B, O, S, L>
where
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
{
  /// Reads one bounded packed `PUT` payload and seals it through the micro-batch writer.
  pub(crate) async fn ingest_and_pack_put<G>(
    &self,
    ctx: &Ctx<G>,
    req: PackPutReq<'_>,
    mut payload: ReqPayloadStream,
  ) -> S3Result<PutIngestOutcome<L>> {
    let PackPutReq {
      session,
      res,
      bucket_id,
      key,
      versioning,
      cipher,
      max_body_len,
      declared_plain_len,
      content_type,
      known_prev,
    } = req;
    let mut digest_acc = PayloadDigestAcc::from_ctx(ctx)?;
    if let Some(limit) = max_body_len
      && declared_plain_len > limit
    {
      return Err(S3Error::new(
        S3ErrCode::EntityTooLarge,
        "Your proposed upload exceeds the maximum allowed size",
      ));
    }
    let quota_state = match self
      .reserve_object_write_quota(WriteQuotaReq {
        session,
        res,
        versioning,
        key,
        known_prev,
        new_size: declared_plain_len,
      })
      .await?
    {
      Some(guard) => PreflightQuota::Reserved(guard),
      None => PreflightQuota::QuotaUnconfigured,
    };
    ctx.send_continue().await.map_err(|err| {
      S3Error::new(
        S3ErrCode::InvalidRequest,
        format!("failed sending 100-continue response: {err}"),
      )
    })?;
    let mut plain = Vec::with_capacity(usize::try_from(declared_plain_len).unwrap_or(0));
    while let Some(chunk) = payload.next_plain_chunk().await? {
      plain.extend_from_slice(chunk.as_slice());
      if plain.len() as u64 > declared_plain_len {
        return Err(invalid("payload exceeds declared Content-Length"));
      }
    }
    if plain.len() as u64 != declared_plain_len {
      return Err(invalid("payload size differs from declared Content-Length"));
    }
    digest_acc.update(&plain);
    let (etag, checksum) = digest_acc.finish()?;
    let quota_guard = match quota_state {
      PreflightQuota::Reserved(guard) => Some(guard),
      PreflightQuota::QuotaUnconfigured => None,
      PreflightQuota::Unchecked => {
        refresh_tenant_state(&self.plane, session.tenant_id).await?;
        self
          .reserve_object_write_quota(WriteQuotaReq {
            session,
            res,
            versioning,
            key,
            known_prev,
            new_size: declared_plain_len,
          })
          .await?
      }
    };
    let stored = match cipher {
      Some((enc_key, aad)) => seal_sse_c_chunked(enc_key, aad, &plain)?,
      None => plain,
    };
    let stored_size = stored.len() as u64;
    if stored_size > PACK_MAX_BYTE {
      return Err(invalid("packed payload exceeds the pack placement ceiling"));
    }
    let crc = crc32c(&stored);
    let blob_id = self.alloc_blob_id().await?;
    let coord = ScopedBlobCoord::new(session.tenant_id, bucket_id, BLOB_KIND_OBJECT, key, blob_id);
    let ok = coord.to_obj_key()?;
    match self.submit_packed_needle(blob_id, stored).await? {
      PackSubmitResult::Packed {
        pack_id, offset, ..
      } => {
        let intent_guard = match self
          .arm_packed_write_intent(
            coord,
            WriteIntentTarget::NewBlob,
            blob_entry_key(blob_id),
            pack_id,
            stored_size,
          )
          .await
        {
          Ok(guard) => guard,
          Err(err) => {
            if !self
              .release_aborted_packed_needle(pack_id, stored_size)
              .await
            {
              log::warn!("s3 failed to persist aborted packed needle release (pack_id={pack_id})");
            }
            return Err(err);
          }
        };
        let entry = BlobEntry {
          blob_id,
          blob_coord: coord,
          ref_cnt: 1,
          crc32c: crc,
          size_byte: stored_size,
        };
        Ok(PutIngestOutcome {
          placement: Placement::Pack,
          crc32c: crc,
          size_byte: declared_plain_len,
          etag,
          checksum,
          quota_guard,
          inline_data: Vec::new(),
          blob_entry: Some(entry),
          blob_ref: Some(BlobRef {
            blob_id,
            pack_id,
            offset,
            len: stored_size,
            packed: true,
            pool_id: 0,
          }),
          new_obj_key: None,
          intent_guard: Some(intent_guard),
          packed_release: Some((pack_id, stored_size)),
        })
      }
      PackSubmitResult::Unsupported(data) => {
        let intent_guard = self
          .arm_write_intent(coord, WriteIntentTarget::NewBlob, blob_entry_key(blob_id))
          .await?;
        let stored_size = data.len() as u64;
        let vcrc = match self
          .store_large_payload(&ok, &data, cipher.is_some(), content_type)
          .await
        {
          Ok(vcrc) => vcrc,
          Err(err) => {
            self.reclaim_aborted_blob(Some(coord), Some(ok)).await;
            return Err(err);
          }
        };
        Ok(into_stream_outcome(IngestedPayload::OutOfLine {
          blob_id,
          coord,
          obj_key: ok,
          crc32c: vcrc,
          plain_size: declared_plain_len,
          stored_size,
          etag,
          checksum,
          quota_guard,
          intent_guard,
        }))
      }
    }
  }
}

/// Normalizes a streaming ingest result into the publication transaction inputs.
pub(crate) fn into_stream_outcome<L: S3QuotaLeaseSpi + 'static>(
  ingested: IngestedPayload<L>,
) -> PutIngestOutcome<L> {
  match ingested {
    IngestedPayload::Inline {
      data,
      crc32c,
      plain_size,
      etag,
      checksum,
      quota_guard,
      ..
    } => PutIngestOutcome {
      placement: Placement::Inline,
      crc32c,
      size_byte: plain_size,
      etag,
      checksum,
      quota_guard,
      inline_data: data,
      blob_entry: None,
      blob_ref: None,
      new_obj_key: None,
      intent_guard: None,
      packed_release: None,
    },
    IngestedPayload::OutOfLine {
      blob_id,
      coord,
      obj_key,
      crc32c,
      plain_size,
      stored_size,
      etag,
      checksum,
      quota_guard,
      intent_guard,
    } => {
      let entry = BlobEntry {
        blob_id,
        blob_coord: coord,
        ref_cnt: 1,
        crc32c,
        size_byte: stored_size,
      };
      PutIngestOutcome {
        placement: anydb_obj_s3::placement_for(stored_size, false),
        crc32c,
        size_byte: plain_size,
        etag,
        checksum,
        quota_guard,
        inline_data: Vec::new(),
        blob_entry: Some(entry),
        blob_ref: Some(BlobRef {
          blob_id,
          pack_id: 0,
          offset: 0,
          len: stored_size,
          packed: false,
          pool_id: 0,
        }),
        new_obj_key: Some(obj_key),
        intent_guard: Some(intent_guard),
        packed_release: None,
      }
    }
  }
}
