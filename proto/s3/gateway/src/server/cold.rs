//! Cold-path S3 request dispatch split into small per-target frames.

use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use hio::srv::{Method, Response, StatusCode};
use hio_exec::cold::debug_cold_pin;

use super::{ColdDispatchReq, S3Gateway};
use crate::{
  auth::QueryParams,
  direct_file::{DirectFileBody, DirectFileDuplicate},
  error::{S3ErrCode, S3Error, S3Result},
  multipart::PartTarget,
  multipart_complete::CompleteMultipartMaxBytesReq,
  object_copy::CopyObjectReq,
  object_meta_ops::ObjectMetaWriteReq,
  pack_ops::UploadPartCopyMaxBytesReq,
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

fn unsupported_method_err() -> S3Error {
  S3Error::new(
    S3ErrCode::MethodNotAllowed,
    "unsupported S3 request method or subresource",
  )
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Gateway<B, O, S, L>
{
  #[inline(never)]
  pub(super) async fn dispatch_cold(&self, req: ColdDispatchReq<'_, Self>) -> S3Result<Response>
  where
    DirectFileDuplicate<O>: DirectFileBody,
  {
    match (req.bucket, req.key) {
      (None, None) if req.ctx.method() == Method::Get => {
        let session = req.caller.session;
        debug_cold_pin(|| self.store.list_buckets(session)).await
      }
      (None, None) if req.ctx.method() == Method::Head => Ok(Response::new(StatusCode::OK)),
      (None, _) => Err(S3Error::new(
        S3ErrCode::MethodNotAllowed,
        "unsupported service-level method",
      )),
      (Some(b), None) => self.dispatch_bucket_cold(&req, b).await,
      (Some(b), Some(k)) => self.dispatch_object_cold(req, b, k).await,
    }
  }

  #[inline(never)]
  async fn dispatch_bucket_cold(
    &self,
    req: &ColdDispatchReq<'_, Self>,
    b: &str,
  ) -> S3Result<Response> {
    let store = &self.store;
    let caller = req.caller;
    let session = caller.session;
    let (ctx, query, body) = (req.ctx, req.query, req.body);

    match ctx.method() {
      Method::Get if is_bucket_cfg_get(query) => {
        self.dispatch_bucket_cfg_get_cold(session, b, query).await
      }
      Method::Put if is_bucket_cfg_put(query) => {
        self
          .dispatch_bucket_cfg_put_cold(session, b, query, body)
          .await
      }
      Method::Delete if is_bucket_cfg_delete(query) => {
        self
          .dispatch_bucket_cfg_delete_cold(session, b, query)
          .await
      }
      Method::Get if query.has("versions") => {
        debug_cold_pin(|| store.list_object_versions_caller(caller, b, query)).await
      }
      Method::Get if query.has("uploads") => {
        debug_cold_pin(|| store.list_multipart_uploads(session, b, query)).await
      }
      Method::Get => debug_cold_pin(|| store.list_objects_caller(caller, b, query)).await,
      Method::Put => {
        let lock_enabled = ctx
          .header("x-amz-bucket-object-lock-enabled")
          .is_some_and(|v| v.eq_ignore_ascii_case("true"));
        debug_cold_pin(|| store.create_bucket(session, b, lock_enabled)).await
      }
      Method::Head => debug_cold_pin(|| store.head_bucket_caller(caller, b)).await,
      Method::Delete => debug_cold_pin(|| store.delete_bucket(session, b)).await,
      Method::Post if query.has("delete") => {
        debug_cold_pin(|| store.delete_objects(ctx, session, b, body)).await
      }
      _ => Err(unsupported_method_err()),
    }
  }

  #[inline(never)]
  async fn dispatch_bucket_cfg_get_cold(
    &self,
    session: &anydb_spi_tenant::AuthSession,
    b: &str,
    query: &QueryParams,
  ) -> S3Result<Response> {
    let store = &self.store;
    if query.has("notification") {
      debug_cold_pin(|| store.get_notification(session, b)).await
    } else if query.has("location") {
      debug_cold_pin(|| store.get_bucket_location(session, b)).await
    } else if query.has("cors") {
      debug_cold_pin(|| store.get_bucket_cors(session, b)).await
    } else if query.has("tagging") {
      debug_cold_pin(|| store.get_bucket_tagging(session, b)).await
    } else if query.has("policy") {
      debug_cold_pin(|| store.get_bucket_policy(session, b)).await
    } else if query.has("policyStatus") {
      debug_cold_pin(|| store.get_bucket_policy_status(session, b)).await
    } else if query.has("publicAccessBlock") {
      debug_cold_pin(|| store.get_public_access_block(session, b)).await
    } else if query.has("versioning") {
      debug_cold_pin(|| store.get_bucket_versioning(session, b)).await
    } else if query.has("lifecycle") {
      debug_cold_pin(|| store.get_bucket_lifecycle(session, b)).await
    } else if query.has("encryption") {
      debug_cold_pin(|| store.get_bucket_encryption(session, b)).await
    } else if query.has("object-lock") {
      debug_cold_pin(|| store.get_object_lock(session, b)).await
    } else if query.has("quota") {
      debug_cold_pin(|| store.get_bucket_quota(session, b)).await
    } else if query.has("usage") {
      debug_cold_pin(|| store.get_bucket_usage(session, b)).await
    } else {
      Err(unsupported_method_err())
    }
  }

  #[inline(never)]
  async fn dispatch_bucket_cfg_put_cold(
    &self,
    session: &anydb_spi_tenant::AuthSession,
    b: &str,
    query: &QueryParams,
    body: &[u8],
  ) -> S3Result<Response> {
    let store = &self.store;
    if query.has("notification") {
      debug_cold_pin(|| store.put_notification(session, b, body)).await
    } else if query.has("cors") {
      debug_cold_pin(|| store.put_bucket_cors(session, b, body)).await
    } else if query.has("tagging") {
      debug_cold_pin(|| store.put_bucket_tagging(session, b, body)).await
    } else if query.has("policy") {
      debug_cold_pin(|| store.put_bucket_policy(session, b, body)).await
    } else if query.has("publicAccessBlock") {
      debug_cold_pin(|| store.put_public_access_block(session, b, body)).await
    } else if query.has("versioning") {
      debug_cold_pin(|| store.put_bucket_versioning(session, b, body)).await
    } else if query.has("lifecycle") {
      debug_cold_pin(|| store.put_bucket_lifecycle(session, b, body)).await
    } else if query.has("encryption") {
      debug_cold_pin(|| store.put_bucket_encryption(session, b, body)).await
    } else if query.has("object-lock") {
      debug_cold_pin(|| store.put_object_lock(session, b, body)).await
    } else if query.has("quota") {
      debug_cold_pin(|| store.put_bucket_quota(session, b, body)).await
    } else {
      Err(unsupported_method_err())
    }
  }

  #[inline(never)]
  async fn dispatch_bucket_cfg_delete_cold(
    &self,
    session: &anydb_spi_tenant::AuthSession,
    b: &str,
    query: &QueryParams,
  ) -> S3Result<Response> {
    let store = &self.store;
    if query.has("cors") {
      debug_cold_pin(|| store.delete_bucket_cors(session, b)).await
    } else if query.has("tagging") {
      debug_cold_pin(|| store.delete_bucket_tagging(session, b)).await
    } else if query.has("policy") {
      debug_cold_pin(|| store.delete_bucket_policy(session, b)).await
    } else if query.has("publicAccessBlock") {
      debug_cold_pin(|| store.delete_public_access_block(session, b)).await
    } else if query.has("lifecycle") {
      debug_cold_pin(|| store.delete_bucket_lifecycle(session, b)).await
    } else if query.has("encryption") {
      debug_cold_pin(|| store.delete_bucket_encryption(session, b)).await
    } else if query.has("quota") {
      debug_cold_pin(|| store.delete_bucket_quota(session, b)).await
    } else {
      Err(unsupported_method_err())
    }
  }

  #[inline(never)]
  async fn dispatch_object_cold(
    &self,
    req: ColdDispatchReq<'_, Self>,
    b: &str,
    k: &str,
  ) -> S3Result<Response> {
    let store = &self.store;
    let session = req.caller.session;
    let (ctx, query, body) = (req.ctx, req.query, req.body);
    let max_body = u64::try_from(self.cfg.max_body_len).ok();
    let meta = || ObjectMetaWriteReq {
      bucket: b,
      key: k,
      query,
      body,
    };

    match ctx.method() {
      Method::Get if query.has("tagging") => {
        debug_cold_pin(|| store.get_object_tagging(session, b, k, query)).await
      }
      Method::Put if query.has("tagging") => {
        debug_cold_pin(|| store.put_object_tagging(ctx, session, meta())).await
      }
      Method::Delete if query.has("tagging") => {
        debug_cold_pin(|| store.delete_object_tagging(session, b, k, query)).await
      }
      Method::Get if query.has("retention") => {
        debug_cold_pin(|| store.get_object_retention(session, b, k, query)).await
      }
      Method::Put if query.has("retention") => {
        debug_cold_pin(|| store.put_object_retention(ctx, session, meta())).await
      }
      Method::Get if query.has("legal-hold") => {
        debug_cold_pin(|| store.get_object_legal_hold(session, b, k, query)).await
      }
      Method::Put if query.has("legal-hold") => {
        debug_cold_pin(|| store.put_object_legal_hold(session, b, k, query, body)).await
      }
      Method::Get if query.has("attributes") => {
        debug_cold_pin(|| store.get_object_attributes(session, b, k, query)).await
      }
      Method::Post if query.has("uploads") => {
        debug_cold_pin(|| store.create_multipart_upload(ctx, session, b, k)).await
      }
      Method::Post if let Some(upload_id) = query.get("uploadId") => {
        if let Some(max_bytes) = req.scoped_max_bytes {
          debug_cold_pin(|| {
            store.check_complete_multipart_max_bytes(
              session,
              CompleteMultipartMaxBytesReq {
                bucket: b,
                key: k,
                upload_id_raw: upload_id,
                body,
                max_object_bytes: max_bytes,
              },
            )
          })
          .await?;
        }
        debug_cold_pin(|| store.complete_multipart_upload(session, b, k, upload_id, body)).await
      }
      Method::Put if let Some(upload_id) = query.get("uploadId") => {
        let part_raw = query.get("partNumber").ok_or_else(|| {
          S3Error::new(
            S3ErrCode::InvalidArgument,
            "missing partNumber query parameter",
          )
        })?;
        let part_num = part_raw.parse::<u32>().map_err(|_| {
          S3Error::new(
            S3ErrCode::InvalidArgument,
            "invalid partNumber query parameter",
          )
        })?;
        let target_part = PartTarget {
          bucket: b,
          key: k,
          part_number: part_num,
          upload_id,
        };
        if let Some(copy_src) = ctx.header("x-amz-copy-source") {
          if let Some(max_bytes) = req.scoped_max_bytes {
            debug_cold_pin(|| {
              store.check_upload_part_copy_max_bytes(
                session,
                UploadPartCopyMaxBytesReq {
                  dst_bucket: b,
                  dst_key: k,
                  upload_id_raw: upload_id,
                  copy_source: copy_src,
                  max_object_bytes: max_bytes,
                },
              )
            })
            .await?;
          }
          debug_cold_pin(|| store.upload_part_copy(ctx, session, target_part, copy_src)).await
        } else {
          let stream = req.payload.take().ok_or_else(|| {
            S3Error::new(S3ErrCode::InternalError, "missing streaming upload body")
          })?;
          debug_cold_pin(|| store.upload_part_stream(ctx, session, target_part, max_body, stream))
            .await
        }
      }
      Method::Get if let Some(upload_id) = query.get("uploadId") => {
        debug_cold_pin(|| store.list_parts(session, b, k, upload_id, query)).await
      }
      Method::Delete if let Some(upload_id) = query.get("uploadId") => {
        debug_cold_pin(|| store.abort_multipart_upload(session, b, k, upload_id)).await
      }
      Method::Put if let Some(copy_src) = ctx.header("x-amz-copy-source") => {
        debug_cold_pin(|| {
          store.copy_object_with_limit(
            ctx,
            session,
            CopyObjectReq {
              dst_bucket: b,
              dst_key: k,
              copy_source: copy_src,
              max_object_bytes: req.scoped_max_bytes,
            },
          )
        })
        .await
      }
      _ => Err(unsupported_method_err()),
    }
  }
}

fn is_bucket_cfg_get(query: &QueryParams) -> bool {
  query.has("notification")
    || query.has("location")
    || query.has("cors")
    || query.has("tagging")
    || query.has("policy")
    || query.has("policyStatus")
    || query.has("publicAccessBlock")
    || query.has("versioning")
    || query.has("lifecycle")
    || query.has("encryption")
    || query.has("object-lock")
    || query.has("quota")
    || query.has("usage")
}

fn is_bucket_cfg_put(query: &QueryParams) -> bool {
  query.has("notification")
    || query.has("cors")
    || query.has("tagging")
    || query.has("policy")
    || query.has("publicAccessBlock")
    || query.has("versioning")
    || query.has("lifecycle")
    || query.has("encryption")
    || query.has("object-lock")
    || query.has("quota")
}

fn is_bucket_cfg_delete(query: &QueryParams) -> bool {
  query.has("cors")
    || query.has("tagging")
    || query.has("policy")
    || query.has("publicAccessBlock")
    || query.has("lifecycle")
    || query.has("encryption")
    || query.has("quota")
}
