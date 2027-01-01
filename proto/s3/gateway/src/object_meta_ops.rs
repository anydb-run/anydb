//! Object-level metadata subresources (`?tagging`, `?retention`, `?legal-hold`, `?attributes`).

use anydb_obj_s3::{ObjectCurrentRecord, key::object_current_key};
use anydb_spi_kv::{CdcSource, KvStore, KvTxn};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_tenant::{AuthSession, CapMask};
use anydb_tenant::ResourceRecord;
use hio::srv::{Ctx, Response, StatusCode};

use crate::{
  auth::{CAP_S3_READ, CAP_S3_WRITE, QueryParams, now_ms},
  bucket_cfg::{CFG_OBJECT_LOCK, ObjectLockConfig},
  checksum::verify_content_md5,
  epoch_alloc::{begin_locked_txn, jitter_backoff_sleep, should_retry_after_rollback},
  error::{S3ErrCode, S3Error, S3Result, is_retryable_kv_err},
  meta::{
    ObjectActionsReq, ObjectExtraMeta, ObjectVersionMeta, RETENTION_COMPLIANCE,
    RETENTION_GOVERNANCE, RETENTION_NONE, S3Store, StoredVersionId, bucket_lifecycle_lock_key,
    extra_meta_key, format_etag_bytes, push_unique_fence, version_meta_key,
  },
  object::validate_object_key,
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
  xml::format_http_date_ms,
  xml_config::{
    parse_legal_hold_xml, parse_retention_xml, parse_tagging_xml, render_legal_hold_xml,
    render_retention_xml, render_tagging_xml,
  },
  xml_version::render_object_attributes,
};

/// Target coordinates and request body for `PutObjectTagging` / `PutObjectRetention`.
pub struct ObjectMetaWriteReq<'a> {
  pub bucket: &'a str,
  pub key: &'a str,
  pub query: &'a QueryParams,
  pub body: &'a [u8],
}

struct TargetVersion {
  cur: ObjectCurrentRecord,
  extra: ObjectExtraMeta,
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  async fn resolve_target_version(
    &self,
    bucket_id: u64,
    key: &str,
    version_id: Option<&str>,
  ) -> S3Result<TargetVersion> {
    match self
      .load_object_by_version(bucket_id, key, version_id)
      .await?
    {
      Some((cur, ex_opt, is_dm)) => {
        if is_dm {
          return Err(S3Error::new(
            S3ErrCode::MethodNotAllowed,
            "method not allowed against delete marker",
          ));
        }
        let extra = ex_opt.unwrap_or_default();
        Ok(TargetVersion { cur, extra })
      }
      None => {
        if self
          .latest_is_delete_marker(bucket_id, key)
          .await?
          .is_some()
        {
          return Err(S3Error::new(
            S3ErrCode::MethodNotAllowed,
            "latest version is a delete marker",
          ));
        }
        Err(S3Error::new(S3ErrCode::NoSuchKey, "object does not exist"))
      }
    }
  }

  async fn mutate_object_extra_in_txn<F>(
    &self,
    session: &AuthSession,
    res: &ResourceRecord,
    key: &str,
    version_id: Option<&str>,
    mut f: F,
  ) -> S3Result<(ObjectExtraMeta, Option<String>)>
  where
    F: FnMut(&mut ObjectExtraMeta) -> S3Result<()>,
  {
    const MAX_CONFLICT_RETRIES: usize = 16;
    let bucket_id = res.resource_id;
    let kv = self.plane.store();
    let lock_key = bucket_lifecycle_lock_key(bucket_id);
    let cur_key = object_current_key(bucket_id, key);
    let ex_key = extra_meta_key(bucket_id, key);

    for attempt in 0..MAX_CONFLICT_RETRIES {
      let mut txn = match begin_locked_txn(kv, &[lock_key.as_slice()], &[]).await {
        Ok(t) => t,
        Err(err) if err.is_retryable() && attempt + 1 < MAX_CONFLICT_RETRIES => {
          jitter_backoff_sleep(attempt).await;
          continue;
        }
        Err(err) => return Err(err),
      };
      if let Err(err) = self.check_locked_bucket(session, res).await {
        should_retry_after_rollback(txn, err, attempt, MAX_CONFLICT_RETRIES).await?;
        continue;
      }
      let mut fence_li = Vec::new();
      let step_res: S3Result<(ObjectExtraMeta, Option<String>)> = async {
        let cur_opt = match txn.get(&cur_key, None).await? {
          Some(raw) => Some(
            icode::decode::<ObjectCurrentRecord>(&raw)
              .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectCurrentRecord"))?,
          ),
          None => None,
        };
        let mut cur_inline_ex: Option<ObjectExtraMeta> = None;
        let mut cur_legacy_ex: Option<ObjectExtraMeta> = None;
        let stored_vid = match version_id {
          Some(vid) => vid.to_owned(),
          None => {
            let Some(cur) = cur_opt.as_ref() else {
              if Self::latest_is_delete_marker_in_txn(&txn, bucket_id, key)
                .await?
                .is_some()
              {
                return Err(S3Error::new(
                  S3ErrCode::MethodNotAllowed,
                  "latest version is a delete marker",
                ));
              }
              return Err(S3Error::new(S3ErrCode::NoSuchKey, "object does not exist"));
            };
            if (cur.flags & ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA) != 0 {
              let ex: ObjectExtraMeta = icode::decode(&cur.http_meta_raw)
                .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectExtraMeta"))?;
              let vid = ex
                .stored_version(cur.updated_ms, cur.version_seq)
                .storage_key_id();
              cur_inline_ex = Some(ex);
              vid
            } else {
              match txn.get(&ex_key, None).await? {
                Some(raw) => {
                  let ex: ObjectExtraMeta = icode::decode(&raw).map_err(|_| {
                    S3Error::new(S3ErrCode::InternalError, "corrupt ObjectExtraMeta")
                  })?;
                  let vid = ex
                    .stored_version(cur.updated_ms, cur.version_seq)
                    .storage_key_id();
                  cur_legacy_ex = Some(ex);
                  vid
                }
                None => String::from("null"),
              }
            }
          }
        };

        let vm_key = version_meta_key(bucket_id, key, &stored_vid);
        if let Some(raw_vm) = txn.get(&vm_key, None).await? {
          let mut vm: ObjectVersionMeta = icode::decode(&raw_vm)
            .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectVersionMeta"))?;
          if let Some(vid) = version_id
            && vm.stored_version().format_http().as_deref() != Some(vid)
          {
            return Err(S3Error::new(
              S3ErrCode::AccessDenied,
              "ObjectVersionMeta version identity mismatch",
            ));
          }
          if vm.is_delete_marker() {
            return Err(S3Error::new(
              S3ErrCode::MethodNotAllowed,
              "method not allowed against delete marker",
            ));
          }

          let mut extra = vm.take_hydrated_extra();
          f(&mut extra)?;
          vm.set_stripped_extra(extra.clone());

          push_unique_fence(kv, &mut fence_li, &vm_key)?;
          txn.put(vm_key, icode::encode(&vm))?;
          if let Some(mut cur) = cur_opt
            && cur.version_seq == vm.seq
            && cur.updated_ms == vm.hlc_ms
          {
            let had_inline = (cur.flags & ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA) != 0;
            cur.flags |= ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA;
            cur.http_meta_raw = icode::encode(&extra);
            push_unique_fence(kv, &mut fence_li, &cur_key)?;
            txn.put(cur_key.clone(), icode::encode(&cur))?;
            if !had_inline && txn.get(&ex_key, None).await?.is_some() {
              push_unique_fence(kv, &mut fence_li, &ex_key)?;
              txn.delete(ex_key.clone())?;
            }
          }
          Ok((extra, vm.stored_version().format_http()))
        } else if let Some(mut cur) = cur_opt
          && (version_id.is_none() || version_id == Some("null"))
        {
          let had_inline = (cur.flags & ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA) != 0;
          let mut extra = if let Some(ex) = cur_inline_ex {
            ex
          } else if let Some(ex) = cur_legacy_ex {
            ex
          } else if had_inline {
            icode::decode(&cur.http_meta_raw)
              .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectExtraMeta"))?
          } else if let Some(raw) = txn.get(&ex_key, None).await? {
            icode::decode(&raw)
              .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectExtraMeta"))?
          } else {
            ObjectExtraMeta::default()
          };
          if extra.stored_version(cur.updated_ms, cur.version_seq) != StoredVersionId::Unversioned {
            return Err(S3Error::new(
              S3ErrCode::NoSuchVersion,
              "specified versionId does not exist",
            ));
          }
          f(&mut extra)?;
          cur.flags |= ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA;
          cur.http_meta_raw = icode::encode(&extra);
          push_unique_fence(kv, &mut fence_li, &cur_key)?;
          txn.put(cur_key.clone(), icode::encode(&cur))?;
          if !had_inline && txn.get(&ex_key, None).await?.is_some() {
            push_unique_fence(kv, &mut fence_li, &ex_key)?;
            txn.delete(ex_key.clone())?;
          }
          let out_vid = version_id.map(|_| String::from("null"));
          Ok((extra, out_vid))
        } else {
          Err(if version_id.is_some() {
            S3Error::new(
              S3ErrCode::NoSuchVersion,
              "specified versionId does not exist",
            )
          } else {
            S3Error::new(S3ErrCode::NoSuchKey, "object does not exist")
          })
        }
      }
      .await;

      let out_extra = match step_res {
        Ok(v) => v,
        Err(err) => {
          should_retry_after_rollback(txn, err, attempt, MAX_CONFLICT_RETRIES).await?;
          continue;
        }
      };

      match txn.commit(&fence_li, None).await {
        Ok(_) => return Ok(out_extra),
        Err(err) if is_retryable_kv_err(&err) && attempt + 1 < MAX_CONFLICT_RETRIES => {
          jitter_backoff_sleep(attempt).await;
          continue;
        }
        Err(err) => return Err(err.into()),
      }
    }
    Err(S3Error::new(
      S3ErrCode::ServiceUnavailable,
      "concurrent object metadata update conflict",
    ))
  }

  async fn ensure_object_lock_enabled(&self, bucket_id: u64) -> S3Result<()> {
    let cfg = self
      .load_bucket_cfg::<ObjectLockConfig>(bucket_id, CFG_OBJECT_LOCK)
      .await?;
    if !cfg.is_some_and(|c| c.enabled) {
      return Err(S3Error::new(
        S3ErrCode::InvalidRequest,
        "bucket is missing an Object Lock configuration",
      ));
    }
    Ok(())
  }

  /// `GET /{bucket}/{key}?tagging[&versionId=...]`.
  pub async fn get_object_tagging(
    &self,
    session: &AuthSession,
    bucket: &str,
    key: &str,
    query: &QueryParams,
  ) -> S3Result<Response> {
    validate_object_key(key)?;
    let version_id = query.get("versionId");
    let action = if version_id.is_some() {
      "s3:GetObjectVersionTagging"
    } else {
      "s3:GetObjectTagging"
    };
    let res = self
      .authorize_object(session, bucket, key, action, CapMask::from_raw(CAP_S3_READ))
      .await?;
    let target = self
      .resolve_target_version(res.resource_id, key, version_id)
      .await?;
    let xml = render_tagging_xml(target.extra.tags());
    let mut resp = Response::new(StatusCode::OK)
      .header("content-type", "application/xml")
      .body(xml.into_bytes());
    if let Some(vid) = target
      .extra
      .stored_version(target.cur.updated_ms, target.cur.version_seq)
      .format_http()
    {
      resp = resp.header("x-amz-version-id", vid);
    }
    Ok(resp)
  }

  /// `PUT /{bucket}/{key}?tagging[&versionId=...]`.
  pub async fn put_object_tagging<G>(
    &self,
    ctx: &Ctx<G>,
    session: &AuthSession,
    req: ObjectMetaWriteReq<'_>,
  ) -> S3Result<Response> {
    let ObjectMetaWriteReq {
      bucket,
      key,
      query,
      body,
    } = req;
    validate_object_key(key)?;
    verify_content_md5(ctx.header("content-md5"), body)?;
    let version_id = query.get("versionId");
    let action = if version_id.is_some() {
      "s3:PutObjectVersionTagging"
    } else {
      "s3:PutObjectTagging"
    };
    let res = self
      .authorize_object(
        session,
        bucket,
        key,
        action,
        CapMask::from_raw(CAP_S3_WRITE),
      )
      .await?;
    let tags = parse_tagging_xml(body)?;
    let (_updated, ver_opt) = self
      .mutate_object_extra_in_txn(session, &res, key, version_id, |extra| {
        extra.set_tags(tags.clone());
        Ok(())
      })
      .await?;
    let mut resp = Response::new(StatusCode::OK);
    if let Some(vid) = ver_opt {
      resp = resp.header("x-amz-version-id", vid);
    }
    Ok(resp)
  }

  /// `DELETE /{bucket}/{key}?tagging[&versionId=...]`.
  pub async fn delete_object_tagging(
    &self,
    session: &AuthSession,
    bucket: &str,
    key: &str,
    query: &QueryParams,
  ) -> S3Result<Response> {
    validate_object_key(key)?;
    let version_id = query.get("versionId");
    let action = if version_id.is_some() {
      "s3:DeleteObjectVersionTagging"
    } else {
      "s3:DeleteObjectTagging"
    };
    let res = self
      .authorize_object(
        session,
        bucket,
        key,
        action,
        CapMask::from_raw(CAP_S3_WRITE),
      )
      .await?;
    let (_updated, ver_opt) = self
      .mutate_object_extra_in_txn(session, &res, key, version_id, |extra| {
        extra.set_tags(Vec::new());
        Ok(())
      })
      .await?;
    let mut resp = Response::new(StatusCode::NO_CONTENT);
    if let Some(vid) = ver_opt {
      resp = resp.header("x-amz-version-id", vid);
    }
    Ok(resp)
  }

  /// `GET /{bucket}/{key}?retention[&versionId=...]`.
  pub async fn get_object_retention(
    &self,
    session: &AuthSession,
    bucket: &str,
    key: &str,
    query: &QueryParams,
  ) -> S3Result<Response> {
    validate_object_key(key)?;
    let res = self
      .authorize_object(
        session,
        bucket,
        key,
        "s3:GetObjectRetention",
        CapMask::from_raw(CAP_S3_READ),
      )
      .await?;
    self.ensure_object_lock_enabled(res.resource_id).await?;
    let target = self
      .resolve_target_version(res.resource_id, key, query.get("versionId"))
      .await?;
    if target.extra.retention_mode() == RETENTION_NONE {
      return Err(S3Error::new(
        S3ErrCode::ObjectLockConfigurationNotFoundError,
        "object does not have a retention configuration",
      ));
    }
    let xml = render_retention_xml(
      target.extra.retention_mode(),
      target.extra.retain_until_ms(),
    );
    Ok(
      Response::new(StatusCode::OK)
        .header("content-type", "application/xml")
        .body(xml.into_bytes()),
    )
  }

  /// `PUT /{bucket}/{key}?retention[&versionId=...]`.
  pub async fn put_object_retention<G>(
    &self,
    ctx: &Ctx<G>,
    session: &AuthSession,
    req: ObjectMetaWriteReq<'_>,
  ) -> S3Result<Response> {
    let ObjectMetaWriteReq {
      bucket,
      key,
      query,
      body,
    } = req;
    validate_object_key(key)?;
    let bypass = ctx
      .header("x-amz-bypass-governance-retention")
      .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let res = self
      .authorize_object_actions(
        session,
        ObjectActionsReq {
          bucket,
          key,
          action: "s3:PutObjectRetention",
          extra_action: bypass.then_some("s3:BypassGovernanceRetention"),
          cap: CapMask::from_raw(CAP_S3_WRITE),
        },
      )
      .await?;
    self.ensure_object_lock_enabled(res.resource_id).await?;
    let (new_mode, new_until) = parse_retention_xml(body)?;
    let now = now_ms();
    if new_until <= now {
      return Err(S3Error::new(
        S3ErrCode::InvalidArgument,
        "RetainUntilDate must be in the future",
      ));
    }
    self
      .mutate_object_extra_in_txn(session, &res, key, query.get("versionId"), |extra| {
        let ex_mode = extra.retention_mode();
        let ex_until = extra.retain_until_ms();
        if ex_until > now {
          if ex_mode == RETENTION_COMPLIANCE
            && (new_mode != RETENTION_COMPLIANCE || new_until < ex_until)
          {
            return Err(S3Error::new(
              S3ErrCode::AccessDenied,
              "cannot reduce COMPLIANCE retention period",
            ));
          }
          if ex_mode == RETENTION_GOVERNANCE
            && !bypass
            && (new_mode != ex_mode || new_until < ex_until)
          {
            return Err(S3Error::new(
              S3ErrCode::AccessDenied,
              "x-amz-bypass-governance-retention required to shorten GOVERNANCE retention",
            ));
          }
        }
        extra.set_retention(new_mode, new_until);
        Ok(())
      })
      .await?;
    Ok(Response::new(StatusCode::OK))
  }

  /// `GET /{bucket}/{key}?legal-hold[&versionId=...]`.
  pub async fn get_object_legal_hold(
    &self,
    session: &AuthSession,
    bucket: &str,
    key: &str,
    query: &QueryParams,
  ) -> S3Result<Response> {
    validate_object_key(key)?;
    let res = self
      .authorize_object(
        session,
        bucket,
        key,
        "s3:GetObjectLegalHold",
        CapMask::from_raw(CAP_S3_READ),
      )
      .await?;
    self.ensure_object_lock_enabled(res.resource_id).await?;
    let target = self
      .resolve_target_version(res.resource_id, key, query.get("versionId"))
      .await?;
    let xml = render_legal_hold_xml(target.extra.legal_hold());
    Ok(
      Response::new(StatusCode::OK)
        .header("content-type", "application/xml")
        .body(xml.into_bytes()),
    )
  }

  /// `PUT /{bucket}/{key}?legal-hold[&versionId=...]`.
  pub async fn put_object_legal_hold(
    &self,
    session: &AuthSession,
    bucket: &str,
    key: &str,
    query: &QueryParams,
    body: &[u8],
  ) -> S3Result<Response> {
    validate_object_key(key)?;
    let res = self
      .authorize_object(
        session,
        bucket,
        key,
        "s3:PutObjectLegalHold",
        CapMask::from_raw(CAP_S3_WRITE),
      )
      .await?;
    self.ensure_object_lock_enabled(res.resource_id).await?;
    let hold = parse_legal_hold_xml(body)?;
    self
      .mutate_object_extra_in_txn(session, &res, key, query.get("versionId"), |extra| {
        extra.set_legal_hold(hold);
        Ok(())
      })
      .await?;
    Ok(Response::new(StatusCode::OK))
  }

  /// `GET /{bucket}/{key}?attributes[&versionId=...]`.
  pub async fn get_object_attributes(
    &self,
    session: &AuthSession,
    bucket: &str,
    key: &str,
    query: &QueryParams,
  ) -> S3Result<Response> {
    validate_object_key(key)?;
    let version_id = query.get("versionId");
    let action = if version_id.is_some() {
      "s3:GetObjectVersionAttributes"
    } else {
      "s3:GetObjectAttributes"
    };
    let res = self
      .authorize_object(session, bucket, key, action, CapMask::from_raw(CAP_S3_READ))
      .await?;
    let target = self
      .resolve_target_version(res.resource_id, key, version_id)
      .await?;
    let parts_cnt = target.cur.multipart_parts;
    let etag_str = format_etag_bytes(&target.cur.etag, parts_cnt);
    let checksum_storage = target
      .extra
      .checksum
      .as_ref()
      .map(|c| (c.xml_tag(), c.to_base64()));
    let checksum_pair = checksum_storage
      .as_ref()
      .map(|(tag, b64)| (*tag, b64.as_str()));
    let xml = render_object_attributes(&etag_str, target.cur.size_byte, checksum_pair, parts_cnt);
    let mut resp = Response::new(StatusCode::OK)
      .header("content-type", "application/xml")
      .header("last-modified", format_http_date_ms(target.cur.updated_ms))
      .body(xml.into_bytes());
    if let Some(vid) = target
      .extra
      .stored_version(target.cur.updated_ms, target.cur.version_seq)
      .format_http()
    {
      resp = resp.header("x-amz-version-id", vid);
    }
    Ok(resp)
  }
}
