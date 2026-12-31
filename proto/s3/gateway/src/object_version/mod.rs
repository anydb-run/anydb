//! Shared object header extraction, conditional checks, SSE-C, Object Lock, and versioning helpers.

mod write;

use std::cell::Cell;

use anydb_base::crypto::random_fill;
use hio::srv::Ctx;
pub(crate) use write::*;

use crate::{
  bucket_cfg::{BucketEncryptionConfig, ObjectLockConfig},
  checksum::{SseCustomerKey, parse_http_or_iso_secs, parse_sse_c_headers},
  error::{S3ErrCode, S3Error, S3Result},
  meta::{ObjectExtraMeta, RETENTION_COMPLIANCE, RETENTION_GOVERNANCE, RETENTION_NONE, SseAlg},
  xml_config::parse_tagging_header,
};

const MAX_USER_META_BYTES: usize = 2048;
const INSTANCE_COUNTER_BITS: u32 = 28;
const INSTANCE_COUNTER_MASK: u64 = (1_u64 << INSTANCE_COUNTER_BITS) - 1;
const INSTANCE_EPOCH_MASK: u64 = (1_u64 << (64 - INSTANCE_COUNTER_BITS)) - 1;
const INSTANCE_RNG_ERR: &str = "CSPRNG unavailable for version instance id";
thread_local! {
  static WRITE_INSTANCE_STATE: Cell<u64> = const { Cell::new(0) };
}

pub(super) fn internal(msg: &'static str) -> S3Error {
  S3Error::new(S3ErrCode::InternalError, msg)
}

fn invalid(msg: &'static str) -> S3Error {
  S3Error::new(S3ErrCode::InvalidArgument, msg)
}

pub(super) fn denied(msg: &'static str) -> S3Error {
  S3Error::new(S3ErrCode::AccessDenied, msg)
}

fn roll_instance_epoch(prev_bits: u64) -> S3Result<u64> {
  let mut buf = [0u8; 8];
  random_fill(&mut buf).map_err(|_| internal(INSTANCE_RNG_ERR))?;
  let epoch = ((u64::from_be_bytes(buf) >> INSTANCE_COUNTER_BITS) & INSTANCE_EPOCH_MASK).max(1);
  let bits = epoch << INSTANCE_COUNTER_BITS;
  if prev_bits == 0 || bits != prev_bits {
    return Ok(bits);
  }
  Ok((epoch.wrapping_add(1) & INSTANCE_EPOCH_MASK).max(1) << INSTANCE_COUNTER_BITS)
}

pub(crate) fn next_write_instance_seq() -> S3Result<u64> {
  WRITE_INSTANCE_STATE.with(|state| {
    let cur = state.get();
    let next = if cur == 0 || (cur & INSTANCE_COUNTER_MASK) == INSTANCE_COUNTER_MASK {
      roll_instance_epoch(cur & !INSTANCE_COUNTER_MASK)?.saturating_add(1)
    } else {
      cur.saturating_add(1)
    };
    state.set(next);
    Ok(next)
  })
}

pub(crate) fn next_version_coords(
  now: u64,
  prev_hlc: u64,
  prev_logical: u32,
) -> S3Result<(u64, u32, u64)> {
  let (hlc_ms, hlc_logical) = if now > prev_hlc {
    (now, 0)
  } else if prev_logical < u32::MAX {
    (prev_hlc, prev_logical + 1)
  } else {
    (prev_hlc.saturating_add(1), 0)
  };
  let seq = next_write_instance_seq()?;
  Ok((hlc_ms, hlc_logical, seq))
}

pub(crate) struct ExtractedHeaders {
  pub content_type: String,
  pub user_meta: Vec<(String, String)>,
  pub cache_control: String,
  pub content_disposition: String,
  pub content_encoding: String,
  pub content_language: String,
  pub expires: String,
  pub tags: Vec<(String, String)>,
  pub sse_alg: SseAlg,
  pub sse_kms_key_id: String,
  pub sse_c: Option<SseCustomerKey>,
  pub retention_mode: u8,
  pub retain_until_ms: u64,
  pub legal_hold: bool,
}

pub(crate) trait AttrSource {
  fn attr(&self, lower_name: &str) -> Option<&str>;
  fn collect_user_meta(&self, out: &mut Vec<(String, String)>) -> S3Result<()>;
}

pub(crate) fn push_user_meta(
  out: &mut Vec<(String, String)>,
  meta_bytes: &mut usize,
  suffix: &str,
  val: &str,
) -> S3Result<()> {
  if suffix.is_empty() {
    return Ok(());
  }
  *meta_bytes = meta_bytes.saturating_add(suffix.len() + val.len());
  if *meta_bytes > MAX_USER_META_BYTES {
    return Err(S3Error::new(
      S3ErrCode::MetadataTooLarge,
      "user metadata exceeds 2 KiB limit",
    ));
  }
  out.push((suffix.to_owned(), val.to_owned()));
  Ok(())
}

struct CtxAttrSource<'a, G>(&'a Ctx<G>);

impl<G> AttrSource for CtxAttrSource<'_, G> {
  fn attr(&self, lower_name: &str) -> Option<&str> {
    self.0.header(lower_name)
  }

  fn collect_user_meta(&self, out: &mut Vec<(String, String)>) -> S3Result<()> {
    let mut meta_bytes = 0usize;
    for (name, val) in self.0.head().field_li() {
      let lower = name.to_ascii_lowercase();
      if let Some(suffix) = lower.strip_prefix("x-amz-meta-") {
        push_user_meta(out, &mut meta_bytes, suffix, val)?;
      }
    }
    Ok(())
  }
}

pub(crate) struct ObjectAttrCfg<'a> {
  pub content_type_fallback: Option<&'a str>,
  pub filter_aws_chunked: bool,
  pub sse_c: Option<SseCustomerKey>,
  pub lock_cfg: Option<&'a ObjectLockConfig>,
  pub enc_cfg: Option<&'a BucketEncryptionConfig>,
  pub now: u64,
}

pub(crate) fn extract_object_attrs<A: AttrSource>(
  src: &A,
  cfg: ObjectAttrCfg<'_>,
) -> S3Result<ExtractedHeaders> {
  let ObjectAttrCfg {
    content_type_fallback,
    filter_aws_chunked,
    sse_c,
    lock_cfg,
    enc_cfg,
    now,
  } = cfg;
  let content_type = src
    .attr("content-type")
    .or(content_type_fallback)
    .filter(|s| !s.is_empty())
    .unwrap_or("application/octet-stream")
    .to_owned();
  let mut user_meta = Vec::new();
  src.collect_user_meta(&mut user_meta)?;
  let cache_control = src.attr("cache-control").unwrap_or("").to_owned();
  let content_disposition = src.attr("content-disposition").unwrap_or("").to_owned();
  let content_encoding = src
    .attr("content-encoding")
    .filter(|v| !filter_aws_chunked || !v.eq_ignore_ascii_case("aws-chunked"))
    .unwrap_or("")
    .to_owned();
  let content_language = src.attr("content-language").unwrap_or("").to_owned();
  let expires = src.attr("expires").unwrap_or("").to_owned();
  let tags = match src.attr("x-amz-tagging") {
    Some(raw) => parse_tagging_header(raw)?,
    None => Vec::new(),
  };

  let req_sse = src.attr("x-amz-server-side-encryption");
  let req_kms_key = src.attr("x-amz-server-side-encryption-aws-kms-key-id");
  if sse_c.is_some() && (req_sse.is_some() || req_kms_key.is_some()) {
    return Err(invalid("conflicting SSE-C and SSE-S3/SSE-KMS headers"));
  }
  let (sse_alg, sse_kms_key_id) = if sse_c.is_some() {
    (SseAlg::None, String::new())
  } else if let Some(alg_raw) = req_sse {
    let Some(alg) = SseAlg::parse(alg_raw).filter(|a| !a.is_none()) else {
      return Err(invalid("unsupported x-amz-server-side-encryption"));
    };
    if alg == SseAlg::Aes256 && req_kms_key.is_some() {
      return Err(invalid("KMS key id is invalid with AES256"));
    }
    (alg, req_kms_key.unwrap_or("").to_owned())
  } else if req_kms_key.is_some() {
    return Err(invalid(
      "KMS key id requires x-amz-server-side-encryption: aws:kms",
    ));
  } else if let Some(def) = enc_cfg {
    (def.alg(), def.kms_key_id.clone())
  } else {
    (SseAlg::None, String::new())
  };

  let hdr_mode = src.attr("x-amz-object-lock-mode");
  let hdr_until = src.attr("x-amz-object-lock-retain-until-date");
  let hdr_lh = src.attr("x-amz-object-lock-legal-hold");
  let lock_enabled = lock_cfg.is_some_and(|c| c.enabled);
  if (hdr_mode.is_some() || hdr_until.is_some() || hdr_lh.is_some()) && !lock_enabled {
    return Err(S3Error::new(
      S3ErrCode::InvalidRequest,
      "Bucket is missing Object Lock configuration",
    ));
  }
  let (retention_mode, retain_until_ms) = match (hdr_mode, hdr_until) {
    (Some(m), Some(dt)) => {
      let mode = match m {
        "GOVERNANCE" => RETENTION_GOVERNANCE,
        "COMPLIANCE" => RETENTION_COMPLIANCE,
        _ => return Err(invalid("invalid x-amz-object-lock-mode")),
      };
      let secs = parse_http_or_iso_secs(dt)
        .filter(|&s| s > 0)
        .ok_or_else(|| invalid("invalid x-amz-object-lock-retain-until-date"))?;
      let ms = (secs as u64) * 1_000;
      if ms <= now {
        return Err(invalid("retain-until date must be in the future"));
      }
      (mode, ms)
    }
    (None, None) => {
      if let Some(cfg) = lock_cfg.filter(|c| c.enabled && c.default_mode != RETENTION_NONE) {
        let days = cfg
          .default_days
          .map(u64::from)
          .or_else(|| cfg.default_years.map(|y| u64::from(y) * 365))
          .unwrap_or(0);
        (
          cfg.default_mode,
          now.saturating_add(days.saturating_mul(86_400_000)),
        )
      } else {
        (RETENTION_NONE, 0)
      }
    }
    _ => {
      return Err(S3Error::new(
        S3ErrCode::InvalidArgument,
        "x-amz-object-lock-mode and x-amz-object-lock-retain-until-date must both be provided",
      ));
    }
  };
  let legal_hold = match hdr_lh {
    Some("ON") => true,
    Some("OFF") | None => false,
    _ => {
      return Err(invalid("x-amz-object-lock-legal-hold must be ON or OFF"));
    }
  };

  Ok(ExtractedHeaders {
    content_type,
    user_meta,
    cache_control,
    content_disposition,
    content_encoding,
    content_language,
    expires,
    tags,
    sse_alg,
    sse_kms_key_id,
    sse_c,
    retention_mode,
    retain_until_ms,
    legal_hold,
  })
}

pub(crate) fn extract_put_headers<G>(
  ctx: &Ctx<G>,
  lock_cfg: Option<&ObjectLockConfig>,
  enc_cfg: Option<&BucketEncryptionConfig>,
  now: u64,
) -> S3Result<ExtractedHeaders> {
  let sse_c = parse_sse_c_headers(ctx, false)?;
  extract_object_attrs(
    &CtxAttrSource(ctx),
    ObjectAttrCfg {
      content_type_fallback: None,
      filter_aws_chunked: true,
      sse_c,
      lock_cfg,
      enc_cfg,
      now,
    },
  )
}

pub(crate) fn enforce_delete_lock(
  bypass_governance: bool,
  extra: Option<&ObjectExtraMeta>,
  now: u64,
) -> S3Result<()> {
  let Some(ex) = extra else {
    return Ok(());
  };
  if ex.legal_hold() {
    return Err(denied("object is protected by Legal Hold"));
  }
  if ex.retention_mode() == RETENTION_COMPLIANCE && ex.retain_until_ms() > now {
    return Err(denied("object is protected by COMPLIANCE retention"));
  }
  if ex.retention_mode() == RETENTION_GOVERNANCE && ex.retain_until_ms() > now && !bypass_governance
  {
    return Err(denied("object is protected by GOVERNANCE retention"));
  }
  Ok(())
}
