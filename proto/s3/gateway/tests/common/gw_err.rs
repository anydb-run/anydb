//! Shared S3 HTTP error XML assertion helper for S3 gateway tests.

use crate::common::{HttpResp, xml_tag};

pub fn assert_s3_err(resp: &HttpResp, status: u16, code: &str, ctx: &str) {
  assert_eq!(
    resp.status,
    status,
    "{ctx}: expected {status} {code}, got {} body={}",
    resp.status,
    resp.body_str()
  );
  assert_eq!(
    xml_tag(resp.body_str(), "Code").as_deref(),
    Some(code),
    "{ctx}: unexpected error XML {}",
    resp.body_str()
  );
}
