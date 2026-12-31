//! DKIM signer (`send` feature) producing RFC 6376 / RFC 8463 `DKIM-Signature` headers.

use sha2::{Digest, Sha256};

use crate::{
  dkim::{
    DkimCanon, DkimKey,
    canon::{
      append_folded_b64, build_header_buckets, feed_header, fold_before_b, hash_body, split_msg,
    },
  },
  error::{Error, Result},
};

const DEFAULT_HEADER_LI: &[&str] = &[
  "from",
  "to",
  "cc",
  "subject",
  "date",
  "message-id",
  "reply-to",
  "mime-version",
  "content-type",
];

/// RFC 5322 recommended line length limit for folded DKIM headers.
const DKIM_FOLD_COLS: usize = 78;

/// DKIM message signer supporting RSA-2048-SHA256, Ed25519-SHA256, header
/// oversigning, and 78-character line folding.
#[derive(Debug, Clone)]
pub struct DkimSigner {
  key: DkimKey,
  domain: String,
  selector: String,
  header_canon: DkimCanon,
  body_canon: DkimCanon,
  header_li: Vec<String>,
  oversign_li: Vec<String>,
  timestamp: Option<u64>,
  expire: Option<u64>,
  body_limit: Option<usize>,
  fold_78: bool,
}

impl DkimSigner {
  /// Creates a new signer with default `relaxed/relaxed` canonicalization,
  /// `from` header oversigning enabled, and 78-column folding enabled.
  pub fn new(domain: impl Into<String>, selector: impl Into<String>, key: DkimKey) -> Self {
    Self {
      key,
      domain: domain.into(),
      selector: selector.into(),
      header_canon: DkimCanon::Relaxed,
      body_canon: DkimCanon::Relaxed,
      header_li: DEFAULT_HEADER_LI.iter().map(|s| (*s).to_owned()).collect(),
      oversign_li: vec![String::from("from")],
      timestamp: None,
      expire: None,
      body_limit: None,
      fold_78: true,
    }
  }

  /// Sets header and body canonicalization modes.
  pub fn with_canon(mut self, header: DkimCanon, body: DkimCanon) -> Self {
    self.header_canon = header;
    self.body_canon = body;
    self
  }

  /// Overrides the list of header names to sign (lowercased internally).
  pub fn with_header_li(mut self, header_li: impl IntoIterator<Item = impl Into<String>>) -> Self {
    self.header_li = header_li
      .into_iter()
      .map(|s| s.into().to_ascii_lowercase())
      .collect();
    self
  }

  /// Sets optional `t=` signing timestamp (Unix seconds).
  pub fn with_timestamp(mut self, ts: u64) -> Self {
    self.timestamp = Some(ts);
    self
  }

  /// Sets optional `x=` expiration timestamp (Unix seconds).
  pub fn with_expire(mut self, exp: u64) -> Self {
    self.expire = Some(exp);
    self
  }

  /// Sets optional `l=` body byte length limit.
  pub fn with_body_limit(mut self, limit: usize) -> Self {
    self.body_limit = Some(limit);
    self
  }

  /// Returns the signer's DNS TXT value for publishing under `<selector>._domainkey.<domain>`.
  pub fn dkim_txt_value(&self) -> Result<String> {
    self.key.dkim_txt_value()
  }

  /// Signs a raw RFC 5322 message and returns the complete `DKIM-Signature: ...` header line
  /// (without trailing CRLF).
  pub fn sign(&self, raw_msg: &[u8]) -> Result<String> {
    let (msg_header_li, body) = split_msg(raw_msg);
    let mut bucket_map = build_header_buckets(&msg_header_li, false);

    // Consume headers bottom-up per RFC 6376 section 5.4.2.
    let mut selected_name_li: Vec<&str> = Vec::with_capacity(self.header_li.len() + 2);
    let mut selected_line_li: Vec<&[u8]> = Vec::with_capacity(self.header_li.len());
    let mut saw_from = false;

    for name in &self.header_li {
      let key = name.as_bytes();
      if let Some(line_li) = bucket_map.get_mut(key)
        && let Some(line) = line_li.pop()
      {
        if name == "from" {
          saw_from = true;
        }
        selected_name_li.push(name.as_str());
        selected_line_li.push(line);
      }
    }

    if !saw_from {
      return Err(Error::HeaderMissing);
    }

    // Append oversign entries after all existing instances are exhausted so any
    // newly injected duplicate header shifts the hash and fails verification.
    for extra in &self.oversign_li {
      if self.header_li.iter().any(|h| h == extra) {
        selected_name_li.push(extra.as_str());
      }
    }

    let bh = hash_body(body, self.body_canon, self.body_limit);
    let bh_b64 = byte_b64::encode(&bh);
    let h_tag = selected_name_li.join(":");

    let mut header_prefix = format!(
      "DKIM-Signature: v=1; a={}; c={}/{}; d={}; s={}; h={}; bh={}",
      self.key.alg().as_str(),
      self.header_canon.as_str(),
      self.body_canon.as_str(),
      self.domain,
      self.selector,
      h_tag,
      bh_b64,
    );
    if let Some(ts) = self.timestamp {
      header_prefix.push_str(&format!("; t={ts}"));
    }
    if let Some(exp) = self.expire {
      header_prefix.push_str(&format!("; x={exp}"));
    }
    if let Some(l) = self.body_limit {
      header_prefix.push_str(&format!("; l={l}"));
    }
    if self.fold_78 {
      header_prefix = fold_before_b(&header_prefix, DKIM_FOLD_COLS);
    } else {
      header_prefix.push_str("; b=");
    }

    let mut hasher = Sha256::new();
    let mut scratch = Vec::with_capacity(256);
    for line in selected_line_li {
      feed_header(&mut hasher, line, self.header_canon, &mut scratch, true);
    }
    feed_header(
      &mut hasher,
      header_prefix.as_bytes(),
      self.header_canon,
      &mut scratch,
      false,
    );

    let digest: [u8; 32] = hasher.finalize().into();
    let sig_byte_li = self.key.sign_sha256_digest(&digest)?;
    if self.fold_78 {
      append_folded_b64(&mut header_prefix, &sig_byte_li, DKIM_FOLD_COLS);
    } else {
      byte_b64::append(&sig_byte_li, &mut header_prefix);
    }
    Ok(header_prefix)
  }
}
