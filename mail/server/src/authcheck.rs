//! Inbound SPF, DKIM and DMARC verification into the `auth_result_mask` bitset.

use core::future::Future;
use std::net::SocketAddr;

/// SPF passed bit.
pub const AUTH_MASK_SPF_PASS: u16 = 1;
/// DKIM verified/parsed bit.
pub const AUTH_MASK_DKIM_PASS: u16 = 2;
/// DMARC passed bit.
pub const AUTH_MASK_DMARC_PASS: u16 = 4;

/// Inbound authentication evaluator hook.
pub trait InboundAuthSpi {
  /// Evaluates one inbound raw message and returns the auth result mask.
  fn verify(
    &self,
    peer: SocketAddr,
    helo: &str,
    sender: &str,
    raw: &[u8],
  ) -> impl Future<Output = u16>;
}

/// Zero-IO local evaluator running `mail_auth_core` state machines without DNS.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LocalAuthVerifier;

impl LocalAuthVerifier {
  #[cfg(feature = "recv")]
  fn verify_sync(peer: SocketAddr, helo: &str, sender: &str, raw: &[u8]) -> u16 {
    use mail_auth_core::{DkimSignature, DmarcPolicy, SpfDnsAnswer, SpfEval, SpfOutcome, SpfStep};

    let mut mask = 0u16;
    let sender_domain = sender
      .rsplit_once('@')
      .map(|(_, domain)| domain)
      .filter(|domain| !domain.is_empty())
      .unwrap_or(helo);
    let mut spf = SpfEval::new(peer.ip(), sender_domain)
      .with_helo(helo)
      .with_sender(sender);
    let spf_outcome = loop {
      match spf.step() {
        SpfStep::NeedDns { .. } => spf.feed_dns(SpfDnsAnswer::NotFound),
        SpfStep::Done(outcome) => break outcome,
      }
    };
    if spf_outcome == SpfOutcome::Pass {
      mask |= AUTH_MASK_SPF_PASS;
    }

    let header_text = raw
      .windows(4)
      .position(|window| window == b"\r\n\r\n")
      .map_or(raw, |idx| &raw[..idx]);
    let header_text = String::from_utf8_lossy(header_text);
    let mut dkim_domain = None;
    let mut current_name = String::new();
    let mut current_value = String::new();
    let mut header_li: Vec<(String, String)> = Vec::new();
    for line in header_text.lines() {
      if line.starts_with(' ') || line.starts_with('\t') {
        if !current_name.is_empty() {
          current_value.push_str(line);
        }
        continue;
      }
      if !current_name.is_empty() {
        header_li.push((current_name.clone(), current_value.clone()));
        current_name.clear();
        current_value.clear();
      }
      if let Some((name, value)) = line.split_once(':') {
        current_name = name.trim().to_ascii_lowercase();
        current_value = format!("{}:{}", name.trim(), value);
      }
    }
    if !current_name.is_empty() {
      header_li.push((current_name, current_value));
    }
    for (name, value) in &header_li {
      if name == "dkim-signature"
        && let Ok(sig) = DkimSignature::parse(value)
      {
        mask |= AUTH_MASK_DKIM_PASS;
        dkim_domain = Some(sig.domain.to_owned());
        break;
      }
    }

    let header_from = header_li
      .iter()
      .find(|(name, _)| name == "from")
      .and_then(|(_, value)| value.split_once(':').map(|(_, addr)| addr.trim()))
      .and_then(|addr| {
        let addr = addr
          .rsplit_once('<')
          .map_or(addr, |(_, inner)| inner)
          .trim_end_matches('>')
          .trim();
        addr
          .rsplit_once('@')
          .map(|(_, domain)| domain.trim().to_owned())
      });
    if let Some(from_domain) = header_from
      && let Ok(policy) = DmarcPolicy::parse("v=DMARC1; p=none")
    {
      let dkim_li: Vec<&str> = dkim_domain.iter().map(String::as_str).collect();
      let spf_domain = (spf_outcome == SpfOutcome::Pass).then_some(sender_domain);
      let result = policy.evaluate_default(&from_domain, &dkim_li, spf_domain, false);
      if result.pass {
        mask |= AUTH_MASK_DMARC_PASS;
      }
    }
    mask
  }

  #[cfg(not(feature = "recv"))]
  fn verify_sync(_peer: SocketAddr, _helo: &str, _sender: &str, _raw: &[u8]) -> u16 {
    0
  }
}

impl InboundAuthSpi for LocalAuthVerifier {
  async fn verify(&self, peer: SocketAddr, helo: &str, sender: &str, raw: &[u8]) -> u16 {
    Self::verify_sync(peer, helo, sender, raw)
  }
}
