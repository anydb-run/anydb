//! Single-pass ASCII word-boundary keyword scanner for SMTP bounce diagnostics.

pub(crate) const HIT_RDNS: u16 = 1 << 0;
pub(crate) const HIT_TOO_MANY_RCPT: u16 = 1 << 1;
pub(crate) const HIT_IP_REP: u16 = 1 << 2;
pub(crate) const HIT_RATE_LIMIT: u16 = 1 << 3;
pub(crate) const HIT_INVALID_RCPT: u16 = 1 << 4;
pub(crate) const HIT_MAILBOX_UNAVAILABLE: u16 = 1 << 5;
pub(crate) const HIT_MAILBOX_FULL: u16 = 1 << 6;
pub(crate) const HIT_QUOTA: u16 = 1 << 7;
pub(crate) const HIT_TLS: u16 = 1 << 8;
pub(crate) const HIT_DNS: u16 = 1 << 9;
pub(crate) const HIT_SPAM: u16 = 1 << 10;

#[derive(Clone, Copy)]
enum Boundary {
  Word,
  Prefix,
}

struct Pattern {
  text: &'static [u8],
  boundary: Boundary,
  bit: u16,
}

const fn word(text: &'static [u8], bit: u16) -> Pattern {
  Pattern {
    text,
    boundary: Boundary::Word,
    bit,
  }
}

const fn prefix(text: &'static [u8], bit: u16) -> Pattern {
  Pattern {
    text,
    boundary: Boundary::Prefix,
    bit,
  }
}

const PAT_4: &[Pattern] = &[word(b"4.7.25", HIT_RDNS), word(b"4.7.28", HIT_RATE_LIMIT)];
const PAT_5: &[Pattern] = &[word(b"5.7.25", HIT_RDNS)];
const PAT_A: &[Pattern] = &[word(b"account has been disabled", HIT_INVALID_RCPT)];
const PAT_B: &[Pattern] = &[
  word(b"barracuda", HIT_IP_REP),
  word(b"blocked using", HIT_IP_REP),
  prefix(b"blacklist", HIT_IP_REP),
  prefix(b"blocklist", HIT_IP_REP),
  word(b"bad destination mailbox", HIT_INVALID_RCPT),
];
const PAT_C: &[Pattern] = &[
  word(b"cannot find your hostname", HIT_RDNS),
  word(b"client host rejected: cannot find", HIT_RDNS),
  word(b"client host rejected", HIT_IP_REP),
  prefix(b"certificate", HIT_TLS),
];
const PAT_D: &[Pattern] = &[
  word(b"dnsbl", HIT_IP_REP),
  word(b"does not exist", HIT_INVALID_RCPT),
  word(b"dmarc", HIT_SPAM),
  word(b"dkim", HIT_SPAM),
];
const PAT_E: &[Pattern] = &[word(b"exceeds fixed maximum", HIT_QUOTA)];
const PAT_G: &[Pattern] = &[prefix(b"greylist", HIT_RATE_LIMIT)];
const PAT_H: &[Pattern] = &[
  word(b"helo command rejected", HIT_RDNS),
  word(b"host not found", HIT_DNS),
];
const PAT_I: &[Pattern] = &[
  word(b"ip reputation", HIT_IP_REP),
  word(b"ip rejected", HIT_IP_REP),
];
const PAT_M: &[Pattern] = &[
  word(b"mailbox unavailable", HIT_MAILBOX_UNAVAILABLE),
  word(b"mailbox full", HIT_MAILBOX_FULL),
  word(b"mailbox is full", HIT_MAILBOX_FULL),
  word(b"mailbox over quota", HIT_MAILBOX_FULL),
  word(b"mailbox quota exceeded", HIT_MAILBOX_FULL),
  word(b"message too large", HIT_QUOTA),
  prefix(b"mx record", HIT_DNS),
];
const PAT_N: &[Pattern] = &[
  word(b"network is blocked", HIT_IP_REP),
  word(b"no such user", HIT_INVALID_RCPT),
  word(b"nxdomain", HIT_DNS),
  word(b"no mx", HIT_DNS),
  word(b"name service error", HIT_DNS),
];
const PAT_O: &[Pattern] = &[word(b"over quota", HIT_QUOTA)];
const PAT_P: &[Pattern] = &[
  prefix(b"ptr record", HIT_RDNS),
  word(b"poor reputation", HIT_IP_REP),
  word(b"policy rejection", HIT_SPAM),
];
const PAT_Q: &[Pattern] = &[word(b"quota exceeded", HIT_QUOTA)];
const PAT_R: &[Pattern] = &[
  word(b"reverse dns", HIT_RDNS),
  word(b"rdns", HIT_RDNS),
  word(b"rbl", HIT_IP_REP),
  prefix(b"rate limit", HIT_RATE_LIMIT),
  word(b"recipient address rejected", HIT_INVALID_RCPT),
  word(b"recipient address is suppressed", HIT_INVALID_RCPT),
];
const PAT_S: &[Pattern] = &[
  word(b"spamhaus", HIT_IP_REP),
  prefix(b"size limit", HIT_QUOTA),
  word(b"starttls", HIT_TLS),
  word(b"spam", HIT_SPAM),
  word(b"spf", HIT_SPAM),
];
const PAT_T: &[Pattern] = &[
  word(b"too many recipients", HIT_TOO_MANY_RCPT),
  word(b"too many connections", HIT_RATE_LIMIT),
  word(b"too many messages", HIT_RATE_LIMIT),
  prefix(b"throttl", HIT_RATE_LIMIT),
  word(b"try again later", HIT_RATE_LIMIT),
  word(b"tls required", HIT_TLS),
];
const PAT_U: &[Pattern] = &[
  word(b"unsolicited rate", HIT_RATE_LIMIT),
  word(b"user unknown", HIT_INVALID_RCPT),
  word(b"unknown user", HIT_INVALID_RCPT),
  word(b"unauthenticated", HIT_SPAM),
  word(b"user is over quota", HIT_MAILBOX_FULL),
];

#[inline]
const fn is_word_byte(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte == b'_'
}

#[inline]
fn match_bucket(diag: &[u8], idx: usize, bucket: &[Pattern]) -> u16 {
  let mut hits = 0_u16;
  let rest = &diag[idx..];
  for pat in bucket {
    let len = pat.text.len();
    if rest.len() < len {
      continue;
    }
    if matches!(pat.boundary, Boundary::Word)
      && rest.get(len).is_some_and(|next| is_word_byte(*next))
    {
      continue;
    }
    if pat.text[0].is_ascii_digit()
      && ((idx > 0 && diag[idx - 1] == b'.')
        || (rest.get(len) == Some(&b'.') && rest.get(len + 1).is_some_and(u8::is_ascii_digit)))
    {
      continue;
    }
    if rest[..len].eq_ignore_ascii_case(pat.text) {
      hits |= pat.bit;
    }
  }
  hits
}

/// Scans `diag` in a single pass with ASCII word-boundary enforcement.
#[must_use]
pub(crate) fn scan_keywords(diag: &[u8]) -> u16 {
  let mut hits = 0_u16;
  for (idx, &byte) in diag.iter().enumerate() {
    if idx > 0 && is_word_byte(diag[idx - 1]) {
      continue;
    }
    let bucket = match byte.to_ascii_lowercase() {
      b'4' => PAT_4,
      b'5' => PAT_5,
      b'a' => PAT_A,
      b'b' => PAT_B,
      b'c' => PAT_C,
      b'd' => PAT_D,
      b'e' => PAT_E,
      b'g' => PAT_G,
      b'h' => PAT_H,
      b'i' => PAT_I,
      b'm' => PAT_M,
      b'n' => PAT_N,
      b'o' => PAT_O,
      b'p' => PAT_P,
      b'q' => PAT_Q,
      b'r' => PAT_R,
      b's' => PAT_S,
      b't' => PAT_T,
      b'u' => PAT_U,
      _ => continue,
    };
    hits |= match_bucket(diag, idx, bucket);
  }
  hits
}
