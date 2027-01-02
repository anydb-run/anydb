//! Zero-regex RFC 7208 SPF record parser, CIDR matcher, and macro expander.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use mapped_cidr::CidrNet;

use crate::{
  ascii::strip_prefix_ascii_ci,
  error::{Error, Result},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Qualifier {
  Pass,
  Fail,
  SoftFail,
  Neutral,
}

impl Qualifier {
  pub(crate) fn outcome(self) -> super::SpfOutcome {
    match self {
      Self::Pass => super::SpfOutcome::Pass,
      Self::Fail => super::SpfOutcome::Fail,
      Self::SoftFail => super::SpfOutcome::SoftFail,
      Self::Neutral => super::SpfOutcome::Neutral,
    }
  }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Mechanism {
  All,
  Ip4 {
    addr: Ipv4Addr,
    prefix: u8,
  },
  Ip6 {
    addr: Ipv6Addr,
    prefix: u8,
  },
  A {
    domain: Option<String>,
    v4_prefix: u8,
    v6_prefix: u8,
  },
  Mx {
    domain: Option<String>,
    v4_prefix: u8,
    v6_prefix: u8,
  },
  Include(String),
  Exists(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Term {
  pub(crate) qual: Qualifier,
  pub(crate) mech: Mechanism,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SpfRecord {
  pub(crate) term_li: Vec<Term>,
  pub(crate) redirect: Option<String>,
}

/// Returns true if `txt` starts with the RFC 7208 `v=spf1` version prefix.
pub(crate) fn is_spf_txt(txt: &str) -> bool {
  if txt.eq_ignore_ascii_case("v=spf1") {
    return true;
  }
  strip_prefix_ascii_ci(txt, "v=spf1").is_some_and(|rest| rest.starts_with([' ', '\t']))
}

/// Parses a single `v=spf1` record without regular expressions.
pub(crate) fn parse_spf_record(raw: &str) -> Result<SpfRecord> {
  let mut iter = raw.split_ascii_whitespace();
  let Some(ver) = iter.next() else {
    return Err(Error::SpfSyntax);
  };
  if !ver.eq_ignore_ascii_case("v=spf1") {
    return Err(Error::SpfSyntax);
  }

  let mut term_li = Vec::new();
  let mut redirect: Option<String> = None;

  for tok in iter {
    if let Some((mod_name, mod_val)) = tok.split_once('=') {
      if mod_name.eq_ignore_ascii_case("redirect") {
        if mod_val.is_empty() || redirect.is_some() {
          return Err(Error::SpfSyntax);
        }
        redirect = Some(mod_val.to_owned());
      }
      // `exp=` and unknown modifiers are ignored per RFC 7208 §6.
      continue;
    }

    let (qual, rest) = match tok.as_bytes().first() {
      Some(b'+') => (Qualifier::Pass, &tok[1..]),
      Some(b'-') => (Qualifier::Fail, &tok[1..]),
      Some(b'~') => (Qualifier::SoftFail, &tok[1..]),
      Some(b'?') => (Qualifier::Neutral, &tok[1..]),
      Some(_) => (Qualifier::Pass, tok),
      None => return Err(Error::SpfSyntax),
    };

    let mech = parse_mechanism(rest)?;
    term_li.push(Term { qual, mech });
  }

  Ok(SpfRecord { term_li, redirect })
}

fn parse_mechanism(raw: &str) -> Result<Mechanism> {
  if raw.eq_ignore_ascii_case("all") {
    return Ok(Mechanism::All);
  }

  if let Some((name, arg)) = raw.split_once(':') {
    if name.eq_ignore_ascii_case("ip4") {
      let (addr, prefix) = parse_ip4_cidr(arg)?;
      Ok(Mechanism::Ip4 { addr, prefix })
    } else if name.eq_ignore_ascii_case("ip6") {
      let (addr, prefix) = parse_ip6_cidr(arg)?;
      Ok(Mechanism::Ip6 { addr, prefix })
    } else if name.eq_ignore_ascii_case("a") {
      let (domain, v4_prefix, v6_prefix) = parse_domain_dual_cidr(arg)?;
      Ok(Mechanism::A {
        domain,
        v4_prefix,
        v6_prefix,
      })
    } else if name.eq_ignore_ascii_case("mx") {
      let (domain, v4_prefix, v6_prefix) = parse_domain_dual_cidr(arg)?;
      Ok(Mechanism::Mx {
        domain,
        v4_prefix,
        v6_prefix,
      })
    } else if name.eq_ignore_ascii_case("include") {
      if arg.is_empty() {
        return Err(Error::SpfSyntax);
      }
      Ok(Mechanism::Include(arg.to_owned()))
    } else if name.eq_ignore_ascii_case("exists") {
      if arg.is_empty() {
        return Err(Error::SpfSyntax);
      }
      Ok(Mechanism::Exists(arg.to_owned()))
    } else {
      Err(Error::SpfSyntax)
    }
  } else if raw.eq_ignore_ascii_case("a") {
    Ok(Mechanism::A {
      domain: None,
      v4_prefix: 32,
      v6_prefix: 128,
    })
  } else if raw.eq_ignore_ascii_case("mx") {
    Ok(Mechanism::Mx {
      domain: None,
      v4_prefix: 32,
      v6_prefix: 128,
    })
  } else if strip_prefix_ascii_ci(raw, "a/").is_some() {
    let (v4_prefix, v6_prefix) = parse_dual_cidr(&raw[1..])?;
    Ok(Mechanism::A {
      domain: None,
      v4_prefix,
      v6_prefix,
    })
  } else if strip_prefix_ascii_ci(raw, "mx/").is_some() {
    let (v4_prefix, v6_prefix) = parse_dual_cidr(&raw[2..])?;
    Ok(Mechanism::Mx {
      domain: None,
      v4_prefix,
      v6_prefix,
    })
  } else {
    Err(Error::SpfSyntax)
  }
}

fn parse_ip4_cidr(arg: &str) -> Result<(Ipv4Addr, u8)> {
  match arg.split_once('/') {
    Some((ip_str, len_str)) => {
      let addr = ip_str.parse::<Ipv4Addr>().map_err(|_| Error::SpfSyntax)?;
      let prefix = parse_prefix(len_str, 32)?;
      Ok((addr, prefix))
    }
    None => {
      let addr = arg.parse::<Ipv4Addr>().map_err(|_| Error::SpfSyntax)?;
      Ok((addr, 32))
    }
  }
}

fn parse_ip6_cidr(arg: &str) -> Result<(Ipv6Addr, u8)> {
  match arg.split_once('/') {
    Some((ip_str, len_str)) => {
      let addr = ip_str.parse::<Ipv6Addr>().map_err(|_| Error::SpfSyntax)?;
      let prefix = parse_prefix(len_str, 128)?;
      Ok((addr, prefix))
    }
    None => {
      let addr = arg.parse::<Ipv6Addr>().map_err(|_| Error::SpfSyntax)?;
      Ok((addr, 128))
    }
  }
}

fn parse_domain_dual_cidr(arg: &str) -> Result<(Option<String>, u8, u8)> {
  if arg.is_empty() {
    return Err(Error::SpfSyntax);
  }
  match arg.find('/') {
    Some(idx) => {
      let dom = &arg[..idx];
      let (v4, v6) = parse_dual_cidr(&arg[idx..])?;
      let domain = if dom.is_empty() {
        None
      } else {
        Some(dom.to_owned())
      };
      Ok((domain, v4, v6))
    }
    None => Ok((Some(arg.to_owned()), 32, 128)),
  }
}

/// Parses `/v4`, `//v6`, or `/v4//v6`.
fn parse_dual_cidr(cidr: &str) -> Result<(u8, u8)> {
  if let Some(rest) = cidr.strip_prefix("//") {
    let v6 = parse_prefix(rest, 128)?;
    Ok((32, v6))
  } else if let Some(rest) = cidr.strip_prefix('/') {
    match rest.split_once("//") {
      Some((v4_str, v6_str)) => {
        let v4 = parse_prefix(v4_str, 32)?;
        let v6 = parse_prefix(v6_str, 128)?;
        Ok((v4, v6))
      }
      None => {
        let v4 = parse_prefix(rest, 32)?;
        Ok((v4, 128))
      }
    }
  } else {
    Err(Error::SpfSyntax)
  }
}

fn parse_prefix(s: &str, max: u8) -> Result<u8> {
  if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
    return Err(Error::SpfSyntax);
  }
  let val = s.parse::<u8>().map_err(|_| Error::SpfSyntax)?;
  if val > max {
    return Err(Error::SpfSyntax);
  }
  Ok(val)
}

pub(crate) fn ip_match_v4(client: IpAddr, net: Ipv4Addr, prefix: u8) -> bool {
  CidrNet::v4(net, prefix).is_some_and(|cidr| cidr.contains(client))
}

pub(crate) fn ip_match_v6(client: IpAddr, net: Ipv6Addr, prefix: u8) -> bool {
  CidrNet::v6(net, prefix).is_some_and(|cidr| cidr.contains(client))
}

pub(crate) fn ip_match_addr(client: IpAddr, target: IpAddr, v4_prefix: u8, v6_prefix: u8) -> bool {
  match target {
    IpAddr::V4(net) => ip_match_v4(client, net, v4_prefix),
    IpAddr::V6(net) => ip_match_v6(client, net, v6_prefix),
  }
}

const MAX_SPF_DNS_NAME_LEN: usize = 255;

fn push_macro_str(out: &mut String, piece: &str) -> Result<()> {
  if out.len().saturating_add(piece.len()) > MAX_SPF_DNS_NAME_LEN {
    return Err(Error::SpfSyntax);
  }
  out.push_str(piece);
  Ok(())
}

/// Zero-regex RFC 7208 §7.1 macro expander supporting truncation digits (`%{i2}`),
/// reverse (`%{ir}` / `%{d2r}`), IPv6 nibble format, and custom delimiters.
pub(crate) fn expand_macro(
  tpl: &str,
  domain: &str,
  ip: IpAddr,
  helo: &str,
  sender: &str,
) -> Result<String> {
  if !tpl.contains('%') {
    if tpl.len() > MAX_SPF_DNS_NAME_LEN {
      return Err(Error::SpfSyntax);
    }
    return Ok(tpl.to_owned());
  }
  let mut out = String::with_capacity(tpl.len().min(MAX_SPF_DNS_NAME_LEN));
  let mut chars = tpl.chars();
  while let Some(c) = chars.next() {
    if c != '%' {
      if out.len().saturating_add(c.len_utf8()) > MAX_SPF_DNS_NAME_LEN {
        return Err(Error::SpfSyntax);
      }
      out.push(c);
      continue;
    }
    match chars.next() {
      Some('%') => push_macro_str(&mut out, "%")?,
      Some('_') => push_macro_str(&mut out, " ")?,
      Some('-') => push_macro_str(&mut out, "%20")?,
      Some('{') => {
        let mut spec = String::new();
        let mut closed = false;
        for m in chars.by_ref() {
          if m == '}' {
            closed = true;
            break;
          }
          spec.push(m);
        }
        if !closed {
          return Err(Error::SpfSyntax);
        }
        let expanded = expand_macro_spec(&spec, domain, ip, helo, sender)?;
        push_macro_str(&mut out, &expanded)?;
      }
      Some(_) | None => return Err(Error::SpfSyntax),
    }
  }
  Ok(out)
}

fn expand_macro_spec(
  spec: &str,
  domain: &str,
  ip: IpAddr,
  helo: &str,
  sender: &str,
) -> Result<String> {
  let mut iter = spec.chars();
  let letter = iter.next().ok_or(Error::SpfSyntax)?;
  let rest: String = iter.collect();

  // Parse optional integer truncation count followed by optional 'r' and delimiters.
  let bytes = rest.as_bytes();
  let mut idx = 0usize;
  while idx < bytes.len() && bytes[idx].is_ascii_digit() {
    idx += 1;
  }
  let keep_n: Option<usize> = if idx > 0 {
    let n = rest[..idx].parse::<usize>().map_err(|_| Error::SpfSyntax)?;
    if n == 0 {
      return Err(Error::SpfSyntax);
    }
    Some(n)
  } else {
    None
  };
  let mut reverse = false;
  if idx < bytes.len() && (bytes[idx] == b'r' || bytes[idx] == b'R') {
    reverse = true;
    idx += 1;
  }
  let delims = if idx < bytes.len() { &rest[idx..] } else { "." };

  let raw_val = match letter.to_ascii_lowercase() {
    'd' => domain.to_owned(),
    'h' => helo.to_owned(),
    's' => sender.to_owned(),
    'l' => sender.split_once('@').map_or(sender, |(l, _)| l).to_owned(),
    'o' => sender.split_once('@').map_or(domain, |(_, d)| d).to_owned(),
    'i' => format_macro_ip(ip),
    'v' => match ip {
      IpAddr::V4(_) => "in-addr".to_owned(),
      IpAddr::V6(_) => "ip6".to_owned(),
    },
    'p' => "unknown".to_owned(),
    'c' => ip.to_string(),
    'r' => helo.to_owned(),
    't' => "0".to_owned(),
    _ => return Err(Error::SpfSyntax),
  };

  if !reverse && keep_n.is_none() && delims == "." {
    return Ok(raw_val);
  }

  let mut parts: Vec<&str> = raw_val
    .split(|ch: char| delims.contains(ch))
    .filter(|p| !p.is_empty() || delims.contains('.'))
    .collect();
  if reverse {
    parts.reverse();
  }
  if let Some(n) = keep_n
    && n < parts.len()
  {
    let start = parts.len() - n;
    parts.drain(..start);
  }
  Ok(parts.join("."))
}

fn format_macro_ip(ip: IpAddr) -> String {
  match ip {
    IpAddr::V4(v4) => v4.to_string(),
    IpAddr::V6(v6) => {
      let octets = v6.octets();
      let mut out = String::with_capacity(63);
      for (idx, b) in octets.iter().enumerate() {
        if idx > 0 {
          out.push('.');
        }
        let hi = char::from_digit(u32::from(b >> 4), 16).unwrap_or('0');
        let lo = char::from_digit(u32::from(b & 0x0f), 16).unwrap_or('0');
        out.push(hi);
        out.push('.');
        out.push(lo);
      }
      out
    }
  }
}
